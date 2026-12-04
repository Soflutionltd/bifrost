//! The pieces both push arms and the dispatcher share: the webhook endpoint
//! configuration, the two `Unsupported(PushSubscribe)` refusals, and the
//! subscription handle mint.

use bifrost_types::{
    AccountError, AccountOperation, CursorScope, ErrorScope, Protocol, SubscriptionHandle,
};

use crate::account::graph_error::{GraphErrorContext, into_account_error};

#[derive(Debug, Clone)]
pub(crate) struct PushEndpoint {
    pub(crate) webhook_url: String,
    /// A consumer-owned account-wide secret carried in every Graph webhook
    /// subscription so its out-of-process receiver can validate clientState.
    ///
    /// Mandatory. The alternative was a per-resource random value minted
    /// inside `create_subscription` and dropped on the floor, which produced
    /// subscriptions no receiver could authenticate - a secret nobody holds
    /// is not a secret, it is an unvalidated webhook with a field filled in.
    pub(crate) client_state: String,
}

pub(super) fn unsupported_push_error() -> AccountError {
    AccountError::unsupported(AccountOperation::PushSubscribe, Protocol::Graph)
        .into_builder()
        .unsupported_reason(bifrost_types::UnsupportedReason::ConfigurationUnavailable)
        .context(GraphErrorContext::graph(AccountOperation::PushSubscribe).identity())
        .try_build()
        .expect("valid account error classification")
}

/// The same refusal, correlated to the scope that caused it. A per-scope lane
/// entry the caller cannot attribute is not a report it can act on: it would
/// know a scope was declined without knowing which registration to drop.
pub(super) fn unsupported_push_scope_error(scope: CursorScope) -> AccountError {
    AccountError::unsupported(AccountOperation::PushSubscribe, Protocol::Graph)
        .into_builder()
        .unsupported_reason(bifrost_types::UnsupportedReason::CursorScope)
        .context(GraphErrorContext::graph(AccountOperation::PushSubscribe).identity())
        .scope(ErrorScope::Cursor(scope))
        .try_build()
        .expect("valid account error classification")
}

/// The whole-request `Err` for a request that subscribed nothing because of an
/// OPERATIONAL fault: a `translateExchangeIds` POST that failed, or an answer
/// Graph owed and did not give. `operational` names the failed-lane entries
/// that are such faults; the rest of `failed` are standing per-scope refusals.
/// `None` when there is no operational fault, in which case the request is
/// the handle-less `Ok` (see `dispatch::handle_less`).
///
/// The distinction is made where the failure is filed, not read back off its
/// `RecoveryClass`: a chunk's transport failure is copied onto every scope
/// that chunk carried and stamped with that scope, and a `ProviderRefused` or
/// `ClientBug` can as well be an account-wide fault as a per-folder verdict,
/// so the class alone cannot prove a folder was refused. Answering an outage
/// with `Ok` would let a reopen commit with push silently gone, where an
/// enterprise user who lost the network expects a retry.
///
/// The promoted failure is chosen by `promotion_rank`, the lowest submission
/// position among equals (one `now` is sampled for the whole choice), so the
/// answer does not depend on the order chunks were filed in. It is promoted
/// verbatim - already classified, already scope-correlated, never flattened
/// into a caller fault - and every other failure's causes ride along as
/// secondary chain evidence. The engine paces only from the error it is
/// handed, so every other OPERATIONAL failure's throttle holds are carried
/// too (`displaced_throttle`): when lost authorization, a rejected proxy or
/// a cancellation outranks a 429, the reopen's next attempt still waits out
/// Graph's `Retry-After` instead of resending every chunk into it. A
/// standing refusal holds nothing and contributes only its causes.
pub(super) fn operational_push_fault(
    operational: &[bifrost_types::SubmissionIndex],
    failed: &[bifrost_types::BatchFailure<bifrost_types::SubmissionIndex>],
) -> Option<AccountError> {
    let now = (std::time::SystemTime::now(), tokio::time::Instant::now());
    let primary = failed
        .iter()
        .filter(|failure| operational.contains(&failure.item))
        .min_by(|left, right| {
            promotion_rank(&right.error, now)
                .cmp(&promotion_rank(&left.error, now))
                .then(left.item.0.cmp(&right.item.0))
        })?;
    let mut builder = primary.error.clone().into_builder();
    for failure in failed.iter().filter(|failure| failure.item != primary.item) {
        for cause in failure.error.chain().iter() {
            builder = builder.push_cause(cause.clone());
        }
        if operational.contains(&failure.item) {
            builder = builder.displaced_throttle(&failure.error);
        }
    }
    // Rebuilding preserves the first failure's classification evidence. Sibling
    // attempts describe other scopes, including acknowledged responses beside
    // a transport failure; they must neither reclassify it nor be discarded.
    Some(
        builder
            .try_build()
            .expect("valid decorated push failure classification"),
    )
}

/// Which operational failure speaks for the request. A failure the user must
/// act on (lost authorization, a rejected proxy credential, cancellation:
/// `RecoveryClass::severity` of `AuthLost` and above) comes first, because
/// retrying past it is pointless. Next a throttled failure, because the
/// engine paces its retry only from the promoted error's own hold, and
/// promoting, say, an omitted translation answer over a 429 would let the
/// reopen retry before Graph's `Retry-After`. Among failures carrying a hold,
/// the longest wait wins, for the same reason: two throttled chunks of one
/// request answer for the same Graph budget, and promoting the shorter hold
/// would retry while the longer one still stands. The wait is measured as
/// what remains of it against one sample of both clocks for the whole
/// comparison, so a past deadline ties at zero, two copies of one deadline
/// rank equal whatever order they are read in, and no header-sized delay is
/// added to a clock. Then plain severity.
fn promotion_rank(
    error: &AccountError,
    (wall_now, now): (std::time::SystemTime, tokio::time::Instant),
) -> (bool, Option<std::time::Duration>, u8) {
    let severity = error.recovery().severity();
    (
        severity >= bifrost_types::RecoveryClass::AuthLost.severity(),
        // `None` (no hold) orders below every `Some`, a hold already due
        // included.
        error
            .throttle_holds()
            .iter()
            .map(|(_, hint)| hint.remaining(wall_now, now))
            .max(),
        severity,
    )
}

/// A closed account refuses subscription registration in either push mode.
pub(super) fn account_closed_error() -> AccountError {
    AccountError::account_closed(AccountOperation::PushSubscribe, Protocol::Graph)
        .into_builder()
        .context(GraphErrorContext::graph(AccountOperation::PushSubscribe).identity())
        .try_build()
        .expect("valid closed account error classification")
}

/// Prefix of a bound webhook handle:
/// `graph2:<token>:<account>:<id>,<id>,...`, where `<account>` is the
/// hex-encoded engine `AccountId` that minted it.
///
/// The handle is opaque to the engine but is the ONLY record of the
/// subscription that survives a reopen. The engine keeps a handle whose
/// teardown failed and retries `push_unsubscribe` on whatever account instance
/// is current, which after a reopen is a newer connection whose in-memory
/// subscription map has never heard of it. So the handle carries the Graph
/// subscription ids themselves; Graph ids are server-global per tenant and any
/// instance holding the account's credentials can DELETE them.
///
/// That reach is why the handle also names its account. A handle from another
/// account in the same tenant, handed to this instance, would otherwise
/// DELETE that account's subscriptions; an orphan whose account does not
/// match this instance's is left alone. The engine reopens an account under
/// the same `AccountId`, so a genuine orphan always matches. Hex rather than a
/// hash because a handle outlives the process, and `std`'s hasher is not
/// stable across releases.
const GRAPH_HANDLE_PREFIX: &str = "graph2:";
/// Prefix of an UNBOUND webhook handle, `graph1:<token>:<id>,...`: the shape
/// minted before handles named their account, and still minted when no
/// account identity is attached. Decoded so a handle persisted in that shape
/// can still tear down its orphan; it carries no binding to check.
const UNBOUND_GRAPH_HANDLE_PREFIX: &str = "graph1:";
/// Prefix of an EWS handle: `ews1:<token>`. An EWS streaming subscription
/// belongs to a push session and the account's release ledger, not to the
/// handle, so the handle needs no server state; the prefix only lets any
/// instance recognise it as such.
const EWS_HANDLE_PREFIX: &str = "ews1:";

/// What a handle asks an instance to tear down.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DecodedHandle {
    /// A webhook handle and the Graph subscription ids it was minted over.
    /// `account` is the hex-encoded `AccountId` that minted it, or `None` for
    /// an unbound `graph1:` handle.
    Graph {
        account: Option<String>,
        ids: Vec<String>,
    },
    /// An EWS handle: no server state outlives the connection.
    Ews,
    /// Not a handle this crate mints in a shape it can act on (including
    /// handles minted before ids were embedded). Nothing to delete.
    Unrecognized,
}

/// Whether a subscription id is safe to embed in a handle and later place in
/// a `/subscriptions/{id}` URL. Graph ids are GUIDs; the allowlist exists so a
/// forged handle cannot smuggle path segments or query text into a DELETE.
fn is_embeddable_subscription_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The binding a handle carries for `account`: its `AccountId` bytes, hex.
pub(super) fn account_binding(account: &bifrost_types::AccountId) -> String {
    hex(account.0.as_bytes())
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn is_hex(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Build the webhook handle for a registered group, bound to `account` when
/// one is known (see `GRAPH_HANDLE_PREFIX`). An id that cannot be embedded is
/// left out (and logged): this instance still tears it down through its own
/// map, but no other instance could.
pub(super) fn graph_handle<'a>(
    token: &str,
    account: Option<&str>,
    server_ids: impl IntoIterator<Item = &'a str>,
) -> SubscriptionHandle {
    let mut ids = Vec::new();
    for id in server_ids {
        if is_embeddable_subscription_id(id) {
            ids.push(id);
        } else {
            tracing::warn!(
                target: "bifrost_graph::push",
                "a Graph subscription id is not embeddable in a handle; only this instance can retire it"
            );
        }
    }
    let ids = ids.join(",");
    match account {
        Some(account) => {
            SubscriptionHandle(format!("{GRAPH_HANDLE_PREFIX}{token}:{account}:{ids}"))
        }
        None => SubscriptionHandle(format!("{UNBOUND_GRAPH_HANDLE_PREFIX}{token}:{ids}")),
    }
}

pub(super) fn ews_handle(token: &str) -> SubscriptionHandle {
    SubscriptionHandle(format!("{EWS_HANDLE_PREFIX}{token}"))
}

/// Classify a handle. Any malformed webhook handle (bad token, empty or
/// unembeddable id) is `Unrecognized` as a whole rather than partially
/// honoured: a forged handle must not get to choose what is DELETEd.
pub(super) fn decode_handle(handle: &SubscriptionHandle) -> DecodedHandle {
    let raw = handle.0.as_str();
    if raw.starts_with(EWS_HANDLE_PREFIX) {
        return DecodedHandle::Ews;
    }
    let (token, account, ids) = if let Some(rest) = raw.strip_prefix(GRAPH_HANDLE_PREFIX) {
        let mut parts = rest.splitn(3, ':');
        let (Some(token), Some(account), Some(ids)) = (parts.next(), parts.next(), parts.next())
        else {
            return DecodedHandle::Unrecognized;
        };
        if !is_hex(account) {
            return DecodedHandle::Unrecognized;
        }
        (token, Some(account.to_string()), ids)
    } else if let Some(rest) = raw.strip_prefix(UNBOUND_GRAPH_HANDLE_PREFIX) {
        let Some((token, ids)) = rest.split_once(':') else {
            return DecodedHandle::Unrecognized;
        };
        (token, None, ids)
    } else {
        return DecodedHandle::Unrecognized;
    };
    if !is_hex(token) {
        return DecodedHandle::Unrecognized;
    }
    let ids: Vec<String> = ids.split(',').map(str::to_string).collect();
    if ids.iter().all(|id| is_embeddable_subscription_id(id)) {
        DecodedHandle::Graph { account, ids }
    } else {
        DecodedHandle::Unrecognized
    }
}

/// A fresh random token, the uniqueness part of a handle.
pub(super) fn new_handle_token() -> Result<String, AccountError> {
    token_from_entropy(getrandom::fill)
}

/// Mint a handle token from the given entropy source.
///
/// A failing source is `Internal(RuntimeFailure)`: a local facility failed,
/// which is neither the network's fault nor the provider's. It used to be
/// minted as a `bifrost_net` `Network` error so it would retry, but a retry
/// buys nothing here. `getrandom` already absorbs the one transient case
/// (`EINTR`) internally and BLOCKS, rather than failing, while the kernel pool
/// initializes, so what reaches this point is a persistent condition of the
/// host - the syscall denied by a sandbox, no `/dev/urandom`, an unsupported
/// target - and a `Transport` retry loop against it spins forever while
/// telling the operator the network is down. The IMAP SCRAM nonce draws from
/// the same source and classifies the same way. Raised before any
/// subscription request is built, so there is no transmission to record.
fn token_from_entropy<E: std::fmt::Display>(
    fill: impl FnOnce(&mut [u8]) -> Result<(), E>,
) -> Result<String, AccountError> {
    let mut bytes = [0_u8; 16];
    fill(&mut bytes).map_err(|error| {
        into_account_error(
            crate::error::GraphError::RuntimeFailure {
                message: format!("subscription handle entropy source failed: {error}"),
            },
            GraphErrorContext::graph(AccountOperation::PushSubscribe),
        )
    })?;
    Ok(hex(&bytes))
}

#[cfg(test)]
mod tests {
    use super::{
        DecodedHandle, account_binding, decode_handle, ews_handle, graph_handle, token_from_entropy,
    };
    use bifrost_types::{AccountErrorKind, InternalErrorKind, RecoveryClass, SubscriptionHandle};

    #[test]
    fn all_failed_scopes_preserve_the_first_recovery_and_every_cause() {
        use bifrost_types::{
            AccountErrorBuilder, AttemptCause, BatchFailure, Cause, PrimaryCause, ServerCause,
            SubmissionIndex, TransmissionState, TransportCause, TransportErrorKind,
        };

        let first = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            None,
        )))
        .idempotency_override(false)
        .try_build()
        .expect("valid transport failure");
        let sibling = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        }))
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::Acknowledged,
        )))
        .try_build()
        .expect("valid sibling evidence");
        let expected_len = first.chain().iter().count() + sibling.chain().iter().count();
        let merged = super::operational_push_fault(
            &[SubmissionIndex(0)],
            &[
                BatchFailure::new(SubmissionIndex(0), first.clone()),
                BatchFailure::new(SubmissionIndex(1), sibling),
            ],
        )
        .expect("an operational failure is promoted");
        assert_eq!(merged.kind(), first.kind());
        assert_eq!(merged.recovery(), first.recovery());
        assert_eq!(merged.chain().iter().count(), expected_len);
        assert!(
            matches!(merged.chain().iter().last(), Some(Cause::Attempt(attempt))
            if attempt.transmission_state == TransmissionState::Acknowledged)
        );
    }

    /// The promoted fault is the most severe operational one, then the lowest
    /// position, whatever order the lanes were filed in; a standing refusal
    /// is never promoted, and without an operational fault there is no `Err`.
    #[test]
    fn the_most_severe_operational_failure_is_promoted_and_refusals_never_are() {
        use bifrost_types::{
            AccountErrorBuilder, AuthCause, BatchFailure, PrimaryCause, ServerCause,
            SubmissionIndex,
        };

        let timeout = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        }))
        .try_build()
        .expect("valid timeout");
        let auth_lost = AccountErrorBuilder::new(PrimaryCause::Auth(AuthCause::Revoked))
            .try_build()
            .expect("valid auth loss");
        assert_eq!(
            auth_lost.recovery(),
            &bifrost_types::RecoveryClass::AuthLost
        );
        let refusal = super::unsupported_push_scope_error(bifrost_types::CursorScope::Account);
        let failed = [
            BatchFailure::new(SubmissionIndex(2), timeout.clone()),
            BatchFailure::new(SubmissionIndex(0), refusal.clone()),
            BatchFailure::new(SubmissionIndex(3), auth_lost.clone()),
            BatchFailure::new(SubmissionIndex(1), timeout.clone()),
        ];
        let operational = [SubmissionIndex(2), SubmissionIndex(3), SubmissionIndex(1)];
        let promoted = super::operational_push_fault(&operational, &failed).expect("promoted");
        assert_eq!(promoted.recovery(), auth_lost.recovery());

        let scoped = |folder: &str| {
            let scope = bifrost_types::ErrorScope::Cursor(bifrost_types::CursorScope::Folder(
                bifrost_types::FolderId(folder.to_string()),
            ));
            timeout
                .clone()
                .into_builder()
                .scope(scope.clone())
                .try_build()
                .map(|error| (error, scope))
                .expect("valid scoped timeout")
        };
        let (later, _) = scoped("later");
        let (earlier, earlier_scope) = scoped("earlier");
        let equal = [
            BatchFailure::new(SubmissionIndex(2), later),
            BatchFailure::new(SubmissionIndex(0), refusal.clone()),
            BatchFailure::new(SubmissionIndex(1), earlier),
        ];
        let promoted =
            super::operational_push_fault(&[SubmissionIndex(2), SubmissionIndex(1)], &equal)
                .expect("promoted");
        assert_eq!(promoted.scope(), Some(&earlier_scope));

        // A throttled chunk outranks a more "severe" contract violation: the
        // engine paces its retry only from the promoted error's own hold.
        let throttled = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
            retry_hint: Some(bifrost_types::RetryHint::After(
                std::time::Duration::from_secs(30),
            )),
            throttle: bifrost_types::Throttle::default(),
        }))
        .try_build()
        .expect("valid throttle");
        assert!(!throttled.throttle_holds().is_empty());
        let omitted = crate::account::graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::ContractViolation,
            bifrost_types::AccountOperation::PushSubscribe,
            None,
            bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
            "translateExchangeIds omitted a subscribed folder",
        );
        assert!(omitted.recovery().severity() > throttled.recovery().severity());
        let mixed = [
            BatchFailure::new(SubmissionIndex(0), omitted),
            BatchFailure::new(SubmissionIndex(1), throttled),
        ];
        let promoted =
            super::operational_push_fault(&[SubmissionIndex(0), SubmissionIndex(1)], &mixed)
                .expect("promoted");
        assert!(!promoted.throttle_holds().is_empty(), "the hold survives");
        // ...but lost authorization still outranks the throttle.
        let with_auth = [
            BatchFailure::new(SubmissionIndex(0), mixed[1].error.clone()),
            BatchFailure::new(SubmissionIndex(1), auth_lost.clone()),
        ];
        let promoted =
            super::operational_push_fault(&[SubmissionIndex(0), SubmissionIndex(1)], &with_auth)
                .expect("promoted");
        assert_eq!(promoted.recovery(), auth_lost.recovery());
        // ...and the throttle it outranked still paces the next attempt.
        assert_eq!(promoted.throttle_holds(), mixed[1].error.throttle_holds());
        // A refusal beside it displaces nothing.
        let with_refusal = [
            BatchFailure::new(SubmissionIndex(0), auth_lost.clone()),
            BatchFailure::new(SubmissionIndex(1), mixed[1].error.clone()),
        ];
        let promoted =
            super::operational_push_fault(&[SubmissionIndex(0)], &with_refusal).expect("promoted");
        assert!(promoted.throttle_holds().is_empty());

        assert!(
            super::operational_push_fault(&[], &[BatchFailure::new(SubmissionIndex(0), refusal)])
                .is_none()
        );
    }

    /// Two throttled chunks: the longer `Retry-After` is promoted even from
    /// the higher position, and the promoted error also carries the displaced
    /// shorter hold.
    #[test]
    fn of_two_throttled_failures_the_longer_hold_is_promoted() {
        use bifrost_types::{AccountErrorBuilder, BatchFailure, PrimaryCause, ServerCause};
        use bifrost_types::{RetryHint, SubmissionIndex};
        use std::time::Duration;

        let throttled = |secs| {
            AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
                retry_hint: Some(RetryHint::After(Duration::from_secs(secs))),
                throttle: bifrost_types::Throttle::default(),
            }))
            .try_build()
            .expect("valid throttle")
        };
        let waits = |error: &bifrost_types::AccountError| -> Vec<RetryHint> {
            error
                .throttle_holds()
                .into_iter()
                .map(|(_, hint)| hint)
                .collect()
        };
        let failed = [
            BatchFailure::new(SubmissionIndex(0), throttled(5)),
            BatchFailure::new(SubmissionIndex(1), throttled(120)),
        ];
        let promoted =
            super::operational_push_fault(&[SubmissionIndex(0), SubmissionIndex(1)], &failed)
                .expect("promoted");
        // The longer hold leads; the displaced shorter hold rides along.
        assert_eq!(
            waits(&promoted),
            vec![
                RetryHint::After(Duration::from_secs(120)),
                RetryHint::After(Duration::from_secs(5)),
            ]
        );
    }

    #[test]
    fn a_graph_handle_round_trips_its_account_and_server_ids() {
        let binding = account_binding(&bifrost_types::AccountId("work:alice".to_string()));
        let handle = graph_handle("ab12", Some(&binding), ["id-1", "ID_2"]);
        assert!(handle.0.starts_with("graph2:"));
        assert_eq!(
            decode_handle(&handle),
            DecodedHandle::Graph {
                account: Some(binding),
                ids: vec!["id-1".to_string(), "ID_2".to_string()],
            }
        );
    }

    /// A handle minted before bindings, or with no account attached, still
    /// decodes, so an orphan persisted in that shape can be torn down.
    #[test]
    fn an_unbound_graph_handle_still_decodes() {
        let handle = graph_handle("ab12", None, ["id-1"]);
        assert_eq!(handle.0, "graph1:ab12:id-1");
        assert_eq!(
            decode_handle(&handle),
            DecodedHandle::Graph {
                account: None,
                ids: vec!["id-1".to_string()],
            }
        );
    }

    #[test]
    fn an_ews_handle_decodes_as_ews() {
        assert_eq!(decode_handle(&ews_handle("ab12")), DecodedHandle::Ews);
    }

    /// A forged or legacy handle must not get to choose what is DELETEd.
    #[test]
    fn malformed_handles_decode_to_nothing() {
        for raw in [
            "h",
            "ab12",
            "graph1:",
            "graph1:ab12",
            "graph1:ab12:",
            "graph1:zz:id",
            "graph1:ab12:id,",
            "graph1:ab12:../me/messages",
            "graph1:ab12:a?b=c",
            "graph1:ab12:ok,a/b",
            "graph2:ab12:id",
            "graph2:ab12::id",
            "graph2:ab12:not-hex:id",
            "graph2:zz:6869:id",
            "graph2:ab12:6869:../me",
        ] {
            assert_eq!(
                decode_handle(&SubscriptionHandle(raw.to_string())),
                DecodedHandle::Unrecognized,
                "{raw}"
            );
        }
    }

    /// A failed entropy source is the client's runtime failure, terminal. It
    /// was a `Transport(Network)` error, which derives `Retry(SameRequest)`
    /// and blames the network for a host that cannot produce randomness.
    #[test]
    fn a_failed_entropy_source_is_a_runtime_failure_not_a_network_retry() {
        let error = token_from_entropy(|_| Err("entropy source unavailable"))
            .expect_err("a failed source must not mint a handle");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::RuntimeFailure)
        );
        assert_eq!(error.recovery(), &RecoveryClass::InternalFailure);
    }

    #[test]
    fn a_working_entropy_source_mints_a_hex_token() {
        let token = token_from_entropy(|bytes: &mut [u8]| {
            bytes.fill(0xab);
            Ok::<(), &str>(())
        })
        .expect("mint");
        assert_eq!(token, "ab".repeat(16));
    }
}
