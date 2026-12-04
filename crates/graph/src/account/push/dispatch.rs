//! The `Account` push doors: per-scope eligibility, mode dispatch, and the
//! three-lane outcome ledger every subscription request answers with.

use bifrost_types::{AccountError, AccountOperation, CursorScope, SubscriptionHandle};

use crate::account::graph_error::{GraphErrorContext, into_account_error, invalid_account_error};
use crate::account::{GraphAccount, PushConfig};
use crate::error::GraphError;

use super::common::{
    DecodedHandle, decode_handle, unsupported_push_error, unsupported_push_scope_error,
};
use super::ews::subscribe_ews;
use super::ews::unsubscribe_ews;
use super::webhook::{subscribe_graph, unsubscribe_graph};

pub(crate) async fn push_subscribe(
    account: GraphAccount,
    scopes: Vec<CursorScope>,
) -> Result<bifrost_types::PushSubscription, AccountError> {
    // A subscription covering nothing is not a subscription. Registering it
    // anyway minted a handle over an empty group: teardown had no server id
    // to walk, so the group was never retired and kept the renewal lane
    // believing it had a registration. The engine already skips an empty scope
    // list at its own reattach boundary, so this can only be a caller bug.
    if scopes.is_empty() {
        return Err(invalid_account_error(
            AccountOperation::PushSubscribe,
            "push_subscribe requires at least one scope",
        ));
    }
    // Push being unavailable on this account is a whole-request answer and is
    // given before any scope is looked at: whether a direct call learns "this
    // account has no push" must not depend on the shapes it happened to ask
    // for.
    if matches!(account.push_config, PushConfig::None) {
        return Err(unsupported_push_error());
    }
    let expected = push_item_ids(scopes.len());
    let mut outcomes = bifrost_types::BatchOutcomeBuilder::new();
    let mut eligible = Vec::with_capacity(scopes.len());
    for (item, scope) in expected.iter().copied().zip(scopes) {
        let parsed = match crate::account::scope::GraphScope::parse(&scope) {
            Ok(parsed)
                if !matches!(
                    parsed,
                    crate::account::scope::GraphScope::PublicFolder { .. }
                ) =>
            {
                parsed
            }
            _ => {
                outcomes.push_failed(item, unsupported_push_scope_error(scope));
                continue;
            }
        };
        eligible.push((item, scope, parsed));
    }
    // Nothing in the request is subscribable, each scope for its own standing
    // reason (a poll-only shape, a public folder). That is a per-scope answer,
    // not a fault: `Ok` with no handle and every scope on the failed lane, so
    // the engine records the request as push intent and a reopen does not
    // abort over scopes that were never going to subscribe.
    if eligible.is_empty() {
        return handle_less(finalize_push_outcomes(outcomes, &expected)?);
    }
    subscribe_eligible(account, eligible, outcomes, &expected).await
}

/// The answer to a request whose every scope was refused for a reason of its
/// own. An enterprise user whose calendar consent is missing, or whose folder
/// has no push resource, expects those folders shown as polled rather than
/// the account's push reported broken, and expects the reopen of an account
/// carrying them to go through. Operational faults that left nothing
/// subscribed never reach here: the arm that met them answers `Err`.
pub(super) fn handle_less(
    outcomes: bifrost_types::BatchOutcome<CursorScope, bifrost_types::SubmissionIndex>,
) -> Result<bifrost_types::PushSubscription, AccountError> {
    push_subscription(None, outcomes)
}

/// Builds the answer a request returns. Each arm calls it BEFORE it registers
/// anything, so its (invariant) failure is raised while nothing is live: built
/// after the registration, an `Err` would leave a registered handle no caller
/// was ever told about.
pub(super) fn push_subscription(
    handle: Option<SubscriptionHandle>,
    outcomes: bifrost_types::BatchOutcome<CursorScope, bifrost_types::SubmissionIndex>,
) -> Result<bifrost_types::PushSubscription, AccountError> {
    bifrost_types::PushSubscription::new(handle, outcomes).map_err(|failure| {
        into_account_error(
            GraphError::Internal {
                message: format!("push subscription invariant failed: {failure}"),
            },
            GraphErrorContext::graph(AccountOperation::PushSubscribe),
        )
    })
}

/// What an arm answers: the finished subscription, built before the arm
/// registered its handle (none when every eligible scope failed).
pub(super) type ArmOutcome = bifrost_types::PushSubscription;

/// Dispatch the eligible scopes to the configured arm.
///
/// Each arm closes the ledger and builds its answer ITSELF, immediately before
/// it registers anything: a `finalize` or `PushSubscription::new` failure must
/// be raised while nothing is live yet.
/// Finalizing here, after the arm returned, meant the handle was already
/// registered and visible to push sessions when the `Err` - carrying no handle -
/// went back to a caller who could therefore never unsubscribe it.
///
/// Split out of `push_subscribe` so a test can hand it a ledger the arm
/// cannot close, which no real request can produce.
pub(super) async fn subscribe_eligible(
    account: GraphAccount,
    eligible: Vec<(
        bifrost_types::SubmissionIndex,
        CursorScope,
        crate::account::scope::GraphScope,
    )>,
    outcomes: bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    expected: &[bifrost_types::SubmissionIndex],
) -> Result<bifrost_types::PushSubscription, AccountError> {
    // An arm answers no handle only when every eligible scope is on the failed
    // lane for a standing, per-scope reason: the webhook arm lanes nothing
    // else (a transient create failure rolls the request back as `Err`), and
    // the EWS arm raises `Err` whenever an operational fault touched any
    // scope. So a handle-less answer is the per-scope refusal, never a
    // disguised outage.
    match &account.push_config {
        PushConfig::Webhook(_) => subscribe_graph(account, eligible, outcomes, expected).await,
        PushConfig::EwsStreaming => subscribe_ews(account, eligible, outcomes, expected).await,
        PushConfig::None => Err(unsupported_push_error()),
    }
}

/// Positional ids for one `push_subscribe` request's scopes. The lanes are
/// keyed on submission position because `CursorScope` is not an id and two
/// requested scopes can legitimately name the same folder.
pub(super) fn push_item_ids(len: usize) -> Vec<bifrost_types::SubmissionIndex> {
    (0..len).map(bifrost_types::SubmissionIndex).collect()
}

/// Close the per-scope ledger, or report that this crate's accounting broke.
///
/// The lane ids are the positional ids `push_item_ids` mints, and every arm
/// files each one exactly once while walking its OWN list of scopes; server
/// answers (`translateExchangeIds`, subscription creates) are looked up by
/// key, never iterated into the ledger. Nothing server-supplied can therefore
/// make `finalize` fail, and a failure is `Internal(InvariantViolated)`, not
/// the provider contract violation it used to be filed as.
///
/// Called by each arm BEFORE it registers a handle or wakes a session, never
/// after: see `subscribe_eligible`.
pub(super) fn finalize_push_outcomes(
    outcomes: bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    expected: &[bifrost_types::SubmissionIndex],
) -> Result<bifrost_types::BatchOutcome<CursorScope, bifrost_types::SubmissionIndex>, AccountError>
{
    outcomes.finalize(expected).map_err(|error| {
        into_account_error(
            GraphError::Internal {
                message: format!("push scope accounting invariant failed: {error}"),
            },
            GraphErrorContext::graph(AccountOperation::PushSubscribe),
        )
    })
}

pub(crate) async fn push_unsubscribe(
    account: GraphAccount,
    handle: SubscriptionHandle,
) -> Result<(), AccountError> {
    // Routed by what the handle says it is, not by this instance's mode: a
    // reopen can change the push mode, and a webhook handle retried on an EWS
    // instance would otherwise be dropped with its Graph subscription alive.
    // A handle of neither shape falls back to the mode.
    match (decode_handle(&handle), &account.push_config) {
        (DecodedHandle::Graph { .. }, _)
        | (DecodedHandle::Unrecognized, PushConfig::Webhook(_) | PushConfig::None) => {
            unsubscribe_graph(account, handle).await
        }
        (DecodedHandle::Ews, _) | (DecodedHandle::Unrecognized, PushConfig::EwsStreaming) => {
            unsubscribe_ews(account, handle).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{finalize_push_outcomes, push_item_ids};
    use bifrost_types::{
        AccountErrorKind, BatchOutcomeBuilder, CursorScope, InternalErrorKind, RecoveryClass,
    };

    /// A scope the ledger never filed is this crate's bug. It was
    /// `Protocol(ContractViolation)`, telling the operator to contact
    /// Microsoft about accounting only bifrost can get wrong.
    #[test]
    fn broken_push_accounting_is_internal_not_a_provider_fault() {
        let expected = push_item_ids(2);
        let mut outcomes = BatchOutcomeBuilder::new();
        outcomes.push_succeeded(expected[0], CursorScope::Account);
        let error = finalize_push_outcomes(outcomes, &expected)
            .expect_err("an unfiled scope must fail finalize");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated)
        );
        assert_eq!(error.recovery(), &RecoveryClass::InternalFailure);
    }
}
