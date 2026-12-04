//! The EWS streaming arm of `push_subscribe`: which scopes a streaming
//! session can subscribe to at all, the one-shot `restId` -> `ewsId`
//! translation their Subscribe body needs, and the registered subscription
//! state the session reads.
//!
//! The engine drives sessions in `super::super::ews_stream`. Registration
//! creates no EWS subscription and starts no provider worker.

use std::collections::{HashMap, HashSet};

use bifrost_types::{
    AccountError, AccountOperation, CursorScope, ErrorScope, ProtocolErrorKind, SubscriptionHandle,
};

use crate::account::GraphAccount;
use crate::account::graph_error::{
    GraphErrorContext, id_translation_refused, into_account_error, protocol_violation,
};

use super::common::{
    account_closed_error, ews_handle, new_handle_token, operational_push_fault,
    unsupported_push_scope_error,
};
use super::dispatch::{ArmOutcome, finalize_push_outcomes, handle_less, push_subscription};

#[derive(Debug, Clone)]
pub(crate) struct EwsSubscriptionState {
    /// The Graph cursor scope and EWS id for its folder. Graph `restId` and
    /// EWS `ewsId` are distinct opaque formats. The live EWS subscription id
    /// is NOT stored here: it is minted per session Subscribe, recorded in
    /// the account's EWS release ledger, and released at the session's end
    /// (or by a later session or `close()` when the session was dropped).
    pub(crate) scopes: Vec<EwsSubscriptionScope>,
}

#[derive(Debug, Clone)]
pub(crate) struct EwsSubscriptionScope {
    pub(crate) scope: CursorScope,
    pub(crate) ews_folder_id: String,
}

#[cfg(test)]
pub(super) use crate::account::translate::{ConvertIdError, TranslateExchangeIdsResponse};
pub(super) use crate::account::translate::{
    TRANSLATE_EXCHANGE_IDS_MAX_INPUTS, TranslatedExchangeId,
};

/// The Graph `restId` this scope contributes to the EWS Subscribe request, or
/// `None` when an EWS streaming session cannot subscribe to it at all.
///
/// Two exclusions, both of which the session would otherwise turn into a
/// remote failure that reads as a provider fault instead of the caller's
/// unsupported request:
///
/// - A non-`FolderType` scope contributes nothing to the Subscribe body's
///   `FolderIds`, so a request built only from such scopes ships an empty
///   `<t:FolderIds></t:FolderIds>` and EWS rejects the whole subscription.
/// - A foreign (shared-mailbox) folder is addressable only with that
///   mailbox's EWS routing headers, and the Subscribe path sends
///   `EwsHeaders::default()`. Its native folder id would be resolved
///   against the PRIMARY mailbox's namespace - a wrong folder or a miss,
///   never the intended one. Mailbox-grouped EWS subscriptions are the fix;
///   until then this rejects rather than silently mis-targets.
///
/// Returning the id rather than a bool fuses the check with the extraction:
/// the translation request, the reconciliation, and the retained state all
/// read the one string this produced, so no later phase can re-derive it
/// differently or have to assert a shape the predicate already guaranteed.
#[cfg(test)]
pub(super) fn ews_subscribable_folder_id(scope: &CursorScope) -> Option<String> {
    crate::account::scope::GraphScope::parse(scope)
        .ok()?
        .ews_folder_id()
}

/// The EWS arm of `push_subscribe`: translate, close the ledger, and only
/// then register the scopes and wake the session.
///
/// The ledger is closed before the registration for the same reason as the
/// webhook arm: a `finalize` failure after the insert returned `Err` with no
/// handle over a registration a session kept streaming and nothing could
/// ever unsubscribe. This arm creates nothing server-side before the insert
/// (the session owns the EWS Subscribe), so closing first leaves a failure
/// with nothing to undo.
pub(super) async fn subscribe_ews(
    account: GraphAccount,
    eligible: Vec<(
        bifrost_types::SubmissionIndex,
        CursorScope,
        crate::account::scope::GraphScope,
    )>,
    mut outcomes: bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    expected: &[bifrost_types::SubmissionIndex],
) -> Result<ArmOutcome, AccountError> {
    let mut pending = Vec::with_capacity(eligible.len());
    for (item, scope, parsed) in eligible {
        // An unsubscribable shape (non-`FolderType`, or a foreign mailbox
        // this Subscribe cannot route to) is that scope's refusal, not the
        // request's: its valid siblings still get a live subscription.
        let Some(source_id) = parsed.ews_folder_id() else {
            outcomes.push_failed(item, unsupported_push_scope_error(scope));
            continue;
        };
        pending.push((item, scope, source_id));
    }
    if pending.is_empty() {
        return handle_less(finalize_push_outcomes(outcomes, expected)?);
    }
    // A closed account is refused before the translation request, as the
    // webhook arm refuses before its first POST: registering here would only
    // leave a registration no session will ever stream, since every session
    // ends on the cancelled token. `shutdown` is cancelled by
    // `close()` alone, so a live account never takes this branch.
    if account.shutdown.is_cancelled() {
        return Err(account_closed_error());
    }
    let mut operational = Vec::new();
    let scopes = translate_ews_scopes(&account, pending, &mut outcomes, &mut operational).await?;
    let outcomes = finalize_push_outcomes(outcomes, expected)?;
    // An operational fault on ANY scope (a failed POST, an answer Graph owed
    // and did not give) fails the whole request, even when other scopes
    // translated. The request failed rather than being refused, and the
    // caller is told so as a whole: a reopen retries and paces, lost
    // authorization reaches the reauthorization prompt, a consumer sees the
    // outage. Registering the translated part and returning `Ok` instead put
    // the fault on the failed lane, where the reopen's recreate ask (which
    // reads only the handle) committed with push silently degraded - not what
    // an enterprise user who lost the network or their sign-in expects.
    // Nothing is undone by refusing: the translation POST is a read-only id
    // conversion and nothing is registered yet. The cost is that a chunk
    // Graph persistently fails denies push to its translated siblings until
    // it clears; they keep polling meanwhile. Only a request whose failures
    // are all standing per-scope refusals answers `Ok`.
    if let Some(fault) = operational_push_fault(&operational, outcomes.failed()) {
        return Err(fault);
    }
    if scopes.is_empty() {
        return handle_less(outcomes);
    }
    // An EWS handle carries no server state: the streaming subscription is
    // the session's and is released with it, so a handle retried on a
    // newer instance has nothing left to delete (`unsubscribe_ews` on an
    // unknown handle is the correct no-op).
    let handle = ews_handle(&new_handle_token()?);
    // Built before the registration, so its failure leaves nothing live.
    let subscription = push_subscription(Some(handle.clone()), outcomes)?;
    if !account
        .ews
        .register(&account.shutdown, handle.clone(), scopes)
        .await
    {
        return Err(account_closed_error());
    }
    Ok(subscription)
}

/// The error context for the translation request itself.
///
/// The operation stays `PushSubscribe` - that IS what the caller asked for,
/// and borrowing an unrelated idempotent operation would put a name in every
/// telemetry export that no call site matches. What the context corrects is
/// the recovery derivation: `PushSubscribe` is non-idempotent, so an
/// in-flight transport drop would derive
/// `Reconcile(TransportDropAfterSend, [CheckTarget])` and send the engine
/// looking for a subscription to probe. This POST is a read-only id
/// conversion that runs BEFORE any local subscription state, EWS
/// subscription, or handle exists: there is no target, nothing was created,
/// and repeating it is free.
pub(super) fn translate_error_context() -> GraphErrorContext {
    GraphErrorContext::graph(AccountOperation::PushSubscribe).idempotent()
}

/// Converts Graph REST ids into the EWS ids required by this subscription's
/// SOAP request and its notification folder ids. The response can be
/// unordered, and is fanned out over several requests once the folder count
/// passes Graph's cap, so each scope is preserved by matching its `sourceId`
/// rather than by position.
pub(super) async fn translate_ews_scopes(
    account: &GraphAccount,
    pending: Vec<PendingEwsScope>,
    outcomes: &mut bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    operational: &mut Vec<bifrost_types::SubmissionIndex>,
) -> Result<Vec<EwsSubscriptionScope>, AccountError> {
    let mut translated = Vec::new();
    let mut chunk_failures: HashMap<String, AccountError> = HashMap::new();
    for input_ids in translation_input_chunks(&pending) {
        match crate::account::translate::translate(
            account.mailboxes.primary(),
            input_ids.clone(),
            "restId",
            "ewsId",
        )
        .await
        {
            // Only answers for ids THIS POST asked about are kept. The
            // answers are pooled across chunks, so an unsolicited answer for
            // an id another chunk carried would otherwise satisfy that id
            // even when its own POST failed, and hide the failure.
            Ok(response) => translated.extend(
                response
                    .value
                    .into_iter()
                    .filter(|answer| input_ids.contains(&answer.source_id)),
            ),
            Err(error) => {
                // The chunk fan-out exists because Graph caps `inputIds`, so a
                // large mailbox's folders are split across POSTs for a reason
                // that has nothing to do with them. One chunk's transport
                // failure is evidence about that chunk's ids only: failing the
                // whole request discarded every answer already collected and
                // denied push to folders Graph had successfully translated.
                // Attribute it to the scopes that chunk carried, so the error
                // names the folders it was about. The scopes are also reported
                // as OPERATIONAL failures, and the arm turns any of those into
                // a whole-request `Err`, because an outage is not a refusal.
                let error = into_account_error(error, translate_error_context());
                for source_id in &input_ids {
                    chunk_failures.insert(source_id.clone(), error.clone());
                }
            }
        }
    }
    Ok(reconcile_translated_ews_scopes(
        pending,
        translated,
        &chunk_failures,
        outcomes,
        operational,
    ))
}

/// One scope that passed the shape checks, carried with its lane id and the
/// REST folder id the translation request will submit for it.
pub(super) type PendingEwsScope = (bifrost_types::SubmissionIndex, CursorScope, String);

/// The `inputIds` collections one subscription's translation needs.
///
/// Two scopes can name the same folder - an `Email` and a `Contact` scope
/// over one container decode to the same native id - and Graph caps
/// `inputIds` at `TRANSLATE_EXCHANGE_IDS_MAX_INPUTS`, rejecting the whole
/// request above it. So deduplicate first (that alone keeps a mailbox under
/// the cap for the folder counts that produce duplicates) and then chunk, so
/// a genuinely large mailbox fans out instead of failing before EWS setup is
/// even attempted. First-seen order is preserved so the chunk boundaries are
/// deterministic and a failure names a stable set of ids.
pub(super) fn translation_input_chunks(pending: &[PendingEwsScope]) -> Vec<Vec<String>> {
    let mut seen = HashSet::new();
    let mut unique = Vec::with_capacity(pending.len());
    for (_, _, source_id) in pending {
        if seen.insert(source_id.as_str()) {
            unique.push(source_id.clone());
        }
    }
    unique
        .chunks(TRANSLATE_EXCHANGE_IDS_MAX_INPUTS)
        .map(<[String]>::to_vec)
        .collect()
}

/// Pairs every submitted scope back with its translated EWS id, or fails the
/// subscription.
///
/// One answer can serve several scopes (the deduplicated request asked once
/// for a folder two scopes share), and the three ways an answer can fail are
/// distinct enough to classify apart:
///
/// - refused (`errorDetails`, no target): Graph answered, and the answer is
///   "not this id". Terminal, scope-correlated, carries Graph's code.
/// - the chunk carrying it never got an answer at all, because its POST
///   failed. `chunk_failures` maps those ids to the transport error, which is
///   re-filed against each affected scope as an operational fault, which
///   fails the whole request in `subscribe_ews`.
/// - omitted: Graph must answer every id it was given. A missing answer is
///   the provider breaking its own contract, not a malformed request. Checked
///   only after the chunk-failure lane, so a failed POST is never reported as
///   a contract violation.
/// - answered with neither a target nor an error: the same contract
///   violation in a different shape, and the one case where falling through
///   would leave a scope with no id at all.
///
/// Every position filed for a failed chunk or a contract violation is also
/// pushed onto `operational`: those are faults of the request, not verdicts
/// on the folder, and only a refusal (`errorDetails` carrying a non-blank
/// code or message) is a standing per-scope answer. An `errorDetails` with
/// nothing in it is no evidence of a refusal, so it is the contract
/// violation too.
///
/// None of the three may degrade to sending the untranslated `restId`: EWS
/// cannot parse it, so the Subscribe would fail as an opaque
/// `SoapFaultCode::Unknown` instead of the diagnosable local error.
pub(super) fn reconcile_translated_ews_scopes(
    pending: Vec<PendingEwsScope>,
    translated: Vec<TranslatedExchangeId>,
    chunk_failures: &HashMap<String, AccountError>,
    outcomes: &mut bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    operational: &mut Vec<bifrost_types::SubmissionIndex>,
) -> Vec<EwsSubscriptionScope> {
    let answers: HashMap<String, TranslatedExchangeId> = translated
        .into_iter()
        .map(|entry| (entry.source_id.clone(), entry))
        .collect();
    let mut subscribed = Vec::new();
    for (item, scope, source_id) in pending {
        let error_scope = ErrorScope::Cursor(scope.clone());
        let Some(answer) = answers.get(&source_id) else {
            // A chunk whose POST failed has no answers, and the failure is
            // this scope's, not the provider breaking its contract. Re-file
            // the transport error against the scope so the ledger names the
            // folder rather than reporting an omission Graph never had the
            // chance to commit.
            if let Some(error) = chunk_failures.get(&source_id) {
                let error = error
                    .clone()
                    .into_builder()
                    .scope(error_scope)
                    .try_build()
                    .unwrap_or_else(|_| error.clone());
                outcomes.push_failed(item, error);
                operational.push(item);
                continue;
            }
            operational.push(item);
            outcomes.push_failed(
                item,
                protocol_violation(
                    ProtocolErrorKind::ContractViolation,
                    AccountOperation::PushSubscribe,
                    Some(error_scope),
                    // A preflight: the subscription it gates was never sent.
                    bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    "translateExchangeIds omitted a subscribed folder",
                ),
            );
            continue;
        };
        if let Some(ews_folder_id) = answer
            .target_id
            .as_ref()
            .filter(|target| !target.trim().is_empty())
        {
            outcomes.push_succeeded(item, scope.clone());
            subscribed.push(EwsSubscriptionScope {
                scope,
                ews_folder_id: ews_folder_id.clone(),
            });
            continue;
        }
        let refusal = answer.error_details.as_ref().filter(|details| {
            [&details.code, &details.message]
                .into_iter()
                .flatten()
                .any(|text| !text.trim().is_empty())
        });
        let error = match refusal {
            Some(details) => id_translation_refused(
                AccountOperation::PushSubscribe,
                error_scope,
                details.code.as_deref(),
                details.message.as_deref(),
                bifrost_types::TransmissionState::Acknowledged,
            ),
            None => {
                operational.push(item);
                protocol_violation(
                    ProtocolErrorKind::ContractViolation,
                    AccountOperation::PushSubscribe,
                    Some(error_scope),
                    bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    "translateExchangeIds answered without a target id or error details",
                )
            }
        };
        outcomes.push_failed(item, error);
    }
    subscribed
}

pub(super) async fn unsubscribe_ews(
    account: GraphAccount,
    handle: SubscriptionHandle,
) -> Result<(), AccountError> {
    account.ews.remove(&handle).await;
    Ok(())
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    #[tokio::test]
    async fn translate_exchange_ids_is_declared_idempotent() {
        let client = crate::client::GraphClient::new("token");
        let mut policy = bifrost_net::RetryPolicy::default();
        policy.max_attempts = 2;
        policy.initial_backoff = std::time::Duration::ZERO;
        policy.max_backoff = std::time::Duration::ZERO;
        client.script_wire(
            [
                bifrost_net::test_support::Canned::Error(bifrost_net::Error::Network {
                    message: "lost".into(),
                    transmission_state: bifrost_types::TransmissionState::InFlight,
                    source: None,
                }),
                bifrost_net::test_support::canned(
                    reqwest::StatusCode::OK,
                    br#"{"value":[{"sourceId":"f1","targetId":"ews-f1"}]}"#,
                ),
            ],
            policy,
        );
        let account = GraphAccount::new_for_tests_with_shared(
            client.clone(),
            crate::account::PushMode::GraphSubscriptions,
            &[],
        );
        let mut outcomes = bifrost_types::BatchOutcomeBuilder::new();
        let translated = translate_ews_scopes(
            &account,
            vec![(
                bifrost_types::SubmissionIndex(0),
                CursorScope::Folder(bifrost_types::FolderId("f1".into())),
                "f1".into(),
            )],
            &mut outcomes,
            &mut Vec::new(),
        )
        .await
        .unwrap();
        assert_eq!(translated.len(), 1);
        assert_eq!(client.rest_requests().len(), 2);
    }
}
