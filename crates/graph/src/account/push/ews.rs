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
    let scopes = translate_ews_scopes(&account, pending, &mut outcomes, &mut operational).await;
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
) -> Vec<EwsSubscriptionScope> {
    let mut translated = Vec::new();
    let mut chunk_failures: HashMap<String, AccountError> = HashMap::new();
    let mut budgets: HashMap<String, bifrost_types::ThrottleBudget> = HashMap::new();
    for input_ids in translation_input_chunks(&pending) {
        let client = account.mailboxes.primary();
        match crate::account::translate::translate(client, input_ids.clone(), "restId", "ewsId")
            .await
        {
            // Only answers for ids THIS POST asked about are kept. The
            // answers are pooled across chunks, so an unsolicited answer for
            // an id another chunk carried would otherwise satisfy that id
            // even when its own POST failed, and hide the failure.
            Ok(response) => {
                // The budget this POST was metered against, read when it
                // answered, so a per-id throttle inside it holds that budget
                // even if the primary address changes before reconciling.
                let budget = client.mailbox_budget();
                for id in &input_ids {
                    budgets.insert(id.clone(), budget.clone());
                }
                translated.extend(
                    response
                        .value
                        .into_iter()
                        .filter(|answer| input_ids.contains(&answer.source_id)),
                );
            }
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
    reconcile_translated_ews_scopes(
        pending,
        translated,
        &TranslationEvidence {
            chunk_failures,
            budgets,
        },
        outcomes,
        operational,
    )
}

/// What the translation POSTs left beside their answers: the transport error
/// for every id whose chunk failed, and the mailbox budget each answered
/// chunk was metered against.
#[derive(Default)]
pub(super) struct TranslationEvidence {
    pub(super) chunk_failures: HashMap<String, AccountError>,
    pub(super) budgets: HashMap<String, bifrost_types::ThrottleBudget>,
}

/// Per-id `errorDetails` codes that report the mailbox or service being
/// momentarily unable to convert, rather than a verdict on the id. Graph
/// does not document the codes a `convertIdResult` can carry, so this is
/// the Exchange transient vocabulary, matched exactly.
///
/// The list is deliberately closed. A code read as transient fails the
/// whole subscribe with `Err`, and a reopen's recreate ask aborts on it, so
/// a misread permanent code would keep the reopen failing; a transient code
/// misread as a refusal only leaves that folder polling until the next push
/// ask, which asks for a refused scope again. Unknown and message-only
/// `errorDetails` therefore stay refusals.
const TRANSIENT_TRANSLATION_CODES: &[&str] = &[
    "ErrorServerBusy",
    "TooManyRequests",
    "ErrorMailboxStoreUnavailable",
    "MailboxStoreUnavailable",
    "ErrorTimeoutExpired",
    "ErrorInternalServerTransientError",
    "ErrorMailboxMoveInProgress",
];

/// The throttling subset of `TRANSIENT_TRANSLATION_CODES`: these hold the
/// mailbox budget the POST was metered against.
const THROTTLED_TRANSLATION_CODES: &[&str] = &["ErrorServerBusy", "TooManyRequests"];

/// What one `convertIdResult` says about its id, before duplicates are
/// reconciled.
#[derive(Debug, Clone, PartialEq, Eq)]
enum IdVerdict {
    Converted(String),
    /// `errorDetails` with a non-blank code or message, and no target.
    Refused {
        code: Option<String>,
        message: Option<String>,
    },
    /// Anything else: no target and no usable error, an unusable target, or
    /// a target AND an error object (which one did Graph mean?).
    Malformed,
}

/// A converted id must be something EWS can carry as an opaque `Id`
/// attribute: non-empty, with no whitespace or control character anywhere.
/// It is never trimmed or rewritten.
fn usable_ews_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn non_blank(text: Option<&String>) -> Option<String> {
    text.filter(|text| !text.trim().is_empty()).cloned()
}

fn id_verdict(answer: &TranslatedExchangeId) -> IdVerdict {
    // A blank `targetId` is read as absent: serializers emit an empty
    // string as readily as a null, and Microsoft's contract leaves the
    // target out of a failed conversion.
    let target = answer
        .target_id
        .as_ref()
        .filter(|target| !target.trim().is_empty());
    match (target, &answer.error_details) {
        (Some(target), None) if usable_ews_id(target) => IdVerdict::Converted(target.clone()),
        (None, Some(details)) => {
            let code = non_blank(details.code.as_ref());
            let message = non_blank(details.message.as_ref());
            if code.is_none() && message.is_none() {
                IdVerdict::Malformed
            } else {
                IdVerdict::Refused { code, message }
            }
        }
        _ => IdVerdict::Malformed,
    }
}

/// Folds every answer Graph gave for one id into one verdict. Agreeing
/// duplicates are one answer: two copies of the same conversion or the same
/// refusal subscribe or refuse the same folder, and failing on harmless
/// redundancy would give it an omission's cost. Refusals agree on their
/// code when they carry one (the message is diagnostics), else on the
/// message. Any malformed copy makes the id malformed; answers that
/// disagree otherwise are `None`.
fn fold_verdicts(answers: &[&TranslatedExchangeId]) -> Option<IdVerdict> {
    let verdicts: Vec<IdVerdict> = answers.iter().map(|answer| id_verdict(answer)).collect();
    if verdicts.contains(&IdVerdict::Malformed) {
        return Some(IdVerdict::Malformed);
    }
    let mut verdicts = verdicts.into_iter();
    let first = verdicts.next()?;
    for next in verdicts {
        let agrees = match (&first, &next) {
            (IdVerdict::Converted(a), IdVerdict::Converted(b)) => a == b,
            (
                IdVerdict::Refused {
                    code: Some(a),
                    message: _,
                },
                IdVerdict::Refused {
                    code: Some(b),
                    message: _,
                },
            ) => a == b,
            (
                IdVerdict::Refused {
                    code: None,
                    message: a,
                },
                IdVerdict::Refused {
                    code: None,
                    message: b,
                },
            ) => a == b,
            _ => false,
        };
        if !agrees {
            return None;
        }
    }
    Some(first)
}

/// The operational fault for a per-id answer carrying a transient code:
/// an idempotent preflight that did not convert, so a plain retry, and for
/// a throttling code a hold on the budget the POST was metered against
/// (no provider timing exists per id, so the hold takes the hintless wait).
fn transient_translation_error(
    code: &str,
    error_scope: ErrorScope,
    budget: Option<&bifrost_types::ThrottleBudget>,
) -> AccountError {
    use bifrost_types::{AccountErrorBuilder, Cause, PrimaryCause, ServerCause, WireCause};
    let primary = if THROTTLED_TRANSLATION_CODES.contains(&code) {
        PrimaryCause::Server(ServerCause::RateLimited {
            retry_hint: None,
            throttle: bifrost_types::Throttle {
                scope: Some(bifrost_types::ThrottleScope::Account),
                budgets: budget.cloned().into_iter().collect(),
                local_hold: false,
            },
        })
    } else {
        PrimaryCause::Server(ServerCause::Unavailable { retry_hint: None })
    };
    AccountErrorBuilder::new(primary)
        .operation(AccountOperation::PushSubscribe)
        .context(translate_error_context().identity())
        .idempotency_override(true)
        .scope(error_scope)
        .native_code(code.to_string())
        .push_cause(Cause::Wire(WireCause::Graph(crate::error::classify_code(
            code,
        ))))
        // A preflight: the subscription it gates was never sent.
        .push_cause(Cause::Attempt(bifrost_types::AttemptCause::new(
            bifrost_types::TransmissionState::Unsent,
        )))
        .try_build()
        .expect("valid transient translation classification")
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
/// for a folder two scopes share). Each id's answers are first folded into
/// one verdict (`fold_verdicts`), and the ways that can fail are distinct
/// enough to classify apart:
///
/// - refused (`errorDetails` with a non-blank code or message, no target):
///   Graph answered, and the answer is "not this id". Terminal,
///   scope-correlated, carries Graph's code. A code in
///   `TRANSIENT_TRANSLATION_CODES` is the exception: the mailbox could not
///   convert just now, which is an outage, not a verdict.
/// - the chunk carrying it never got an answer at all, because its POST
///   failed. `TranslationEvidence::chunk_failures` maps those ids to the
///   transport error, re-filed against each affected scope.
/// - omitted: Graph must answer every id it was given. A missing answer is
///   the provider breaking its own contract, not a malformed request. Checked
///   only after the chunk-failure lane, so a failed POST is never reported as
///   a contract violation.
/// - malformed or contradictory: neither a usable target nor a usable error,
///   a target beside an error object, or two answers for the id that
///   disagree. The same contract violation in other shapes; reading any of
///   them as a conversion or a refusal would claim a verdict Graph never
///   gave.
///
/// Every position filed for anything but a non-transient refusal is also
/// pushed onto `operational`: those are faults of the request, not verdicts
/// on the folder, and `subscribe_ews` fails the whole request on them.
///
/// None of these may degrade to sending the untranslated `restId`: EWS
/// cannot parse it, so the Subscribe would fail as an opaque
/// `SoapFaultCode::Unknown` instead of the diagnosable local error.
pub(super) fn reconcile_translated_ews_scopes(
    pending: Vec<PendingEwsScope>,
    translated: Vec<TranslatedExchangeId>,
    evidence: &TranslationEvidence,
    outcomes: &mut bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    operational: &mut Vec<bifrost_types::SubmissionIndex>,
) -> Vec<EwsSubscriptionScope> {
    let mut answers: HashMap<&str, Vec<&TranslatedExchangeId>> = HashMap::new();
    for entry in &translated {
        answers
            .entry(entry.source_id.as_str())
            .or_default()
            .push(entry);
    }
    let mut subscribed = Vec::new();
    for (item, scope, source_id) in pending {
        let error_scope = ErrorScope::Cursor(scope.clone());
        let Some(answer) = answers.get(source_id.as_str()) else {
            // A chunk whose POST failed has no answers, and the failure is
            // this scope's, not the provider breaking its contract. Re-file
            // the transport error against the scope so the ledger names the
            // folder rather than reporting an omission Graph never had the
            // chance to commit.
            if let Some(error) = evidence.chunk_failures.get(&source_id) {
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
        let violation = |detail: &'static str| {
            protocol_violation(
                ProtocolErrorKind::ContractViolation,
                AccountOperation::PushSubscribe,
                Some(error_scope.clone()),
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                detail,
            )
        };
        let error = match fold_verdicts(answer) {
            Some(IdVerdict::Converted(ews_folder_id)) => {
                outcomes.push_succeeded(item, scope.clone());
                subscribed.push(EwsSubscriptionScope {
                    scope,
                    ews_folder_id,
                });
                continue;
            }
            Some(IdVerdict::Refused {
                code: Some(code), ..
            }) if TRANSIENT_TRANSLATION_CODES.contains(&code.as_str()) => {
                operational.push(item);
                transient_translation_error(&code, error_scope, evidence.budgets.get(&source_id))
            }
            Some(IdVerdict::Refused { code, message }) => id_translation_refused(
                AccountOperation::PushSubscribe,
                error_scope,
                code.as_deref(),
                message.as_deref(),
                bifrost_types::TransmissionState::Acknowledged,
            ),
            Some(IdVerdict::Malformed) => {
                operational.push(item);
                violation("translateExchangeIds answered without one usable target id or error")
            }
            None => {
                operational.push(item);
                violation("translateExchangeIds answered a subscribed folder twice, differently")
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
        .await;
        assert_eq!(translated.len(), 1);
        assert_eq!(client.rest_requests().len(), 2);
    }
}
