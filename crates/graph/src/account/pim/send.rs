//! Send and scheduled send: the submit doors, send-as stamping, and
//! the deferred-send-time property with its opaque handle codec.

use crate::account::GraphAccount;
use crate::account::GraphClient;
use crate::account::graph_error::{
    GraphErrorContext, into_account_error, invalid_argument_account_error,
    unsupported_account_error,
};
use crate::client::Resource;
use base64::Engine;
use bifrost_types::{
    AccountError, AccountOperation, CorrelationToken, DraftHandle, ObjectId, PrincipalId,
    ScheduledSendHandle, SendAs, SubmissionRef,
};
use bifrost_types::{
    Application, ErrorScope, PartialCommitBuilder, PrimaryLeg, StepEffect, StepReplay, StepTargets,
    TargetRef, TargetRole,
};
use serde_json::{Value, json};

use super::common::*;
use super::drafts::*;

pub(crate) async fn send_message(
    account: GraphAccount,
    request: bifrost_types::SendRequest,
) -> Result<SubmissionRef, AccountError> {
    if !request.attachments_uploaded.is_empty() {
        return Err(unsupported_account_error(AccountOperation::Send));
    }
    if let Some(at) = request.scheduled {
        // Graph has no documented hard cap on deferred-send time;
        // rely on server rejection for an unreasonable window. Only
        // the past-instant rule is enforced client-side.
        bifrost_types::validate_scheduled(at, None)?;
    }
    let scheduled = request.scheduled;
    // Resolve the API-path client up front: a personal send uses the
    // primary `/me` client; a send-as routes the entire
    // draft-create-stamp-send cycle through the shared mailbox's
    // `/users/{id}` client so the draft is owned by the shared mailbox.
    let client = match &request.send_as {
        None => account.mailboxes.primary(),
        Some(send_as) => account
            .mailboxes
            .shared_client(&send_as.mailbox().0)
            .ok_or_else(|| {
                send_as_rejection(account.capabilities.pim_methods.send_as, send_as.mailbox())
            })?,
    };
    // Built before the draft exists, so an instant Graph cannot represent is
    // refused without leaving a created draft behind.
    let deferred = scheduled
        .map(|at| deferred_send_time_body(at, AccountOperation::Send))
        .transpose()?;
    let mut message = message_from_send_request(&request)?;
    if let Some(send_as) = &request.send_as {
        apply_send_as(&mut message, send_as, account.user_email.as_deref());
    }
    let owner = request
        .send_as
        .as_ref()
        .map(|send_as| send_as.mailbox().0.as_str());
    let token = new_send_draft_token()?;
    let lookup_handle = DraftHandle(encode_scheduled_send_handle(
        owner,
        &format!("{SEND_DRAFT_HANDLE_PREFIX}{token}"),
    ));
    // Appended, never assigned: the array may already carry the reply
    // threading properties, and the token must ride the same create so a
    // draft resumed by lookup after a lost answer is already threaded.
    let token_property = json!({
        "id": SEND_DRAFT_PROPERTY_ID,
        "value": token,
    });
    match message.get_mut("singleValueExtendedProperties") {
        Some(Value::Array(properties)) => properties.push(token_property),
        _ => message["singleValueExtendedProperties"] = json!([token_property]),
    }
    let created = post_draft_message(client, &message)
        .await
        .map_err(|error| draft_create_error(error, lookup_targets(&lookup_handle)))?;
    let draft = send_created_draft(
        &created,
        "Graph draft create did not return an id",
        lookup_targets(&lookup_handle),
    )?;
    // The handle a failure names: a retry passes it to `draft_send`, which
    // routes a send-as draft back to the shared mailbox that owns it.
    let retry_handle = DraftHandle(encode_scheduled_send_handle(owner, &draft.0));
    if let Some(body) = &deferred {
        // Stamp PidTagDeferredSendTime on the draft before send so
        // Graph queues it for deferred delivery.
        stamp_deferred_send_time(&account, owner, &draft, body, AccountOperation::Send)
            .await
            .map_err(|e| send_progress_error(e, &retry_handle, true, false, false))?;
    }
    send_draft_message(client, &draft, AccountOperation::Send)
        .await
        .map_err(|(error, application)| {
            submission_progress_error(error, &retry_handle, true, scheduled.is_some(), application)
        })?;
    evict_draft_etag(&account, owner, &draft).await;
    // For a scheduled send-as, the draft lives in the shared mailbox, not
    // `/me`; the cancel/reschedule handle must carry the owning mailbox so
    // those ops route to the same `/users/{id}` client the draft was
    // created on (a bare draft id would 404 against `/me`).
    if scheduled.is_some() {
        // The empty 202 acknowledges /send. It supplies neither a queued
        // item id nor evidence that the draft id can still address the item.
        return Ok(SubmissionRef::Scheduled(ScheduledSendHandle(
            encode_scheduled_send_handle(owner, &draft.0),
        )));
    }
    Ok(sent_draft_correlation(&draft))
}

/// The receipt id of an immediate Graph send. Graph mints no id for the sent
/// message: sending moves the draft to Sent Items, and without immutable ids
/// (this crate requests none) the pre-send draft id is not guaranteed to
/// address the Sent copy. It is therefore a correlation token, never a
/// `SubmissionRef::Message` a consumer would hand to a message door.
pub(super) fn sent_draft_correlation(draft: &DraftHandle) -> SubmissionRef {
    SubmissionRef::Correlation(CorrelationToken(draft.0.clone()))
}

pub(crate) async fn send_raw_message(
    account: GraphAccount,
    raw: bytes::Bytes,
    _save_to_sent: Option<bool>,
) -> Result<SubmissionRef, AccountError> {
    // Graph also accepts base64 MIME directly on `sendMail`; this path
    // instead imports it by POSTing the base64 of the octets to `/messages`
    // with `Content-Type: text/plain`, which creates a draft, then sends
    // that draft, so the created message has an id to report. Graph always files
    // the sent copy in Sent, so `save_to_sent` has no Graph-side toggle.
    let client = account.mailboxes.primary();
    // The MIME import has no separate per-create token. Outlook users
    // expect their MIME bytes preserved and an ambiguous import surfaced
    // without another create that could leave a second draft.
    let base64_mime = base64::engine::general_purpose::STANDARD.encode(&raw);
    let path = format!("{}/messages", client.api_path_prefix());
    let created: Value = client
        .post_mime(
            Resource::Outlook,
            &path,
            bytes::Bytes::from(base64_mime),
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .map_err(|error| draft_create_error(error, StepTargets::unknown()))?;
    let draft = send_created_draft(
        &created,
        "Graph MIME import did not return an id",
        StepTargets::unknown(),
    )?;
    send_draft_message(client, &draft, AccountOperation::Send)
        .await
        .map_err(|(error, application)| {
            submission_progress_error(error, &draft, true, false, application)
        })?;
    evict_draft_etag(&account, None, &draft).await;
    Ok(sent_draft_correlation(&draft))
}

/// Encode the owning-mailbox discriminator into a scheduled-send handle.
/// `None` mailbox yields a bare draft id (primary `/me` draft).
pub(super) fn encode_scheduled_send_handle(mailbox: Option<&str>, draft_id: &str) -> String {
    crate::account::foreign::qualify_with_owner(mailbox, draft_id)
}

/// Split a scheduled-send handle back into `(owning mailbox, draft id)`.
/// A handle with no separator is a primary draft (`None` mailbox).
pub(super) fn decode_scheduled_send_handle(handle: &str) -> (Option<&str>, &str) {
    crate::account::foreign::GraphId::parse_owned(handle).owner_native()
}

/// Resolve the `GraphClient` a scheduled-send handle was created on: the
/// shared-mailbox client when the handle carries an owning mailbox, else
/// the primary client.
pub(super) fn client_for_scheduled_send_handle<'a>(
    account: &'a GraphAccount,
    mailbox: Option<&str>,
) -> Result<&'a GraphClient, AccountError> {
    // Share routing with every other persisted owner-qualified identity. Keep
    // the send door's caller-facing refusal for an unconfigured send-as owner.
    account
        .mailboxes
        .client_for_owner(mailbox)
        .map_err(|_| send_as_unknown_mailbox(&PrincipalId(mailbox.unwrap_or_default().to_string())))
}

/// Stamp Graph's `from` / `sender` fields from a `SendAs` directive.
/// `from` is the author header; `sender` is the on-behalf-of
/// discriminator. The two arms differ deliberately on `from`:
/// `As` overrides any consumer-set `from` (`insert`), because its
/// contract is author == sender == mailbox; `OnBehalfOf` honors a
/// consumer-set `from` (`entry(..).or_insert_with`), filling it only
/// when absent, because an explicit author is a legitimate divergence
/// there.
pub(super) fn apply_send_as(message: &mut Value, send_as: &SendAs, user_email: Option<&str>) {
    let mailbox = send_as.mailbox();
    let mailbox_recipient = json!({ "emailAddress": { "address": mailbox.0 } });
    // `message_from_draft_patch` always returns `Value::Object`.
    let obj = message.as_object_mut().expect("message is an object");
    match send_as {
        SendAs::As(_) => {
            obj.insert("from".to_string(), mailbox_recipient.clone());
            obj.insert("sender".to_string(), mailbox_recipient);
        }
        SendAs::OnBehalfOf(_) => {
            obj.entry("from")
                .or_insert_with(|| mailbox_recipient.clone());
            // When the config carries the authenticated user's own
            // address, stamp it as `sender`; otherwise omit `sender`
            // and let Graph populate it from the authenticated context.
            if let Some(me) = user_email {
                obj.insert(
                    "sender".to_string(),
                    json!({ "emailAddress": { "address": me } }),
                );
            }
        }
        // `SendAs` is `#[non_exhaustive]`; a future mode falls back to
        // the most conservative stamping (author == sender == mailbox),
        // so a new variant can never leak the authenticated user's own
        // mailbox as the visible sender.
        _ => {
            obj.insert("from".to_string(), mailbox_recipient.clone());
            obj.insert("sender".to_string(), mailbox_recipient);
        }
    }
}

/// A `send_as` request targeting a mailbox not registered on this
/// account (`shared_clients` is seeded at construction, and the account
/// advertises `pim_methods.send_as` only when it is non-empty). The
/// provider supports send-as; this specific mailbox is just not
/// configured, so it is a caller error (`Request(Malformed)`), not
/// `Unsupported`.
///
/// `InvalidArgument` rather than the plain `Malformed` detail, and with
/// the same `send_as.mailbox` field pointer JMAP uses on this rejection:
/// the two backends that advertise the flag are the two a consumer can
/// get this answer from, and a UI that highlights the offending input
/// should not have to know which one it is talking to.
#[must_use]
pub(super) fn send_as_unknown_mailbox(mailbox: &PrincipalId) -> AccountError {
    // This helper also validates persisted scheduled-send handles, where an
    // unknown owner remains a bad handle even after the last share is removed.
    send_as_rejection(true, mailbox)
}

fn send_as_rejection(available: bool, mailbox: &PrincipalId) -> AccountError {
    bifrost_types::compose::classify_send_as_rejection(
        available,
        bifrost_types::Protocol::Graph,
        bifrost_types::DiagnosticText::support_only(format!(
            "shared mailbox not configured on this account: {}",
            mailbox.0
        )),
    )
    .into_builder()
    .context(
        crate::account::graph_error::GraphErrorContext::graph(AccountOperation::Send).identity(),
    )
    .try_build()
    .expect("valid Graph send-as rejection")
}

/// MAPI proptag form for `PidTagDeferredSendTime` (`PT_SYSTIME 0x3FEF`),
/// the single-valued extended property Graph reads to defer a send.
pub(super) const DEFERRED_SEND_TIME_PROPERTY_ID: &str = "SystemTime 0x3FEF";

/// PATCH a draft's `PidTagDeferredSendTime` extended property with a body
/// from `deferred_send_time_body`. Used both by the scheduled send path and
/// by `reschedule_send` to write the message property. The body is
/// built by the caller before any server write, so an unrepresentable
/// instant fails first.
pub(super) async fn stamp_deferred_send_time(
    account: &GraphAccount,
    owner: Option<&str>,
    draft: &DraftHandle,
    body: &Value,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let client = client_for_scheduled_send_handle(account, owner)?;
    let path = format!(
        "{}/messages/{}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(&draft.0)
    );
    client
        .patch(
            Resource::Outlook,
            &path,
            body,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(|e| into_account_error(e, GraphErrorContext::graph(operation)))?;
    evict_draft_etag(account, owner, draft).await;
    Ok(())
}

/// The `MessagePatch` body that stamps `PidTagDeferredSendTime` on a
/// Graph draft. An instant Graph cannot represent is `Request(Malformed)`
/// for `operation`.
pub(super) fn deferred_send_time_body(
    at: std::time::SystemTime,
    operation: AccountOperation,
) -> Result<Value, AccountError> {
    Ok(json!({
        "singleValueExtendedProperties": [{
            "id": DEFERRED_SEND_TIME_PROPERTY_ID,
            "value": graph_iso8601_utc(at, operation)?
        }]
    }))
}

pub(crate) async fn cancel_scheduled_send(
    account: GraphAccount,
    handle: ScheduledSendHandle,
) -> Result<bifrost_types::CancelSendReceipt, AccountError> {
    // The handle routes DELETE through the owning mailbox. The response
    // acknowledges message deletion. Graph documents no queue-abort
    // precondition or result for this DELETE, and a preceding GET could
    // race delivery. MS-OXOMSG defines RopAbortSubmit for queued messages.
    let (mailbox, draft_id) = decode_scheduled_send_handle(&handle.0);
    let client = client_for_scheduled_send_handle(&account, mailbox)?;
    let path = format!(
        "{}/messages/{}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(draft_id)
    );
    client
        .delete(Resource::Outlook, &path, bifrost_net::ReplayPolicy::Never)
        .await
        .map_err(|e| {
            into_account_error(
                e,
                GraphErrorContext::graph(AccountOperation::CancelScheduledSend),
            )
        })?;
    evict_draft_etag(&account, mailbox, &DraftHandle(draft_id.to_string())).await;
    Ok(bifrost_types::CancelSendReceipt::WithdrawalUnconfirmed)
}

pub(crate) async fn reschedule_send(
    account: GraphAccount,
    handle: ScheduledSendHandle,
    scheduled: std::time::SystemTime,
) -> Result<ScheduledSendHandle, AccountError> {
    bifrost_types::validate_scheduled(scheduled, None)?;
    // Route the property write through the draft's owning mailbox. Graph
    // acknowledges a message update. Outlook users need separate evidence
    // that Exchange applied the new time to the pending submission.
    let (mailbox, draft_id) = decode_scheduled_send_handle(&handle.0);
    let draft = DraftHandle(draft_id.to_string());
    let body = deferred_send_time_body(scheduled, AccountOperation::RescheduleSend)?;
    stamp_deferred_send_time(
        &account,
        mailbox,
        &draft,
        &body,
        AccountOperation::RescheduleSend,
    )
    .await?;
    Ok(handle)
}

const SEND_DRAFT_HANDLE_PREFIX: &str = "send-draft:";
const SEND_DRAFT_PROPERTY_ID: &str =
    "String {d284110e-3aad-4110-a8c2-7d6bfe324147} Name BifrostSendDraft";

fn new_send_draft_token() -> Result<String, AccountError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| {
        into_account_error(
            crate::error::GraphError::RuntimeFailure {
                message: format!("send draft token entropy source failed: {error}"),
            },
            GraphErrorContext::graph(AccountOperation::Send),
        )
    })?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

fn lookup_targets(handle: &DraftHandle) -> StepTargets {
    StepTargets::at_least(vec![TargetRef::new(
        TargetRole::Subject,
        ErrorScope::Message {
            id: ObjectId(handle.0.clone()),
        },
    )])
}

pub(super) async fn resolve_send_draft(
    client: &GraphClient,
    native: DraftHandle,
) -> Result<DraftHandle, AccountError> {
    let Some(token) = native.0.strip_prefix(SEND_DRAFT_HANDLE_PREFIX) else {
        return Ok(native);
    };
    let operation = AccountOperation::DraftSend;
    let refuse = |detail| pim_protocol_error(operation, None, write_unsent(), detail);
    // A persisted handle is caller input. Admit only the generated token
    // format before interpolating it into an OData string literal.
    if !base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token)
        .is_ok_and(|bytes| bytes.len() == 16)
    {
        return Err(invalid_argument_account_error(
            operation,
            "draft",
            "Graph draft lookup handle has an invalid token",
        ));
    }
    let filter = format!(
        "singleValueExtendedProperties/any(ep:ep/id eq '{SEND_DRAFT_PROPERTY_ID}' and ep/value eq '{token}')"
    );
    let path = format!(
        "{}/messages?$filter={}&$select=id,isDraft&$top=2",
        client.api_path_prefix(),
        bifrost_net::url::encode_query_value(&filter),
    );
    let matches: crate::types::ODataCollection<Value> = client
        .get_json(Resource::Outlook, &path)
        .await
        .map_err(|error| {
            into_account_error(error, GraphErrorContext::graph(operation).idempotent())
        })?;
    // Outlook users retry the same draft. A missing lookup may reflect
    // delayed visibility, and ambiguity never authorizes a second create.
    if let [message] = matches.value.as_slice()
        && matches.next_link.is_none()
        && message["isDraft"].as_bool() == Some(true)
        && let Some(id) = created_draft_id(message)
    {
        return Ok(DraftHandle(id.to_owned()));
    }
    Err(refuse(
        "Graph draft lookup did not return exactly one usable draft",
    ))
}

fn created_draft_id(created: &Value) -> Option<&str> {
    created
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
}

fn draft_create_error(error: crate::error::GraphError, targets: StepTargets) -> AccountError {
    let status = submission_status(&error);
    let leaf = into_account_error(error, GraphErrorContext::graph(AccountOperation::Send));
    if Application::from_http_submission(&leaf, status) != Application::Uncertain {
        return leaf;
    }
    finish_partial(
        leaf,
        PartialCommitBuilder::new(PrimaryLeg::new(
            StepEffect::Created,
            targets,
            StepReplay::Blocking,
            Application::Uncertain,
        )),
    )
}

fn send_created_draft(
    created: &Value,
    detail: &'static str,
    targets: StepTargets,
) -> Result<DraftHandle, AccountError> {
    if let Some(id) = created_draft_id(created) {
        return Ok(DraftHandle(id.to_owned()));
    }
    let error = pim_protocol_error(AccountOperation::Send, None, acknowledged(), detail);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(targets.clone()));
    record.committed(StepEffect::Created, targets, StepReplay::Blocking);
    Err(finish_partial(error, record))
}
/// The partial-commit record of a send that failed after its draft existed.
///
/// `draft` is the retry handle: owner-qualified for a shared-mailbox draft,
/// so the subject target a consumer reads is exactly what it passes back to
/// `draft_send`. A retry of a failed send re-sends that draft instead of
/// calling `send_message` again, so failures leave one draft, not one per
/// attempt. How to resume follows the failed leg: after a failed `/send`
/// (primary `Submitted`) any requested stamp is already committed, so the
/// retry passes no new schedule and issues only `/send` - re-stamping would
/// be a reschedule of a submission that may have been queued; after a failed
/// stamp (primary `Updated`, `/send` never attempted) it passes the time
/// again. Either way the leaf recovery still decides whether to retry at all.
///
/// `created` marks the draft as created in this call (`send_message`);
/// `draft_send` created nothing, so a definite failure with nothing committed
/// in that call is the bare leaf - the draft is untouched.
pub(super) fn send_progress_error(
    error: AccountError,
    draft: &DraftHandle,
    created: bool,
    stamped: bool,
    submission: bool,
) -> AccountError {
    let application = Application::from_leaf(&error);
    progress_error(error, draft, created, stamped, submission, application)
}

pub(super) fn submission_progress_error(
    error: AccountError,
    draft: &DraftHandle,
    created: bool,
    stamped: bool,
    application: Application,
) -> AccountError {
    progress_error(error, draft, created, stamped, true, application)
}

fn progress_error(
    error: AccountError,
    draft: &DraftHandle,
    created: bool,
    stamped: bool,
    submission: bool,
    application: Application,
) -> AccountError {
    if !created && !stamped && application != Application::Uncertain {
        return error;
    }
    let targets = StepTargets::complete(vec![TargetRef::new(
        TargetRole::Subject,
        ErrorScope::Message {
            id: ObjectId(draft.0.clone()),
        },
    )]);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        if submission {
            StepEffect::Submitted
        } else {
            StepEffect::Updated
        },
        targets.clone(),
        if submission {
            StepReplay::Blocking
        } else {
            StepReplay::Repeatable
        },
        application,
    ));
    if created {
        record.committed(StepEffect::Created, targets.clone(), StepReplay::Repeatable);
    }
    if stamped {
        record.committed(StepEffect::Updated, targets, StepReplay::Repeatable);
    }
    finish_partial(error, record)
}

#[cfg(test)]
mod partial_commit_tests {
    use super::*;
    #[test]
    fn partial_commit_send_refusal_reports_the_orphan_draft() {
        let leaf =
            AccountError::unsupported(AccountOperation::Send, bifrost_types::Protocol::Graph);
        let error = send_progress_error(
            leaf.clone(),
            &DraftHandle("draft".into()),
            true,
            false,
            true,
        );
        assert_eq!(error.recovery(), leaf.recovery());
        assert_eq!(
            error.partial_commit().unwrap().steps()[0].effect(),
            Some(StepEffect::Created)
        );
    }
    #[test]
    fn partial_commit_send_drop_reconciles() {
        let leaf = into_account_error(
            crate::error::GraphError::Net(bifrost_net::Error::Network {
                message: "lost".into(),
                transmission_state: bifrost_types::TransmissionState::InFlight,
                source: None,
            }),
            GraphErrorContext::graph(AccountOperation::Send),
        );
        // Created in this call (`send_message`) or not (`draft_send`), an
        // uncertain `/send` is always recorded and gates replay on a look.
        for created in [true, false] {
            let error = send_progress_error(
                leaf.clone(),
                &DraftHandle("draft".into()),
                created,
                false,
                true,
            );
            assert_eq!(
                error.partial_commit().unwrap().plan().replay,
                bifrost_types::ReplaySafety::AfterObservation
            );
        }
        let error = send_progress_error(leaf, &DraftHandle("draft".into()), true, false, true);
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget,bifrost_types::ReconcileAction::DedupeByClientId])
        );
    }
    #[test]
    fn partial_commit_draft_create_without_id_in_send_names_the_orphan() {
        let error =
            send_created_draft(&json!({}), "missing id", StepTargets::unknown()).unwrap_err();
        assert_eq!(error.operation(), Some(AccountOperation::Send));
        let record = error.partial_commit().unwrap();
        assert!(!record.steps()[0].targets().complete);
        assert_eq!(record.primary().effect, None);
    }
}
