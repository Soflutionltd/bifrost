//! Draft lifecycle (create, update, discard, send) and the
//! `DraftPatch` / `SendRequest` to Graph message-body projections.

use crate::account::GraphAccount;
use crate::account::GraphClient;
use crate::account::graph_error::{
    GraphErrorContext, into_account_error, unsupported_account_error,
};
use crate::client::Resource;
use base64::Engine;
use bifrost_types::{
    AccountError, AccountOperation, Address, AttachmentInline, DraftHandle, DraftPatch,
};
use serde_json::{Map, Value, json};

pub(crate) async fn draft_create(
    account: GraphAccount,
    patch: DraftPatch,
) -> Result<bifrost_types::Created<DraftHandle>, AccountError> {
    if patch
        .attachments_uploaded
        .as_ref()
        .is_some_and(|attachments| !attachments.is_empty())
    {
        return Err(unsupported_account_error(AccountOperation::DraftCreate));
    }
    let message = message_from_draft_patch(&patch, true, AccountOperation::DraftCreate)?;
    create_draft_message(account.mailboxes.primary(), message).await
}

pub(crate) async fn draft_update(
    account: GraphAccount,
    draft: DraftHandle,
    patch: DraftPatch,
) -> Result<(), AccountError> {
    if patch.attachments_inline.is_some() || patch.attachments_uploaded.is_some() {
        return Err(unsupported_account_error(AccountOperation::DraftUpdate));
    }
    let operation = AccountOperation::DraftUpdate;
    let message = message_from_draft_patch(&patch, false, operation)?;
    let (owner, native) = split_draft_handle(&draft);
    let client = draft_client(&account, owner, operation)?;
    let path = format!(
        "{}/messages/{}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(&native.0)
    );
    // The PATCH always goes first, even with an empty body on a clear-only
    // update, so a vanished draft still answers 404 here rather than being
    // mistaken below for an already-absent property.
    client
        .patch(
            Resource::Outlook,
            &path,
            &message,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(|e| into_account_error(e, GraphErrorContext::graph(operation)))?;
    evict_draft_etag(&account, owner, &native).await;
    // The PATCH is committed leg one; each landed clear adds one.
    for (committed, property) in (1..).zip(cleared_threading_properties(&patch)) {
        let property_path = format!(
            "{path}/singleValueExtendedProperties/{}",
            bifrost_net::url::encode_path_component(property)
        );
        let deleted = client
            .delete(
                Resource::Outlook,
                &property_path,
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await;
        let failure = match deleted {
            Ok(()) => None,
            // A 404 is either a property never set (already clear) or a
            // draft that vanished since the PATCH; only a draft still there
            // makes it the former, so a gone draft is never a saved clear.
            Err(error) if error.response_status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                let probe = format!("{path}?$select=id");
                match client.get_json::<Value>(Resource::Outlook, &probe).await {
                    Ok(_) => None,
                    Err(_) => Some(error),
                }
            }
            Err(error) => Some(error),
        };
        if let Some(error) = failure {
            let leaf = into_account_error(error, GraphErrorContext::graph(operation));
            return Err(threading_clear_error(leaf, &draft, committed));
        }
        evict_draft_etag(&account, owner, &native).await;
    }
    Ok(())
}

/// A threading clear that failed after the update's PATCH (and any earlier
/// clear) committed. The draft already changed, so the record lists each
/// committed leg; every leg is repeatable, and retrying the same
/// `draft_update` converges.
fn threading_clear_error(
    leaf: AccountError,
    draft: &DraftHandle,
    committed: usize,
) -> AccountError {
    use bifrost_types::{
        Application, ErrorScope, ObjectId, PartialCommitBuilder, PrimaryLeg, StepEffect,
        StepReplay, StepTargets, TargetRef, TargetRole,
    };
    let targets = StepTargets::complete(vec![TargetRef::new(
        TargetRole::Subject,
        ErrorScope::Message {
            id: ObjectId(draft.0.clone()),
        },
    )]);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        targets.clone(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    for _ in 0..committed {
        record.committed(StepEffect::Updated, targets.clone(), StepReplay::Repeatable);
    }
    super::common::finish_partial(leaf, record)
}

pub(crate) async fn draft_discard(
    account: GraphAccount,
    draft: DraftHandle,
) -> Result<(), AccountError> {
    let (owner, native) = split_draft_handle(&draft);
    let client = draft_client(&account, owner, AccountOperation::DraftDiscard)?;
    let path = format!(
        "{}/messages/{}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(&native.0)
    );
    client
        .delete(Resource::Outlook, &path, bifrost_net::ReplayPolicy::Never)
        .await
        .map_err(|e| {
            into_account_error(e, GraphErrorContext::graph(AccountOperation::DraftDiscard))
        })?;
    evict_draft_etag(&account, owner, &native).await;
    Ok(())
}

/// Send an existing draft, optionally stamping a deferred-send time first.
///
/// This is also how a failed `send_message` is retried without piling up
/// drafts: its failure record names the draft it created by this handle
/// shape, and re-sending that draft here leaves exactly one draft however
/// many attempts fail - which is what an Outlook user retrying from the
/// Outbox sees. Failure records follow `send_message`'s, minus the create:
/// a definite failure with nothing committed in this call is the bare leaf
/// (the draft is untouched, the same call is the retry); a stamp committed
/// before a failed `/send` records that stamp; an uncertain leg records an
/// uncertain primary.
pub(crate) async fn draft_send(
    account: GraphAccount,
    draft: DraftHandle,
    scheduled: Option<std::time::SystemTime>,
) -> Result<bifrost_types::SubmissionRef, AccountError> {
    let operation = AccountOperation::DraftSend;
    if let Some(at) = scheduled {
        bifrost_types::validate_scheduled(at, None)?;
    }
    let deferred = scheduled
        .map(|at| super::send::deferred_send_time_body(at, operation))
        .transpose()?;
    let (owner, native) = split_draft_handle(&draft);
    let client = draft_client(&account, owner, operation)?;
    let native = super::send::resolve_send_draft(client, native).await?;
    let draft = DraftHandle(super::send::encode_scheduled_send_handle(owner, &native.0));
    if let Some(body) = &deferred {
        super::send::stamp_deferred_send_time(&account, owner, &native, body, operation)
            .await
            .map_err(|e| super::send::send_progress_error(e, &draft, false, false, false))?;
    }
    send_draft_message(client, &native, operation)
        .await
        .map_err(|(error, application)| {
            super::send::submission_progress_error(
                error,
                &draft,
                false,
                deferred.is_some(),
                application,
            )
        })?;
    evict_draft_etag(&account, owner, &native).await;
    if deferred.is_some() {
        return Ok(bifrost_types::SubmissionRef::Scheduled(
            bifrost_types::ScheduledSendHandle(draft.0),
        ));
    }
    Ok(super::send::sent_draft_correlation(&native))
}

/// Split a draft handle into its owning mailbox and native Graph id. A draft
/// created for a send-as lives in the shared mailbox, so the handle a send
/// failure names for it is owner-qualified (the same codec as a scheduled-send
/// handle); a bare id is a draft in the primary mailbox, which is every handle
/// `draft_create` returns.
pub(super) fn split_draft_handle(draft: &DraftHandle) -> (Option<&str>, DraftHandle) {
    let (owner, native) = super::send::decode_scheduled_send_handle(&draft.0);
    (owner, DraftHandle(native.to_owned()))
}

/// The client that owns a draft. An owner no longer configured on the
/// account (a share removed since the handle was minted) is refused before
/// any request, never routed to the primary mailbox.
pub(super) fn draft_client<'a>(
    account: &'a GraphAccount,
    owner: Option<&str>,
    operation: AccountOperation,
) -> Result<&'a GraphClient, AccountError> {
    account
        .mailboxes
        .client_for_owner(owner)
        .map_err(|e| into_account_error(e, GraphErrorContext::graph(operation)))
}

/// A confirmed draft write invalidates the observed message validator. The
/// wire uses a native draft id, while the cache uses its mailbox-qualified id.
pub(super) async fn evict_draft_etag(
    account: &GraphAccount,
    owner: Option<&str>,
    draft: &DraftHandle,
) {
    let id = crate::account::foreign::qualify_with_owner(owner, &draft.0);
    account.etag_index.lock().remove(&id);
}

pub(super) fn message_from_send_request(
    request: &bifrost_types::SendRequest,
) -> Result<Value, AccountError> {
    let mut patch = DraftPatch::default();
    patch.from = request.from.clone().map(Some);
    // Outlook users selecting a personal identity expect it to supply From.
    // A shared send takes its default author from the mailbox instead.
    if request.from.is_none() && request.send_as.is_none() {
        patch.identity = request.identity.clone();
    }
    patch.to = Some(request.to.clone());
    patch.cc = Some(request.cc.clone());
    patch.bcc = Some(request.bcc.clone());
    patch.reply_to = Some(request.reply_to.clone());
    patch.subject = Some(request.subject.clone());
    patch.body_text = Some(request.body_text.clone());
    patch.body_html = Some(request.body_html.clone());
    patch.attachments_inline = Some(request.attachments_inline.clone());
    patch.attachments_uploaded = Some(request.attachments_uploaded.clone());
    patch.in_reply_to = request.in_reply_to.clone().map(Some);
    patch.references = Some(request.references.clone());
    let mut message = message_from_draft_patch(&patch, true, AccountOperation::Send)?;
    // RFC 8098 read receipt: Graph models this as the message-level
    // `isReadReceiptRequested` bit rather than a MIME header. Set it only
    // when requested so existing sends are unaffected.
    if request.request_read_receipt
        && let Some(map) = message.as_object_mut()
    {
        map.insert("isReadReceiptRequested".to_string(), Value::Bool(true));
    }
    Ok(message)
}

pub(super) fn message_from_draft_patch(
    patch: &DraftPatch,
    include_empty: bool,
    operation: AccountOperation,
) -> Result<Value, AccountError> {
    if patch
        .attachments_uploaded
        .as_ref()
        .is_some_and(|attachments| !attachments.is_empty())
    {
        return Err(unsupported_account_error(AccountOperation::DraftCreate));
    }
    let mut message = Map::new();
    let threading = threading_properties(patch, operation)?;
    if !threading.is_empty() {
        message.insert(
            "singleValueExtendedProperties".to_string(),
            Value::Array(threading),
        );
    }
    if let Some(from) = &patch.from {
        insert_nullable_address(&mut message, "from", from);
    } else if let Some(identity) = &patch.identity {
        // Graph identity ids are addresses. Outlook users expect selecting
        // one to change the saved From while an explicit edit takes precedence.
        message.insert("from".into(), graph_recipient(&Address::bare(&identity.0)));
    }
    insert_recipient_list(
        &mut message,
        "toRecipients",
        patch.to.as_ref(),
        include_empty,
    );
    insert_recipient_list(
        &mut message,
        "ccRecipients",
        patch.cc.as_ref(),
        include_empty,
    );
    insert_recipient_list(
        &mut message,
        "bccRecipients",
        patch.bcc.as_ref(),
        include_empty,
    );
    insert_recipient_list(
        &mut message,
        "replyTo",
        patch.reply_to.as_ref(),
        include_empty,
    );
    if let Some(subject) = &patch.subject {
        message.insert(
            "subject".to_string(),
            Value::String(subject.clone().unwrap_or_default()),
        );
    } else if include_empty {
        message.insert("subject".to_string(), Value::String(String::new()));
    }
    insert_body(&mut message, patch, include_empty);
    if let Some(attachments) = &patch.attachments_inline {
        message.insert(
            "attachments".to_string(),
            Value::Array(
                attachments
                    .iter()
                    .map(graph_attachment_from_inline)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        );
    }
    Ok(Value::Object(message))
}

/// `PidTagInReplyToId`, the MAPI property Exchange renders as the outbound
/// `In-Reply-To` header (MS-OXCMAIL).
pub(super) const IN_REPLY_TO_PROPERTY_ID: &str = "String 0x1042";
/// `PidTagInternetReferences`, the MAPI property Exchange renders as the
/// outbound `References` header (MS-OXCMAIL).
pub(super) const REFERENCES_PROPERTY_ID: &str = "String 0x1039";

/// The reply-threading writes a patch asks for, as Graph extended properties.
///
/// Graph's JSON message refuses standard headers in `internetMessageHeaders`
/// (only `x-` names are accepted), and `createReply` needs the parent's Graph
/// id in this mailbox, which a request carrying only Message-IDs does not
/// have. The two MAPI properties Exchange itself maps to `In-Reply-To` and
/// `References` are writable on create and PATCH alike, so a reply threads
/// for its recipients on every structured door: an Outlook user answering a
/// message expects the answer to join that conversation, and silently
/// dropping the headers is the one wrong outcome.
///
/// Values go out verbatim (References joined by one space, order kept). A
/// blank In-Reply-To or one holding a control character (CR and LF included)
/// is refused before any write, since Exchange would render it raw. A
/// References entry is held to the rule every provider's References writer
/// shares (`bifrost_types::message_id`): no whitespace, no control character,
/// an id inside any brackets, since the joined value is split on whitespace
/// by every reader. No message-id grammar is imposed beyond that. A clear emits nothing here; `draft_update` deletes
/// the property after its PATCH, since an empty value would still be a value.
fn threading_properties(
    patch: &DraftPatch,
    operation: AccountOperation,
) -> Result<Vec<Value>, AccountError> {
    let mut properties = Vec::new();
    if let Some(Some(in_reply_to)) = &patch.in_reply_to {
        let value = threading_value(std::slice::from_ref(in_reply_to), "in_reply_to", operation)?;
        properties.push(json!({ "id": IN_REPLY_TO_PROPERTY_ID, "value": value }));
    }
    if let Some(references) = patch.references.as_ref().filter(|r| !r.is_empty()) {
        if let Some(fault) = references
            .iter()
            .find_map(|id| bifrost_types::message_id::reference_entry_fault(id))
        {
            return Err(crate::account::graph_error::invalid_argument_account_error(
                operation,
                "references",
                fault,
            ));
        }
        let value = references.join(" ");
        properties.push(json!({ "id": REFERENCES_PROPERTY_ID, "value": value }));
    }
    Ok(properties)
}

fn threading_value(
    ids: &[String],
    field: &'static str,
    operation: AccountOperation,
) -> Result<String, AccountError> {
    for id in ids {
        if id.trim().is_empty() || id.chars().any(char::is_control) {
            return Err(crate::account::graph_error::invalid_argument_account_error(
                operation,
                field,
                "message id is empty or contains a control character",
            ));
        }
    }
    Ok(ids.join(" "))
}

/// The threading properties a patch explicitly clears. A clear is a DELETE of
/// the property, not an empty value, which Exchange would render as an empty
/// header rather than none.
fn cleared_threading_properties(patch: &DraftPatch) -> Vec<&'static str> {
    let mut cleared = Vec::new();
    if matches!(patch.in_reply_to, Some(None)) {
        cleared.push(IN_REPLY_TO_PROPERTY_ID);
    }
    if patch.references.as_ref().is_some_and(Vec::is_empty) {
        cleared.push(REFERENCES_PROPERTY_ID);
    }
    cleared
}

pub(super) fn insert_nullable_address(
    map: &mut Map<String, Value>,
    key: &str,
    address: &Option<Address>,
) {
    let value = address.as_ref().map(graph_recipient).unwrap_or(Value::Null);
    map.insert(key.to_string(), value);
}

pub(super) fn insert_recipient_list(
    map: &mut Map<String, Value>,
    key: &str,
    addresses: Option<&Vec<Address>>,
    include_empty: bool,
) {
    if let Some(addresses) = addresses {
        map.insert(
            key.to_string(),
            Value::Array(addresses.iter().map(graph_recipient).collect()),
        );
    } else if include_empty {
        map.insert(key.to_string(), Value::Array(Vec::new()));
    }
}

pub(super) fn insert_body(map: &mut Map<String, Value>, patch: &DraftPatch, include_empty: bool) {
    let body = match (&patch.body_html, &patch.body_text) {
        (Some(Some(html)), _) => Some(("HTML", html.clone())),
        (Some(None), _) => Some(("HTML", String::new())),
        (_, Some(Some(text))) => Some(("Text", text.clone())),
        (_, Some(None)) => Some(("Text", String::new())),
        _ if include_empty => Some(("Text", String::new())),
        _ => None,
    };
    if let Some((content_type, content)) = body {
        map.insert(
            "body".to_string(),
            json!({ "contentType": content_type, "content": content }),
        );
    }
}

pub(super) fn graph_recipient(address: &Address) -> Value {
    let mut email = Map::new();
    email.insert(
        "address".to_string(),
        Value::String(address.address.clone()),
    );
    if let Some(name) = &address.name {
        email.insert("name".to_string(), Value::String(name.clone()));
    }
    json!({ "emailAddress": email })
}

pub(super) fn graph_attachment_from_inline(
    attachment: &AttachmentInline,
) -> Result<Value, AccountError> {
    let content_bytes = base64::engine::general_purpose::STANDARD.encode(&attachment.data);
    let mut obj = json!({
        "@odata.type": "#microsoft.graph.fileAttachment",
        "name": attachment.filename.clone(),
        "contentType": attachment.mime.clone(),
        "isInline": attachment.inline,
        "contentBytes": content_bytes
    });
    // Stamp the contentId so a `cid:` reference in the HTML body resolves
    // to this fileAttachment (Graph's inline-image linkage). Bare value,
    // angle brackets stripped, matching the structured-send contract.
    let content_id = attachment
        .content_id
        .as_deref()
        .map(|cid| {
            cid.trim()
                .trim_matches(|c| c == '<' || c == '>')
                .to_string()
        })
        .filter(|cid| !cid.is_empty());
    if let Some(content_id) = content_id
        && let Some(map) = obj.as_object_mut()
    {
        map.insert("contentId".to_string(), Value::String(content_id));
    }
    Ok(obj)
}

pub(super) async fn create_draft_message(
    client: &GraphClient,
    message: Value,
) -> Result<bifrost_types::Created<DraftHandle>, AccountError> {
    let created = post_draft_message(client, &message).await.map_err(|e| {
        into_account_error(e, GraphErrorContext::graph(AccountOperation::DraftCreate))
    })?;
    // Only an absent, null or empty id in an object answer is an
    // unidentified success. A non-object answer, or an id of the wrong JSON
    // type, is a success this client cannot read, so it stays an error with
    // unreadable-success evidence, as a create answer that fails to decode
    // does on every other create door (`account::created::CreateAnswer`).
    let unreadable = |detail| {
        crate::account::graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::ParseFailed,
            AccountOperation::DraftCreate,
            None,
            bifrost_types::AttemptCause::unreadable_success(),
            detail,
        )
    };
    let Some(answer) = created.as_object() else {
        return Err(unreadable(
            "Graph draft create returned a non-object answer",
        ));
    };
    let id = match answer.get("id") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) => Some(id.clone()),
        Some(_) => return Err(unreadable("Graph draft create returned a non-string id")),
    };
    Ok(crate::account::created::created_or_unidentified(
        id,
        AccountOperation::DraftCreate,
        "Graph draft create did not return a usable id",
    )
    .map(DraftHandle))
}

/// POST a new draft and retain native error evidence for the calling leg.
pub(super) async fn post_draft_message(
    client: &GraphClient,
    message: &Value,
) -> Result<Value, crate::error::GraphError> {
    let path = format!("{}/messages", client.api_path_prefix());
    client
        .post(
            Resource::Outlook,
            &path,
            message,
            bifrost_net::ReplayPolicy::Never,
        )
        .await
}

pub(super) async fn send_draft_message(
    client: &GraphClient,
    draft: &DraftHandle,
    operation: AccountOperation,
) -> Result<(), (AccountError, bifrost_types::Application)> {
    let path = format!(
        "{}/messages/{}/send",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(&draft.0)
    );
    client
        .post_empty(Resource::Outlook, &path, bifrost_net::ReplayPolicy::Never)
        .await
        .map_err(|error| {
            let status = submission_status(&error);
            let leaf = into_account_error(error, GraphErrorContext::graph(operation));
            let application = bifrost_types::Application::from_http_submission(&leaf, status);
            (leaf, application)
        })
}

pub(super) fn submission_status(error: &crate::error::GraphError) -> Option<u16> {
    use crate::error::GraphError;
    match error {
        GraphError::Response(response) => Some(response.status.as_u16()),
        GraphError::MailboxContext { source, .. } => submission_status(source),
        GraphError::Net(error) => match error.terminal() {
            bifrost_net::Error::Status { code, .. } => Some(code.as_u16()),
            bifrost_net::Error::RetryBudgetExhausted { final_response, .. } => final_response
                .as_ref()
                .map(|response| response.status.as_u16()),
            _ => None,
        },
        _ => None,
    }
}
