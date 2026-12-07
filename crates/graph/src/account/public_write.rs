//! Single-item public-folder EWS writes and correlated operation verdicts.
use super::mutate::FlagPatch;
use bifrost_types::{
    AccountError, AccountOperation, AttemptCause, BatchFailure, BatchSuccess, Cause,
    DiagnosticText, ErrorScope, FolderId, ItemOutcome, MutationSuccess, ObjectId, Protocol,
    ProtocolErrorKind,
};
use quick_xml::{NsReader, events::Event, name::ResolveResult};

use crate::ews::{EwsError, SoapFaultCode, extract_attribute, try_push_general_ref, xml_escape};

use super::GraphAccount;
use super::graph_error::{GraphErrorContext, ews_error_to_account_error, protocol_violation_on};
use super::translate::{IdVerdict, id_verdict, usable_ews_id};

pub(super) enum Write {
    // This is the shared bulk flag projection, before either wire encoding.
    Flags(FlagPatch),
    Categories {
        values: Vec<String>,
        change_key: String,
    },
    Destroy,
    /// `to` is the EWS id of the destination folder, `landing` names the
    /// namespace a returned replacement id belongs to.
    Move {
        to: String,
        landing: Landing,
    },
}

/// Where a moved item lands, which decides both its replacement-id spelling
/// and, for a mailbox source, the EWS route of the move.
pub(super) enum Landing {
    /// A discovered public mail folder (native EWS id). Its content route
    /// also carries a move whose source is a Graph mailbox message.
    Public(FolderId),
    /// A Graph mailbox folder of the primary (`None`) or a shared mailbox.
    /// A returned EWS id is translated back to a REST id in that mailbox.
    Mailbox(Option<String>),
}

impl Write {
    fn response(&self) -> (&'static str, &'static str) {
        match self {
            Self::Flags(_) | Self::Categories { .. } => {
                ("UpdateItemResponse", "UpdateItemResponseMessage")
            }
            Self::Destroy => ("DeleteItemResponse", "DeleteItemResponseMessage"),
            Self::Move { .. } => ("MoveItemResponse", "MoveItemResponseMessage"),
        }
    }

    pub(super) fn public_landing(&self) -> Option<&FolderId> {
        match self {
            Self::Move {
                landing: Landing::Public(folder),
                ..
            } => Some(folder),
            _ => None,
        }
    }

    fn body(&self, native: &str) -> String {
        let id = xml_escape(native);
        match self {
            Self::Flags(_) | Self::Categories { .. } => {
                let (read, flagged, categories, conflict, validator) = match self {
                    Self::Flags(flags) => (
                        flags.read,
                        flags.flagged,
                        flags.categories.as_deref(),
                        "AlwaysOverwrite",
                        String::new(),
                    ),
                    Self::Categories { values, change_key } => (
                        None,
                        None,
                        Some(values.as_slice()),
                        "NeverOverwrite",
                        format!(r#" ChangeKey="{}""#, xml_escape(change_key)),
                    ),
                    _ => unreachable!("only field writes enter UpdateItem"),
                };
                let mut updates = String::new();
                if let Some(read) = read {
                    set_field(
                        &mut updates,
                        "message:IsRead",
                        "Message",
                        &format!("<t:IsRead>{read}</t:IsRead>"),
                    );
                }
                if let Some(status) = flagged {
                    let status = if status { "Flagged" } else { "NotFlagged" };
                    set_field(
                        &mut updates,
                        "item:Flag",
                        "Item",
                        &format!("<t:Flag><t:FlagStatus>{status}</t:FlagStatus></t:Flag>"),
                    );
                }
                if let Some(categories) = categories {
                    if categories.is_empty() {
                        updates.push_str(r#"<t:DeleteItemField><t:FieldURI FieldURI="item:Categories"/></t:DeleteItemField>"#);
                    } else {
                        let values = categories
                            .iter()
                            .map(|name| format!("<t:String>{}</t:String>", xml_escape(name)))
                            .collect::<String>();
                        set_field(
                            &mut updates,
                            "item:Categories",
                            "Item",
                            &format!("<t:Categories>{values}</t:Categories>"),
                        );
                    }
                }
                format!(
                    r#"<m:UpdateItem MessageDisposition="SaveOnly" ConflictResolution="{conflict}" SuppressReadReceipts="true"><m:ItemChanges><t:ItemChange><t:ItemId Id="{id}"{validator}/><t:Updates>{updates}</t:Updates></t:ItemChange></m:ItemChanges></m:UpdateItem>"#
                )
            }
            Self::Move { to, .. } => {
                let destination = xml_escape(to);
                format!(
                    r#"<m:MoveItem><m:ToFolderId><t:FolderId Id="{destination}"/></m:ToFolderId><m:ItemIds><t:ItemId Id="{id}"/></m:ItemIds><m:ReturnNewItemIds>true</m:ReturnNewItemIds></m:MoveItem>"#
                )
            }
            Self::Destroy => format!(
                r#"<m:DeleteItem DeleteType="HardDelete" SuppressReadReceipts="true"><m:ItemIds><t:ItemId Id="{id}"/></m:ItemIds></m:DeleteItem>"#
            ),
        }
    }
}

fn set_field(updates: &mut String, path: &str, item_type: &str, property: &str) {
    use std::fmt::Write;
    write!(updates, r#"<t:SetItemField><t:FieldURI FieldURI="{path}"/><t:{item_type}>{property}</t:{item_type}></t:SetItemField>"#)
        .expect("writing to String cannot fail");
}

pub(super) async fn admit_move(
    account: &GraphAccount,
    destination: &FolderId,
    operation: AccountOperation,
) -> Result<Write, AccountError> {
    let scope = ErrorScope::Mailbox {
        id: destination.0.clone().into(),
    };
    let identity = GraphErrorContext::ews(operation).identity();
    let error = |error: AccountError| {
        error
            .into_builder()
            .context(identity)
            .try_build()
            .expect("valid EWS move destination refusal")
    };
    let Some(native) = super::foreign::valid_public_folder_native(&destination.0) else {
        return Err(error(super::graph_error::invalid_item_error(
            operation,
            scope,
            "invalid public folder id",
        )));
    };
    let native = FolderId(native.into());
    let discovery = account.public_folders.snapshot().await;
    if !discovery.routing.contains_key(&native) {
        // Discovery cannot prove absence. Outlook users expect a move to
        // report the unavailable destination while leaving the source alone.
        return Err(error(super::graph_error::stale_local_state_error(
            operation,
            scope,
            "public move destination has no EWS routing entry",
        )));
    }
    if !discovery
        .metadata
        .get(&native)
        .and_then(|meta| meta.folder_class.as_deref())
        .is_some_and(|class| {
            crate::ews::EwsItemKind::from_folder_class(class) == crate::ews::EwsItemKind::Mail
        })
    {
        return Err(error(super::graph_error::unsupported_item_error(
            operation, scope,
        )));
    }
    Ok(Write::Move {
        to: native.0.clone(),
        landing: Landing::Public(native),
    })
}

/// Admit a Graph mailbox folder, already proved over REST and spelled by its
/// concrete id, as the destination of a public-source move. EWS cannot read a
/// REST folder id, so it is translated in its own mailbox. A failure leaves
/// every public source of the chunk unsent, destination-scoped.
pub(super) async fn admit_mailbox_landing(
    account: &GraphAccount,
    concrete: &FolderId,
    operation: AccountOperation,
) -> Result<Write, AccountError> {
    let parsed = super::foreign::parse_folder(concrete);
    let owner = parsed.foreign().map(|foreign| foreign.mailbox.clone());
    let native = parsed.native_id().to_owned();
    let mut answers = translate_ids(
        account,
        owner.as_deref(),
        vec![native.clone()],
        "restId",
        "ewsId",
        operation,
        |_| ErrorScope::Mailbox {
            id: concrete.0.clone().into(),
        },
    )
    .await;
    let to = answers
        .remove(&native)
        .expect("translate_ids answers every input")?;
    Ok(Write::Move {
        to,
        landing: Landing::Mailbox(owner),
    })
}

/// Translate Graph mailbox message ids to EWS ids for a move into a public
/// folder, grouped by owning mailbox. Each id gets its own verdict: a refused
/// or unanswered id fails alone, unsent, and its siblings proceed.
pub(super) async fn translate_sources(
    account: &GraphAccount,
    ids: &[ObjectId],
    operation: AccountOperation,
) -> std::collections::HashMap<ObjectId, Result<String, AccountError>> {
    use futures::StreamExt;
    let groups = translate_source_groups(account, ids, operation, None);
    futures::pin_mut!(groups);
    let mut out = std::collections::HashMap::new();
    while let Some((_, answers)) = groups.next().await {
        out.extend(answers.expect("unfenced translations always answer"));
    }
    out
}

type SourceAnswers = std::collections::HashMap<ObjectId, Result<String, AccountError>>;

/// A bulk chunk fits in one translateExchangeIds request per owner. Release
/// the failed targets of each group before requesting another owner's ids.
pub(super) fn translate_source_groups<'a>(
    account: &'a GraphAccount,
    ids: &'a [ObjectId],
    operation: AccountOperation,
    fence: Option<&'a super::bulk_fence::BulkFence<'a>>,
) -> impl futures::Stream<Item = (Vec<ObjectId>, Option<SourceAnswers>)> + Send + 'a {
    async_stream::stream! {
    let mut owners: Vec<(Option<String>, Vec<ObjectId>)> = Vec::new();
    for id in ids {
        let owner = super::foreign::parse_message_id(id)
            .owner()
            .map(str::to_owned);
        match owners
            .iter_mut()
            .find(|(known, _)| super::foreign::same_owner(known.as_deref(), owner.as_deref()))
        {
            Some((_, group)) => group.push(id.clone()),
            None => owners.push((owner, vec![id.clone()])),
        }
    }
    for (owner, group) in owners {
        let natives: Vec<String> = group
            .iter()
            .map(|id| super::foreign::parse_message_id(id).native_id().to_owned())
            .collect();
        let by_native: std::collections::HashMap<&str, &ObjectId> = natives
            .iter()
            .map(String::as_str)
            .zip(group.iter())
            .collect();
        let translate = translate_ids(
            account,
            owner.as_deref(),
            natives.clone(),
            "restId",
            "ewsId",
            operation,
            |native| ErrorScope::Message {
                id: by_native
                    .get(native)
                    .map_or_else(|| ObjectId(native.to_owned()), |id| (*id).clone()),
            },
        );
        let answers = match fence {
            Some(fence) => fence.preflight(translate).await,
            None => Some(translate.await),
        };
        let Some(answers) = answers else {
            yield (group, None);
            continue;
        };
        let mut out = std::collections::HashMap::new();
        for (native, id) in natives.iter().zip(group.iter()) {
            // Two ids of one mailbox can share a native spelling only when
            // the caller repeated a target; both get the one verdict.
            let answer = answers
                .get(native)
                .cloned()
                .expect("translate_ids answers every input");
            out.insert(id.clone(), answer);
        }
        yield (group, Some(out));
    }
    }
}

pub(super) async fn submit_move(
    account: &GraphAccount,
    id: &ObjectId,
    write: &Write,
    translated_sources: &std::collections::HashMap<ObjectId, Result<String, AccountError>>,
    operation: AccountOperation,
) -> ItemOutcome<MutationSuccess> {
    let parsed = super::foreign::parse_message_id(id);
    if let Some(folder) = parsed.public_folder() {
        return submit(account, id, folder, parsed.native_id(), write, operation).await;
    }
    let destination = write
        .public_landing()
        .expect("mailbox source needs a public landing");
    let outcome = match translated_sources
        .get(id)
        .expect("every mailbox source was translated")
    {
        Ok(native) => submit(account, id, &destination.0, native, write, operation).await,
        Err(error) => ItemOutcome::Failed(BatchFailure::new(id.clone(), error.clone())),
    };
    if matches!(outcome, ItemOutcome::Succeeded(_)) {
        // The REST validator named the item in its old folder.
        account.etag_index.lock().remove(&id.0);
    }
    outcome
}

/// One owner-scoped `translateExchangeIds` pass with a verdict per input.
/// Every failure here precedes the move, so none of them says anything about
/// the source or the destination beyond "not converted".
async fn translate_ids(
    account: &GraphAccount,
    owner: Option<&str>,
    inputs: Vec<String>,
    source_type: &'static str,
    target_type: &'static str,
    operation: AccountOperation,
    scope: impl Fn(&str) -> ErrorScope,
) -> std::collections::HashMap<String, Result<String, AccountError>> {
    use super::graph_error::{id_translation_refused, into_account_error, protocol_violation};
    let context = |input: &str| {
        GraphErrorContext::graph(operation)
            .with_scope(scope(input))
            .idempotent()
    };
    let rescope = |error: &AccountError, input: &str| {
        error
            .clone()
            .into_builder()
            .scope(scope(input))
            .try_build()
            .unwrap_or_else(|_| error.clone())
    };
    let mut out = std::collections::HashMap::new();
    let client = match account.mailboxes.client_for_owner(owner) {
        Ok(client) => client,
        Err(error) => {
            let error =
                into_account_error(error, context(inputs.first().map_or("", String::as_str)));
            for input in inputs {
                out.insert(input.clone(), Err(rescope(&error, &input)));
            }
            return out;
        }
    };
    // A repeated target is converted once and its verdict reused.
    let mut seen = std::collections::HashSet::new();
    let inputs: Vec<String> = inputs
        .into_iter()
        .filter(|input| seen.insert(input.clone()))
        .collect();
    for chunk in inputs.chunks(super::translate::TRANSLATE_EXCHANGE_IDS_MAX_INPUTS) {
        let received =
            match super::translate::translate(client, chunk.to_vec(), source_type, target_type)
                .await
            {
                Ok(response) => response.value,
                Err(error) => {
                    let error = into_account_error(error, context(&chunk[0]));
                    for input in chunk {
                        out.insert(input.clone(), Err(rescope(&error, input)));
                    }
                    continue;
                }
            };
        let mut answers: std::collections::HashMap<String, Vec<_>> =
            std::collections::HashMap::new();
        for answer in received {
            answers
                .entry(answer.source_id.clone())
                .or_default()
                .push(answer);
        }
        for input in chunk {
            let violation = |detail: &'static str| {
                protocol_violation(
                    ProtocolErrorKind::ContractViolation,
                    operation,
                    Some(scope(input)),
                    AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    detail,
                )
            };
            // Exactly one answer, and it either converts or refuses: an id
            // that is moved or a folder that is targeted must be unambiguous.
            let verdict = match answers.get(input).map(Vec::as_slice) {
                None | Some([]) => Err(violation("translateExchangeIds omitted a moved id")),
                Some([answer]) => match id_verdict(answer) {
                    IdVerdict::Converted(target) => Ok(target),
                    IdVerdict::Refused { code, .. } => Err(id_translation_refused(
                        operation,
                        scope(input),
                        code.as_deref(),
                        bifrost_types::TransmissionState::Unsent,
                    )),
                    IdVerdict::Malformed => Err(violation(
                        "translateExchangeIds answered without one usable target id or error",
                    )),
                },
                Some(_) => Err(violation("translateExchangeIds answered a moved id twice")),
            };
            out.insert(input.clone(), verdict);
        }
    }
    out
}

/// The owner-qualified REST id of an item a move landed in a Graph mailbox,
/// converted locally from the EWS id Exchange returned. Anything that is not
/// strict standard base64 leaves the acknowledged move without a replacement.
///
/// The conversion is Microsoft's own client-side one (Office.js
/// `convertToRestId`): an EWS item id and its Graph `restId` are the same
/// bytes in two alphabets, `/` becoming `-` and `+` becoming `_`, with case,
/// length and `=` padding kept. Graph documents `restId` as its default
/// Outlook id format and Microsoft documents feeding `convertToRestId` output
/// straight into Graph message URLs. It is done locally rather than through
/// `translateExchangeIds` because the move is already acknowledged: a network
/// await between the acknowledgment and the outcome's release would let a
/// dropped bulk stream lose a confirmed move, and an Outlook user expects a
/// confirmed move reported as moved. The id's provenance is the acknowledged
/// MoveItem response into this mailbox, which is what a server-side
/// translation would otherwise have vouched for.
fn mailbox_replacement(owner: Option<&str>, ews: &str) -> Option<ObjectId> {
    use base64::Engine as _;
    // STANDARD requires canonical padding and zero unused trailing bits.
    base64::engine::general_purpose::STANDARD
        .decode(ews)
        .ok()
        .filter(|bytes| !bytes.is_empty())?;
    let rest = ews.replace('/', "-").replace('+', "_");
    Some(ObjectId(super::foreign::qualify_with_owner(owner, &rest)))
}

/// Refuses a move touching a public folder that carries a caller version:
/// EWS MoveItem has no equivalent of the REST `If-Match` precondition, so
/// proceeding would silently drop the caller's guard.
pub(super) fn versioned_public_move_refusal(scope: ErrorScope) -> AccountError {
    AccountError::unsupported(AccountOperation::BulkMove, Protocol::Ews)
        .into_builder()
        .context(GraphErrorContext::ews(AccountOperation::BulkMove).identity())
        .scope(scope)
        .try_build()
        .expect("valid EWS mixed move refusal")
}

pub(super) async fn submit(
    account: &GraphAccount,
    id: &ObjectId,
    folder: &str,
    native: &str,
    write: &Write,
    operation: AccountOperation,
) -> ItemOutcome<MutationSuccess> {
    let scope = ErrorScope::Message { id: id.clone() };
    let mut context = GraphErrorContext::ews(operation).with_scope(scope.clone());
    context.idempotency_override = Some(false);
    if let Some(error) = invalid_ews_target(folder, native, &context, &scope) {
        return ItemOutcome::Failed(BatchFailure::new(id.clone(), error));
    }
    let folder = FolderId(folder.to_owned());
    let Some(route) = account.public_folders.public_folder_routing(&folder).await else {
        if super::foreign::parse_message_id(id).public_folder() != Some(folder.0.as_str()) {
            // The route was the destination's (a mailbox source) and was
            // lost after admission: report the destination, never the
            // source, which still exists in its mailbox.
            return ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                super::graph_error::stale_local_state_error(
                    operation,
                    ErrorScope::Mailbox {
                        id: super::foreign::public_folder_id(&folder.0).0.into(),
                    },
                    "public move destination has no EWS routing entry",
                )
                .into_builder()
                .context(context.identity())
                .try_build()
                .expect("valid EWS destination-route refusal"),
            ));
        }
        return ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            account
                .public_folders
                .missing_public_route_error(operation, id, &folder)
                .into_builder()
                .context(context.identity())
                .try_build()
                .expect("valid EWS missing-route refusal"),
        ));
    };
    let ews = match super::public_folder::ews_client(account) {
        Ok(ews) => ews,
        Err(error) => {
            return ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                ews_error_to_account_error(error, context),
            ));
        }
    };
    // `folder` is the public side whose content route carries the request:
    // the source for a public source, the destination for a mailbox source.
    // Microsoft lists MoveItem among public content operations that need
    // both headers; Exchange decides whether it reaches the other side.
    let answer = ews
        .execute_correlated(
            &write.body(native),
            &route.headers(),
            bifrost_net::ReplayPolicy::Never,
        )
        .await;
    let verdict = match answer {
        Ok(xml) => parse_verdict(&xml, write, native),
        Err(EwsError::MalformedXml(_)) => None,
        Err(EwsError::Transport(error))
            if matches!(
                error.terminal(),
                bifrost_net::Error::ResponseTooLarge { .. }
            ) =>
        {
            None
        }
        Err(error) => {
            return ItemOutcome::from_submission_error(
                id.clone(),
                ews_error_to_account_error(error, context),
            );
        }
    };
    match verdict {
        Some(Verdict::Applied) => {
            ItemOutcome::Succeeded(BatchSuccess::new(id.clone(), MutationSuccess::Applied))
        }
        Some(Verdict::Moved(replacement)) => {
            let Write::Move { landing, .. } = write else {
                unreachable!("only a move can return a replacement");
            };
            // Every replacement is derived without a network await, so the
            // acknowledged verdict is decided the moment the response is read
            // and an unusable id costs only the correlation, never the move.
            let replacement = match (landing, replacement) {
                (_, None) => None,
                (Landing::Public(destination), Some(native)) => {
                    Some(super::foreign::encode_public_item_id(destination, &native))
                }
                (Landing::Mailbox(owner), Some(native)) => {
                    mailbox_replacement(owner.as_deref(), &native)
                }
            };
            ItemOutcome::Succeeded(BatchSuccess::new(
                id.clone(),
                MutationSuccess::Moved { replacement },
            ))
        }
        Some(Verdict::Refused(code))
            if code == "ErrorItemNotFound" && !matches!(write, Write::Move { .. }) =>
        {
            // Exchange also returns this code for denied access. Outlook
            // users expect readable mail to stay visible after a denied write.
            ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                protocol_violation_on(
                    context,
                    ProtocolErrorKind::Unknown,
                    Some(scope),
                    AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
                    "EWS write refused with ErrorItemNotFound (missing item or denied access)",
                ),
            ))
        }
        Some(Verdict::Refused(code)) => {
            // A missing write grant says nothing about the user's read grant.
            // An explicit key requirement cannot be met by blindly replaying.
            let error = if matches!(
                code.as_str(),
                "ErrorChangeKeyRequiredForWriteOperations" | "ErrorChangeKeyRequired"
            ) {
                AccountError::unsupported(operation, Protocol::Ews)
                    .into_builder()
                    .context(context.identity())
                    .scope(scope)
                    .text(DiagnosticText::support_only(
                        "EWS requires a ChangeKey for this write",
                    ))
                    .push_cause(Cause::Attempt(AttemptCause::new(
                        bifrost_types::TransmissionState::Acknowledged,
                    )))
                    .try_build()
                    .expect("valid EWS ChangeKey refusal")
            } else if matches!(write, Write::Categories { .. })
                && matches!(
                    code.as_str(),
                    "ErrorIrresolvableConflict" | "ErrorStaleObject" | "ErrorInvalidChangeKey"
                )
            {
                bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
                    bifrost_types::StateCause::ConcurrencyConflict,
                ))
                .operation(operation)
                .context(context.identity())
                .scope(scope)
                .push_cause(Cause::Attempt(AttemptCause::new(
                    bifrost_types::TransmissionState::Acknowledged,
                )))
                .try_build()
                .expect("valid EWS category conflict")
            } else {
                ews_error_to_account_error(
                    EwsError::SoapFault {
                        code: SoapFaultCode::parse(&code),
                        detail: DiagnosticText::support_only("EWS write refused"),
                    },
                    context,
                )
            };
            ItemOutcome::Failed(BatchFailure::new(id.clone(), error))
        }
        Some(Verdict::SoapRefused(code)) => ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            ews_error_to_account_error(
                EwsError::SoapFault {
                    code,
                    detail: DiagnosticText::support_only("EWS SOAP write refusal"),
                },
                context,
            ),
        )),
        None => {
            let error = protocol_violation_on(
                context,
                ProtocolErrorKind::PartialResponse,
                Some(scope),
                AttemptCause::unreadable_success(),
                "missing or unreadable EWS write verdict",
            )
            .into_builder()
            .idempotency_override(false)
            .try_build()
            .expect("valid EWS write reconciliation error");
            ItemOutcome::from_submission_error(id.clone(), error)
        }
    }
}

fn invalid_ews_target(
    folder: &str,
    native: &str,
    context: &GraphErrorContext,
    scope: &ErrorScope,
) -> Option<AccountError> {
    if folder.is_empty() || native.is_empty() {
        return Some(
            super::graph_error::invalid_item_error(
                context.operation,
                scope.clone(),
                "empty EWS folder or item id",
            )
            .into_builder()
            .context(context.identity())
            .try_build()
            .expect("valid EWS target refusal"),
        );
    }
    None
}

/// Observe only the field a category edit will replace, plus its validator.
pub(super) async fn category_observation(
    account: &GraphAccount,
    id: &ObjectId,
    folder: &str,
    native: &str,
) -> Result<(Vec<String>, String), AccountError> {
    let operation = AccountOperation::SetCategory;
    let scope = ErrorScope::Message { id: id.clone() };
    let context = GraphErrorContext::ews(operation)
        .with_scope(scope.clone())
        .idempotent();
    if let Some(error) = invalid_ews_target(folder, native, &context, &scope) {
        return Err(error);
    }
    let folder = FolderId(folder.to_owned());
    let Some(route) = account.public_folders.public_folder_routing(&folder).await else {
        return Err(account
            .public_folders
            .missing_public_route_error(operation, id, &folder)
            .into_builder()
            .context(context.identity())
            .try_build()
            .expect("valid route refusal"));
    };
    let protocol_error = |kind, detail| {
        protocol_violation_on(
            context.clone(),
            kind,
            Some(scope.clone()),
            AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
            detail,
        )
    };
    let ews = super::public_folder::ews_client(account)
        .map_err(|error| ews_error_to_account_error(error, context.clone()))?;
    let native_xml = xml_escape(native);
    let body = format!(
        r#"<m:GetItem><m:ItemShape><t:BaseShape>IdOnly</t:BaseShape><t:AdditionalProperties><t:FieldURI FieldURI="item:Categories"/></t:AdditionalProperties></m:ItemShape><m:ItemIds><t:ItemId Id="{native_xml}"/></m:ItemIds></m:GetItem>"#
    );
    let xml = ews
        .execute_correlated(
            &body,
            &route.headers(),
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(|error| ews_error_to_account_error(error, context.clone()))?;
    match parse_reply(&xml, None, native) {
        Some(Verdict::Applied) => {}
        Some(Verdict::Refused(code)) if code == "ErrorItemNotFound" => {
            // Exchange can mask denied reads with this code. Outlook users
            // need to see that the category edit could not be made.
            return Err(protocol_error(
                ProtocolErrorKind::Unknown,
                "EWS category observation refused with ErrorItemNotFound (missing item or denied access)",
            ));
        }
        Some(Verdict::Refused(code)) => {
            return Err(ews_error_to_account_error(
                EwsError::SoapFault {
                    code: SoapFaultCode::parse(&code),
                    detail: DiagnosticText::support_only("EWS category observation refused"),
                },
                context,
            ));
        }
        Some(Verdict::SoapRefused(code)) => {
            return Err(ews_error_to_account_error(
                EwsError::SoapFault {
                    code,
                    detail: DiagnosticText::support_only("EWS category observation refused"),
                },
                context,
            ));
        }
        _ => {
            return Err(protocol_error(
                ProtocolErrorKind::ParseFailed,
                "unusable EWS category observation",
            ));
        }
    }
    let item = crate::ews::parse_get_item_response(&xml)
        .map_err(|error| ews_error_to_account_error(error, context.clone()))?;
    if item.item_id != native {
        return Err(protocol_error(
            ProtocolErrorKind::ParseFailed,
            "EWS category observation answered a different item",
        ));
    }
    let categories = match item.categories {
        crate::ews::Observed::Value(categories) => categories,
        crate::ews::Observed::Absent => Vec::new(),
        crate::ews::Observed::Malformed => {
            return Err(protocol_error(
                ProtocolErrorKind::ParseFailed,
                "malformed EWS categories",
            ));
        }
    };
    let key = item
        .change_key
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| {
            protocol_error(
                ProtocolErrorKind::MissingField,
                "EWS category observation missing ChangeKey",
            )
        })?;
    Ok((categories, key))
}

const SOAP: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const MESSAGES: &str = "http://schemas.microsoft.com/exchange/services/2006/messages";
const TYPES: &str = "http://schemas.microsoft.com/exchange/services/2006/types";

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Applied,
    Moved(Option<String>),
    Refused(String),
    SoapRefused(SoapFaultCode),
}

/// Read through EOF before publishing a verdict. A response code in an
/// unrelated operation, result, namespace or SOAP header proves nothing.
fn parse_verdict(xml: &str, write: &Write, native: &str) -> Option<Verdict> {
    parse_reply(xml, Some(write), native)
}

pub(crate) fn get_item_reply_correlates_not_found(xml: &str, native: &str) -> bool {
    matches!(parse_reply(xml, None, native), Some(Verdict::Refused(code)) if code == "ErrorItemNotFound")
}

fn parse_reply(xml: &str, write: Option<&Write>, native: &str) -> Option<Verdict> {
    let (response, message) = write.map_or(
        ("GetItemResponse", "GetItemResponseMessage"),
        Write::response,
    );
    let mut reader = NsReader::from_str(xml);
    let mut path = Vec::new();
    let mut class = None;
    let mut code = None;
    let mut envelope = false;
    let mut body = false;
    let mut header = false;
    let mut fault = false;
    let mut fault_code = None;
    let mut operation = false;
    let mut results = false;
    let mut items = false;
    let mut item = false;
    let mut identity = None;
    loop {
        let (namespace, event) = reader.read_resolved_event().ok()?;
        match &event {
            Event::Start(element) | Event::Empty(element) => {
                // Validate every attribute, including duplicates after the
                // fields used for correlation.
                for attribute in element.attributes() {
                    quick_xml::escape::unescape(attribute.ok()?.value.as_ref()).ok()?;
                }
                let local = element.local_name();
                let name = local.as_ref();
                let namespace = match namespace {
                    ResolveResult::Bound(ns) => ns.into_inner(),
                    ResolveResult::Unbound => "",
                    ResolveResult::Unknown(_) => return None,
                };
                let names: Vec<&str> = path.iter().map(String::as_str).collect();
                match names.as_slice() {
                    [] if !envelope && namespace == SOAP && name == "Envelope" => envelope = true,
                    [] => return None,
                    ["Envelope"] if !body && !header && namespace == SOAP && name == "Header" => {
                        header = true;
                    }
                    ["Envelope"] if !body && namespace == SOAP && name == "Body" => body = true,
                    ["Envelope"] => return None,
                    ["Envelope", "Body"]
                        if !operation && !fault && namespace == MESSAGES && name == response =>
                    {
                        operation = true;
                    }
                    ["Envelope", "Body"]
                        if !operation && !fault && namespace == SOAP && name == "Fault" =>
                    {
                        fault = true;
                    }
                    ["Envelope", "Body"] => return None,
                    ["Envelope", "Body", "Fault"]
                        if name == "faultcode" && namespace.is_empty() && fault_code.is_none() =>
                    {
                        fault_code = Some(String::new());
                    }
                    ["Envelope", "Body", "Fault"]
                        if matches!(name, "faultstring" | "faultactor" | "detail")
                            && namespace.is_empty() => {}
                    ["Envelope", "Body", "Fault"] | ["Envelope", "Body", "Fault", "faultcode"] => {
                        return None;
                    }
                    ["Envelope", "Body", "Fault", ..] => {}
                    ["Envelope", "Body", _]
                        if !results && namespace == MESSAGES && name == "ResponseMessages" =>
                    {
                        results = true;
                    }
                    ["Envelope", "Body", _] => return None,
                    ["Envelope", "Body", _, "ResponseMessages"]
                        if class.is_none() && namespace == MESSAGES && name == message =>
                    {
                        class = Some(extract_attribute(element, "ResponseClass").ok()?);
                    }
                    ["Envelope", "Body", _, "ResponseMessages"] => return None,
                    ["Envelope", "Body", _, "ResponseMessages", _] if name == "ResponseCode" => {
                        if namespace != MESSAGES || code.is_some() {
                            return None;
                        }
                        code = Some(String::new());
                    }
                    ["Envelope", "Body", _, "ResponseMessages", _] if name == "Items" => {
                        if namespace != MESSAGES || items {
                            return None;
                        }
                        items = true;
                    }
                    ["Envelope", "Body", _, "ResponseMessages", _, "Items"] => {
                        if namespace != TYPES
                            || item
                            || matches!(write, Some(Write::Destroy))
                            || !matches!(
                                name,
                                "Message"
                                    | "PostItem"
                                    | "Item"
                                    | "MeetingMessage"
                                    | "MeetingRequest"
                                    | "MeetingResponse"
                                    | "MeetingCancellation"
                            )
                        {
                            return None;
                        }
                        item = true;
                    }
                    ["Envelope", "Body", _, "ResponseMessages", _, "Items", _]
                        if name == "ItemId" =>
                    {
                        // A move's missing Id reads as an unusable one; the
                        // element still counts, so a second one is refused.
                        let returned = match extract_attribute(element, "Id") {
                            Ok(returned) => returned,
                            Err(_) if matches!(write, Some(Write::Move { .. })) => String::new(),
                            Err(_) => return None,
                        };
                        // A move's id is a new identity, not a correlation:
                        // an unusable one costs only the replacement.
                        let valid = matches!(write, Some(Write::Move { .. }))
                            || (!native.is_empty() && returned == native);
                        if namespace != TYPES || identity.is_some() || !valid {
                            return None;
                        }
                        identity = Some(returned);
                    }
                    ["Envelope", "Body", _, "ResponseMessages", _, "Items", _]
                        if write.is_none() && name == "Categories" && namespace != TYPES =>
                    {
                        return None;
                    }
                    [
                        "Envelope",
                        "Body",
                        _,
                        "ResponseMessages",
                        _,
                        "Items",
                        _,
                        "Categories",
                    ] if write.is_none() && namespace != TYPES => {
                        return None;
                    }
                    ["Envelope", "Body", _, "ResponseMessages", _, "ResponseCode"]
                    | [
                        "Envelope",
                        "Body",
                        _,
                        "ResponseMessages",
                        _,
                        "Items",
                        _,
                        "ItemId",
                    ] => return None,
                    _ if (matches!(
                        name,
                        "ItemId" | "Items" | "ResponseCode" | "ResponseMessages"
                    ) || name.ends_with("ResponseMessage"))
                        && names.starts_with(&["Envelope", "Body"]) =>
                    {
                        return None;
                    }
                    _ => {}
                }
                if matches!(event, Event::Start(_)) {
                    path.push(name.to_owned());
                }
            }
            Event::End(_) => {
                path.pop()?;
            }
            Event::Text(text) => {
                let value = text.xml10_content();
                if path.last().is_some_and(|name| name == "ResponseCode") && path.len() == 6 {
                    code.as_mut()?.push_str(&value);
                } else if path.len() == 4 && path.last().is_some_and(|name| name == "faultcode") {
                    fault_code.as_mut()?.push_str(&value);
                } else if ((path.len() <= 3 || path.len() == 4 && !fault)
                    || path.last().is_some_and(|name| name == "ItemId"))
                    && !value.trim().is_empty()
                {
                    return None;
                }
            }
            Event::GeneralRef(reference) => {
                let mut value = String::new();
                try_push_general_ref(reference, &mut value).ok()?;
                if path.last().is_some_and(|name| name == "ResponseCode") && path.len() == 6 {
                    code.as_mut()?.push_str(&value);
                } else if path.len() == 4 && path.last().is_some_and(|name| name == "faultcode") {
                    fault_code.as_mut()?.push_str(&value);
                } else if (path.len() <= 3 || path.len() == 4 && !fault)
                    || path.last().is_some_and(|name| name == "ItemId")
                {
                    return None;
                }
            }
            Event::CData(_) | Event::DocType(_) => return None,
            Event::Eof => break,
            _ => {}
        }
    }
    if !path.is_empty() || item != identity.is_some() {
        return None;
    }
    if fault {
        // An envelope-level fault cannot establish subject absence. Admit
        // clear refusals and leave server/unknown faults to reconciliation.
        let fault = SoapFaultCode::parse(fault_code?.trim());
        return matches!(
            fault,
            SoapFaultCode::Client
                | SoapFaultCode::MustUnderstand
                | SoapFaultCode::VersionMismatch
                | SoapFaultCode::ErrorAccessDenied
                | SoapFaultCode::ErrorImpersonateUserDenied
        )
        .then_some(Verdict::SoapRefused(fault));
    }
    let code = code?;
    match (class.as_deref()?, code.trim()) {
        ("Success", "NoError") if matches!(write, Some(Write::Move { .. })) => {
            Some(Verdict::Moved(identity.filter(|id| usable_ews_id(id))))
        }
        ("Success", "NoError") if write.is_some() || identity.is_some() => Some(Verdict::Applied),
        ("Error", _)
            if (write.is_none() || matches!(write, Some(Write::Move { .. })))
                && identity.is_some() =>
        {
            None
        }
        ("Error", code)
            if code.starts_with("Error")
                && code.len() > "Error".len()
                && code.bytes().all(|b| b.is_ascii_alphanumeric()) =>
        {
            Some(Verdict::Refused(code.to_owned()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_net};
    use bifrost_net::{AccountId, AccountSpec, NetConfig, StaticTokenSource, TokenSource};
    use bifrost_types::{
        AccountErrorKind, FlagOp, FlagSet, ReconcileAction, RecoveryClass, SyncEvent,
    };
    use futures::StreamExt;
    use std::sync::Arc;

    fn envelope(body: &str) -> String {
        format!(
            r#"<s:Envelope xmlns:s="{SOAP}" xmlns:m="{MESSAGES}" xmlns:t="{TYPES}"><s:Body>{body}</s:Body></s:Envelope>"#
        )
    }

    fn answer(op: &str, class: &str, code: &str, extra: &str) -> String {
        envelope(&format!(
            r#"<m:{op}Response><m:ResponseMessages><m:{op}ResponseMessage ResponseClass="{class}"><m:ResponseCode>{code}</m:ResponseCode>{extra}</m:{op}ResponseMessage></m:ResponseMessages></m:{op}Response>"#
        ))
    }

    async fn typed_write_account(script: &Arc<ScriptedDispatch>) -> GraphAccount {
        use crate::account::public_folder::PublicFolderMeta;
        use crate::account::{GraphClient, PushMode, cursor::PublicFolderRouting};

        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_net(script, NetConfig::default()).attach_account(
            AccountId("typed-public-write".into()),
            AccountSpec::new(Some(Arc::clone(&token))),
        );
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests_with_shared(
            client,
            PushMode::EwsStreaming,
            &["shared@contoso.com".into()],
        );
        account
            .seed_public_folder_meta_for_tests(
                FolderId("public".into()),
                PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".into(),
                    public_folder_mailbox: Some("pf@contoso.com".into()),
                },
                PublicFolderMeta {
                    display_name: "Public".into(),
                    folder_class: Some("IPF.Note".into()),
                    parent: None,
                    effective_rights: crate::ews::EwsEffectiveRights::default(),
                },
            )
            .await;
        account
    }

    fn typed_write_reply(body: String) -> Canned {
        Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: body.into(),
        }
    }

    #[tokio::test]
    async fn typed_public_flags_and_categories_use_distinct_guards() {
        use crate::account::foreign::encode_public_item_id;
        use bifrost_types::{Account, AccountConveniences, MutationTarget};

        let observation = |identity: &str, categories: &str| {
            answer(
                "GetItem",
                "Success",
                "NoError",
                &format!("<m:Items><t:PostItem>{identity}{categories}</t:PostItem></m:Items>"),
            )
        };
        let id_and_key = r#"<t:ItemId Id="item" ChangeKey="now&amp;fresh"/>"#;
        let script = ScriptedDispatch::new(
            [
                answer("UpdateItem", "Success", "NoError", ""),
                answer("UpdateItem", "Success", "NoError", ""),
                observation(
                    id_and_key,
                    "<t:Categories><t:String>Blue &amp; Green</t:String></t:Categories>",
                ),
                answer("UpdateItem", "Error", "ErrorIrresolvableConflict", ""),
                observation(
                    id_and_key,
                    "<t:Categories><t:String>Blue</t:String></t:Categories>",
                ),
                answer("UpdateItem", "Success", "NoError", ""),
                observation(r#"<t:ItemId Id="item"/>"#, ""),
                observation(id_and_key, "<t:Categories/><t:Categories/>"),
                answer("FindItem", "Error", "ErrorItemNotFound", ""),
            ]
            .map(typed_write_reply),
        );
        let account = typed_write_account(&script).await;
        let target =
            MutationTarget::Message(encode_public_item_id(&FolderId("public".into()), "item"));

        account
            .set_is_read(target.clone(), true)
            .await
            .expect("read");
        account
            .set_starred(target.clone(), true)
            .await
            .expect("star");
        let conflict = account
            .set_category(target.clone(), "Red".into(), true)
            .await
            .expect_err("stale guard");
        assert_eq!(conflict.kind(), &AccountErrorKind::ConcurrencyConflict);
        account
            .set_category(target.clone(), "Blue".into(), false)
            .await
            .expect("remove last");
        for expected in [
            ProtocolErrorKind::MissingField,
            ProtocolErrorKind::ParseFailed,
            ProtocolErrorKind::ParseFailed,
        ] {
            let error = account
                .set_category(target.clone(), "Red".into(), true)
                .await
                .expect_err("invalid observation");
            assert_eq!(error.kind(), &AccountErrorKind::Protocol(expected));
        }
        let requests = script.requests();
        assert_eq!(requests.len(), 9);
        let body = |index: usize| {
            std::str::from_utf8(requests[index].body.as_deref().expect("SOAP")).expect("UTF-8")
        };
        for index in [0, 1] {
            let xml = body(index);
            assert!(xml.contains(r#"ConflictResolution="AlwaysOverwrite""#));
            assert!(xml.contains(r#"SuppressReadReceipts="true""#));
            assert!(!xml.contains("ChangeKey="));
        }
        assert!(body(0).contains("<t:IsRead>true</t:IsRead>"));
        assert!(body(1).contains("<t:FlagStatus>Flagged</t:FlagStatus>"));
        assert!(body(2).contains(r#"FieldURI="item:Categories""#));
        assert!(body(3).contains(r#"ConflictResolution="NeverOverwrite""#));
        assert!(body(3).contains(r#"Id="item" ChangeKey="now&amp;fresh""#));
        assert!(body(3).contains("<t:String>Blue &amp; Green</t:String><t:String>Red</t:String>"));
        assert!(body(5).contains(r#"<t:DeleteItemField><t:FieldURI FieldURI="item:Categories"/>"#));
        assert!(
            requests
                .iter()
                .all(|request| request.headers["X-AnchorMailbox"] == "content@contoso.com")
        );
    }

    #[tokio::test]
    async fn typed_public_category_rejects_permission_masked_get_item() {
        use crate::account::foreign::encode_public_item_id;
        use bifrost_types::{Account, MutationTarget};

        let script = ScriptedDispatch::new([typed_write_reply(answer(
            "GetItem",
            "Error",
            "ErrorItemNotFound",
            "",
        ))]);
        let account = typed_write_account(&script).await;
        let id = encode_public_item_id(&FolderId("public".into()), "item");
        let error = account
            .set_category(MutationTarget::Message(id.clone()), "Red".into(), true)
            .await
            .expect_err("GetItem may have masked a denied read");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
        );
        assert_eq!(error.scope(), Some(&ErrorScope::Message { id }));
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test]
    async fn typed_public_moves_account_for_each_thread_member() {
        use crate::account::foreign::{encode_foreign, encode_public_item_id, public_folder_id};
        use bifrost_types::{
            Account, AccountConveniences, Application, ContainerId, MutationTarget, ThreadId,
        };

        let script = ScriptedDispatch::new([
            r#"{"value":[{"id":"m1"},{"id":"m2"},{"id":"m3"}]}"#.to_owned(),
            r#"{"value":[{"sourceId":"m1","targetId":"ews1"},{"sourceId":"m2","targetId":"ews2"},{"sourceId":"m3","targetId":"ews3"}]}"#.to_owned(),
            answer("MoveItem", "Success", "NoError", r#"<m:Items><t:Message><t:ItemId Id="new1"/></t:Message></m:Items>"#),
            answer("MoveItem", "Error", "ErrorAccessDenied", ""),
            answer("MoveItem", "Success", "NoError", "").replace("</s:Envelope>", ""),
            r#"{"id":"inbox-concrete"}"#.to_owned(),
            r#"{"value":[{"sourceId":"inbox-concrete","targetId":"ews-inbox"}]}"#.to_owned(),
            answer("MoveItem", "Success", "NoError", r#"<m:Items><t:Message><t:ItemId Id="new2"/></t:Message></m:Items>"#),
        ].map(typed_write_reply));
        let account = typed_write_account(&script).await;
        let thread = ThreadId(encode_foreign("shared@contoso.com", "conversation").0);
        let error = account
            .move_thread(thread, ContainerId(public_folder_id("public").0), None)
            .await
            .expect_err("partial move");
        let record = error.partial_commit().expect("member evidence");
        assert_eq!(error.operation(), Some(AccountOperation::MoveThread));
        assert_eq!(record.primary().application, Application::NotApplied);
        assert_eq!(record.steps().len(), 2);
        assert_eq!(
            record.steps()[0].targets().refs[1].scope,
            ErrorScope::Message {
                id: encode_public_item_id(&FolderId("public".into()), "new1"),
            }
        );
        let public = encode_public_item_id(&FolderId("public".into()), "item");
        account
            .add_to_container(MutationTarget::Message(public), ContainerId("Inbox".into()))
            .await
            .expect("public to primary");

        let requests = script.requests();
        // The landed item's REST id is converted locally: no request
        // follows the acknowledged move.
        assert_eq!(requests.len(), 8);
        assert!(
            requests[0]
                .url
                .path()
                .contains("/users/shared%40contoso.com/messages")
        );
        assert!(
            requests[1]
                .url
                .path()
                .contains("/users/shared%40contoso.com/translateExchangeIds")
        );
        assert!(requests[5].url.path().contains("/me/mailFolders/Inbox"));
        assert!(requests[6].url.path().contains("/me/translateExchangeIds"));
        for index in [2, 3, 4, 7] {
            assert_eq!(
                requests[index].headers["X-PublicFolderMailbox"],
                "pf@contoso.com"
            );
        }
        let xml = std::str::from_utf8(requests[7].body.as_deref().expect("SOAP")).expect("UTF-8");
        assert!(xml.contains(r#"<t:FolderId Id="ews-inbox"/>"#));
        assert!(xml.contains(r#"<t:ItemId Id="item"/>"#));
    }

    /// Each EWS write's verdict is released before the next write starts, so
    /// a close after the first acknowledgment keeps it and stops the sibling.
    #[tokio::test]
    async fn bulk_close_preserves_the_first_ews_verdict_and_stops_the_next_item() {
        use crate::account::{GraphClient, PushMode};
        use crate::account::{cursor::PublicFolderRouting, foreign::encode_public_item_id, mutate};
        use bifrost_types::{Account, BulkMutationOutcome, BulkStop};
        use reqwest::{StatusCode, header::HeaderMap};

        let script = ScriptedDispatch::new(
            [
                answer("DeleteItem", "Success", "NoError", ""),
                answer("DeleteItem", "Success", "NoError", ""),
            ]
            .map(|xml| Canned::Response {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: xml.into(),
            }),
        );
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_net(&script, NetConfig::default()).attach_account(
            AccountId("public-drop".into()),
            AccountSpec::new(Some(Arc::clone(&token))),
        );
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let folder = FolderId("folder".into());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".into(),
                    public_folder_mailbox: Some("pf@contoso.com".into()),
                },
            )
            .await;
        let first = encode_public_item_id(&folder, "one");
        let second = encode_public_item_id(&folder, "two");
        let mut stream = mutate::bulk_destroy_stoppable(
            account.clone(),
            Box::pin(futures::stream::iter([first.clone(), second.clone()])),
            BulkStop::default(),
        );
        let Some(SyncEvent::Batch(batch)) = stream.next().await else {
            panic!("the first event is the first write's verdict");
        };
        let close = account.close();
        let [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))] =
            batch.items.as_slice()
        else {
            panic!("{:?}", batch.items);
        };
        assert_eq!(success.item, first);
        assert_eq!(success.output, MutationSuccess::Applied);
        assert!(
            batch.bytes_in > 0,
            "the write's bytes travel with its verdict"
        );
        let Some(SyncEvent::Batch(stopped)) = stream.next().await else {
            panic!("expected the stopped sibling");
        };
        assert!(matches!(stopped.items.as_slice(),
            [BulkMutationOutcome::StoppedBeforeDispatch(id)] if id == &second));
        assert!(matches!(stream.next().await, Some(SyncEvent::Done(None))));
        drop(close);
        assert_eq!(
            script.requests().len(),
            1,
            "the verdict was released before the second write started"
        );
    }

    #[tokio::test]
    async fn public_bulk_write_uses_single_ews_verdicts_and_never_replays() {
        use crate::account::{GraphClient, PushMode};
        use crate::account::{cursor::PublicFolderRouting, foreign::encode_public_item_id, mutate};
        use reqwest::{StatusCode, header::HeaderMap};

        let script = ScriptedDispatch::new(
            [
                (
                    StatusCode::OK,
                    answer(
                        "UpdateItem",
                        "Success",
                        "NoError",
                        r#"<m:Items><t:PostItem><t:ItemId Id="a&amp;b"/></t:PostItem></m:Items>"#,
                    ),
                ),
                (
                    StatusCode::OK,
                    answer(
                        "UpdateItem",
                        "Error",
                        "ErrorChangeKeyRequiredForWriteOperations",
                        "",
                    ),
                ),
                (
                    StatusCode::OK,
                    answer("UpdateItem", "Error", "ErrorItemNotFound", ""),
                ),
                (
                    StatusCode::OK,
                    answer("DeleteItem", "Error", "ErrorAccessDenied", ""),
                ),
                (
                    StatusCode::OK,
                    answer("DeleteItem", "Error", "ErrorItemNotFound", ""),
                ),
                (
                    StatusCode::OK,
                    answer("UpdateItem", "Error", "ErrorItemNotFound", ""),
                ),
                (
                    StatusCode::OK,
                    answer("DeleteItem", "Success", "NoError", ""),
                ),
                (StatusCode::SERVICE_UNAVAILABLE, String::new()),
                (StatusCode::OK, "x".repeat(1025)),
            ]
            .map(|(status, xml)| Canned::Response {
                status,
                headers: HeaderMap::new(),
                body: xml.into(),
            }),
        );
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let mut spec = AccountSpec::new(Some(Arc::clone(&token)));
        spec.max_buffered_response = Some(1024);
        let net = scripted_net(&script, NetConfig::default())
            .attach_account(AccountId("public-writes".into()), spec);
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let folder = FolderId("folder".into());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".into(),
                    public_folder_mailbox: Some("pf@contoso.com".into()),
                },
            )
            .await;
        let ids = || {
            Box::pin(futures::stream::iter(
                ["a&b", "key", "flag-refusal"].map(|native| encode_public_item_id(&folder, native)),
            ))
        };
        let events = mutate::bulk_set_flags_stream(
            account.clone(),
            ids(),
            FlagOp::Set(FlagSet::from([
                "read".into(),
                "starred".into(),
                "category:R&D".into(),
                "\\answered".into(),
            ])),
        )
        .collect::<Vec<_>>()
        .await;
        let events = mutate::merged_batches(events);
        let [
            SyncEvent::Warning(_),
            SyncEvent::Batch(batch),
            SyncEvent::Done(None),
        ] = events.as_slice()
        else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Succeeded(partial),
            ItemOutcome::Failed(key),
            ItemOutcome::Failed(flag_refusal),
        ] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        assert_eq!(
            partial.output,
            MutationSuccess::Downgraded {
                actual: bifrost_types::MutationEffect::FlagsPartiallyApplied {
                    unsupported: vec!["\\answered".into()]
                },
            }
        );
        assert_eq!(
            key.error.kind(),
            &AccountErrorKind::Unsupported(AccountOperation::UpdateFlags)
        );
        assert_eq!(key.error.protocol(), Some(Protocol::Ews));
        assert_eq!(
            flag_refusal.error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
        );
        assert!(batch.bytes_in > 0);

        let events = mutate::bulk_destroy_stream(
            account.clone(),
            Box::pin(futures::stream::iter(
                [
                    "denied",
                    "absent",
                    "wrong-operation",
                    "deleted",
                    "lost",
                    "large",
                ]
                .map(|native| encode_public_item_id(&folder, native)),
            )),
        )
        .collect::<Vec<_>>()
        .await;
        let events = mutate::merged_batches(events);
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Failed(denial),
            ItemOutcome::Failed(refusal),
            ItemOutcome::Uncertain(wrong),
            ItemOutcome::Succeeded(deleted),
            ItemOutcome::Uncertain(_),
            ItemOutcome::Uncertain(large),
        ] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        assert!(matches!(
            denial.error.kind(),
            AccountErrorKind::Authorization(bifrost_types::AccessErrorKind::PermissionDenied)
        ));
        assert_eq!(
            refusal.error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::Unknown)
        );
        assert_eq!(deleted.output, MutationSuccess::Applied);
        assert_eq!(
            large.error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
        );
        let RecoveryClass::Reconcile(advice) = wrong.error.recovery() else {
            panic!("{wrong:?}")
        };
        assert_eq!(advice.guidance.actions, [ReconcileAction::CheckTarget]);
        assert!(
            account
                .public_folders
                .public_folder_routing(&folder)
                .await
                .is_some()
        );

        let requests = script.requests();
        assert_eq!(requests.len(), 9);
        let request = &requests[0];
        assert_eq!(request.headers["X-AnchorMailbox"], "content@contoso.com");
        assert_eq!(request.headers["X-PublicFolderMailbox"], "pf@contoso.com");
        let xml = std::str::from_utf8(request.body.as_deref().expect("SOAP body")).expect("UTF-8");
        for field in [
            r#"MessageDisposition="SaveOnly""#,
            r#"ConflictResolution="AlwaysOverwrite""#,
            r#"SuppressReadReceipts="true""#,
            r#"<t:ItemId Id="a&amp;b"/>"#,
            "<t:IsRead>true</t:IsRead>",
            "<t:FlagStatus>Flagged</t:FlagStatus>",
            "<t:String>R&amp;D</t:String>",
        ] {
            assert!(xml.contains(field), "{xml}");
        }
        for request in &requests[3..] {
            let body =
                std::str::from_utf8(request.body.as_deref().expect("SOAP body")).expect("UTF-8");
            assert!(body.contains(r#"DeleteType="HardDelete""#), "{body}");
            assert_eq!(body.matches("<t:ItemId ").count(), 1);
            assert!(!body.contains("ChangeKey"));
        }
    }

    #[tokio::test]
    async fn public_bulk_move_correlates_only_acknowledged_replacements() {
        use crate::account::{
            GraphClient, PushMode,
            cursor::PublicFolderRouting,
            foreign::{encode_public_item_id, public_folder_id},
            mutate,
            public_folder::PublicFolderMeta,
        };
        use bifrost_types::MembershipScope;
        use reqwest::{StatusCode, header::HeaderMap};

        let script = ScriptedDispatch::new([
            answer("MoveItem", "Success", "NoError",
                r#"<m:Items><t:PostItem><t:ItemId Id="replacement&amp;1"/></t:PostItem></m:Items>"#),
            answer("MoveItem", "Success", "NoError", "<m:Items/>"),
            answer("MoveItem", "Success", "NoError",
                r#"<m:Items><t:PostItem><t:ItemId Id=""/></t:PostItem></m:Items>"#),
            answer("MoveItem", "Success", "NoError", "<m:Items/>").replace("</s:Envelope>", ""),
            answer("MoveItem", "Error", "ErrorItemNotFound", ""),
        ].map(|xml| Canned::Response {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: xml.into(),
        }));
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_net(&script, NetConfig::default()).attach_account(
            AccountId("public-move".into()),
            AccountSpec::new(Some(Arc::clone(&token))),
        );
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let source = FolderId("source".into());
        let destination = FolderId("dest&1".into());
        for (folder, anchor, class) in [
            (&source, "source@contoso.com", "IPF.Note"),
            (&destination, "destination@contoso.com", "IPF.Note"),
            (
                &FolderId("contacts".into()),
                "contacts@contoso.com",
                "IPF.Contact",
            ),
        ] {
            account
                .seed_public_folder_meta_for_tests(
                    folder.clone(),
                    PublicFolderRouting {
                        anchor_mailbox: anchor.into(),
                        public_folder_mailbox: Some(anchor.into()),
                    },
                    PublicFolderMeta {
                        display_name: folder.0.clone(),
                        folder_class: Some(class.into()),
                        parent: None,
                        effective_rights: crate::ews::EwsEffectiveRights::default(),
                    },
                )
                .await;
        }
        let collect = |target: FolderId, ids| {
            mutate::bulk_move_stream(
                account.clone(),
                Box::pin(futures::stream::iter(ids)),
                MembershipScope::Folder(target),
            )
            .collect::<Vec<_>>()
        };
        let first = encode_public_item_id(&source, "item&1");
        let events = collect(
            public_folder_id(&destination.0),
            vec![
                first.clone(),
                encode_public_item_id(&source, "item2"),
                encode_public_item_id(&source, "item3"),
                encode_public_item_id(&source, "item4"),
                encode_public_item_id(&source, "item5"),
            ],
        )
        .await;
        let events = mutate::merged_batches(events);
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Succeeded(with_id),
            ItemOutcome::Succeeded(without_id),
            ItemOutcome::Succeeded(unusable_id),
            ItemOutcome::Uncertain(unreadable),
            ItemOutcome::Failed(ambiguous_absence),
        ] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        // An unusable returned id costs only the replacement.
        assert_eq!(
            unusable_id.output,
            MutationSuccess::Moved { replacement: None }
        );
        assert_eq!(with_id.item, first);
        assert_eq!(
            with_id.output,
            MutationSuccess::Moved {
                replacement: Some(encode_public_item_id(&destination, "replacement&1")),
            }
        );
        assert_eq!(
            without_id.output,
            MutationSuccess::Moved { replacement: None }
        );
        assert_eq!(unreadable.error.protocol(), Some(Protocol::Ews));
        assert_eq!(
            unreadable.error.operation(),
            Some(AccountOperation::BulkMove)
        );
        assert_eq!(ambiguous_absence.error.protocol(), Some(Protocol::Ews));
        for (target, id) in [
            (public_folder_id("missing"), first.clone()),
            (public_folder_id("contacts"), first.clone()),
            (
                public_folder_id(&destination.0),
                encode_public_item_id(&FolderId("missing".into()), "m"),
            ),
        ] {
            let events = collect(target, vec![id]).await;
            let events = mutate::merged_batches(events);
            let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                panic!("{events:?}");
            };
            assert!(
                matches!(batch.items.as_slice(), [ItemOutcome::Failed(_)]),
                "{batch:?}"
            );
        }

        let requests = script.requests();
        assert_eq!(requests.len(), 5);
        for request in &requests {
            assert_eq!(request.headers["X-AnchorMailbox"], "source@contoso.com");
            assert_eq!(
                request.headers["X-PublicFolderMailbox"],
                "source@contoso.com"
            );
            let xml =
                std::str::from_utf8(request.body.as_deref().expect("SOAP body")).expect("UTF-8");
            assert!(xml.contains(r#"<m:ToFolderId><t:FolderId Id="dest&amp;1"/></m:ToFolderId>"#));
            assert!(xml.contains("<m:ReturnNewItemIds>true</m:ReturnNewItemIds>"));
            assert_eq!(xml.matches("<t:ItemId ").count(), 1);
        }
    }

    /// Mixed Graph mailbox and public-folder moves: ids are translated in
    /// their own mailbox, every MoveItem rides the public side's route, and
    /// a replacement in a mailbox is converted locally or dropped, never the
    /// acknowledgment.
    #[tokio::test]
    async fn mixed_moves_translate_per_mailbox_and_route_through_the_public_side() {
        use crate::account::{
            GraphClient, PushMode,
            cursor::PublicFolderRouting,
            foreign::{encode_foreign, encode_public_item_id, public_folder_id},
            mutate,
            public_folder::PublicFolderMeta,
        };
        use bifrost_types::MembershipScope;
        use reqwest::{StatusCode, header::HeaderMap};

        let json = |body: &str| (body.to_owned(), true);
        let soap = |body: String| (body, false);
        let ok_move = |id: &str| {
            answer(
                "MoveItem",
                "Success",
                "NoError",
                &format!(r#"<m:Items><t:Message><t:ItemId Id="{id}"/></t:Message></m:Items>"#),
            )
        };
        let script = ScriptedDispatch::new(
            [
                // Mailbox sources into a public folder, primary then shared.
                json(
                    r#"{"value":[{"sourceId":"m1","targetId":"ews1"},{"sourceId":"m3","targetId":"  ","errorDetails":{"code":"ErrorInvalidIdMalformed","message":"bad"}}]}"#,
                ),
                json(r#"{"value":[{"sourceId":"m2","targetId":"ews2"}]}"#),
                soap(ok_move("new1")),
                soap(answer("MoveItem", "Success", "NoError", "<m:Items/>")),
                // A public source into the primary Inbox.
                json(r#"{"id":"inbox-concrete"}"#),
                json(r#"{"value":[{"sourceId":"inbox-concrete","targetId":"ews-inbox"}]}"#),
                // The returned EWS id converts locally, so no request
                // follows the acknowledgment.
                soap(ok_move("AA+/AA==")),
                // A public source into a shared folder, converted for the
                // shared owner.
                json(r#"{"id":"box"}"#),
                json(r#"{"value":[{"sourceId":"box","targetId":"ews-box"}]}"#),
                soap(ok_move("AQ+/")),
                // A returned id that is not strict base64 costs only the
                // replacement.
                json(r#"{"id":"inbox-concrete"}"#),
                json(r#"{"value":[{"sourceId":"inbox-concrete","targetId":"ews-inbox"}]}"#),
                soap(ok_move("ews-new")),
                // The destination cannot be translated: nothing is moved.
                json(r#"{"id":"inbox-concrete"}"#),
                json(
                    r#"{"value":[{"sourceId":"inbox-concrete","errorDetails":{"code":"ErrorInvalidIdMalformed"}}]}"#,
                ),
                // A repeated source converts once; ambiguous answers refuse.
                json(
                    r#"{"value":[{"sourceId":"m4","targetId":"ews4"},{"sourceId":"m5","targetId":"ews5a"},{"sourceId":"m5","targetId":"ews5b"},{"sourceId":"m6","targetId":"ews6","errorDetails":{"code":"ErrorInvalidIdMalformed"}}]}"#,
                ),
                soap(answer("MoveItem", "Success", "NoError", "<m:Items/>")),
                soap(answer(
                    "MoveItem",
                    "Success",
                    "NoError",
                    "<m:Items><t:Message><t:ItemId/></t:Message></m:Items>",
                )),
            ]
            .map(|(body, json)| {
                let mut headers = HeaderMap::new();
                if json {
                    headers.insert(
                        reqwest::header::CONTENT_TYPE,
                        "application/json".parse().expect("header"),
                    );
                }
                Canned::Response {
                    status: StatusCode::OK,
                    headers,
                    body: body.into(),
                }
            }),
        );
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_net(&script, NetConfig::default()).attach_account(
            AccountId("mixed-move".into()),
            AccountSpec::new(Some(Arc::clone(&token))),
        );
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests_with_shared(
            client,
            PushMode::EwsStreaming,
            &["shared@contoso.com".into()],
        );
        let source = FolderId("source".into());
        let destination = FolderId("dest".into());
        for (folder, anchor) in [
            (&source, "source@contoso.com"),
            (&destination, "destination@contoso.com"),
        ] {
            account
                .seed_public_folder_meta_for_tests(
                    folder.clone(),
                    PublicFolderRouting {
                        anchor_mailbox: anchor.into(),
                        public_folder_mailbox: Some(anchor.into()),
                    },
                    PublicFolderMeta {
                        display_name: folder.0.clone(),
                        folder_class: Some("IPF.Note".into()),
                        parent: None,
                        effective_rights: crate::ews::EwsEffectiveRights::default(),
                    },
                )
                .await;
        }
        let collect = |target: FolderId, ids: Vec<ObjectId>| {
            mutate::bulk_move_stream(
                account.clone(),
                Box::pin(futures::stream::iter(ids)),
                MembershipScope::Folder(target),
            )
            .collect::<Vec<_>>()
        };
        let items = |events: Vec<SyncEvent<ItemOutcome<MutationSuccess>>>| {
            let events = mutate::merged_batches(events);
            let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                panic!("{events:?}");
            };
            batch.items.clone()
        };
        let moved = |outcome: &ItemOutcome<MutationSuccess>| match outcome {
            ItemOutcome::Succeeded(success) => match &success.output {
                MutationSuccess::Moved { replacement } => replacement.clone(),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        };

        let shared = ObjectId(encode_foreign("shared@contoso.com", "m2").0);
        let outcomes = items(
            collect(
                public_folder_id(&destination.0),
                vec![ObjectId("m1".into()), shared.clone(), ObjectId("m3".into())],
            )
            .await,
        );
        let [refused, first, second] = outcomes.as_slice() else {
            panic!("{outcomes:?}");
        };
        assert_eq!(
            moved(first),
            Some(encode_public_item_id(&destination, "new1"))
        );
        assert_eq!(moved(second), None);
        let ItemOutcome::Failed(refused) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(refused.item, ObjectId("m3".into()));
        assert_eq!(
            refused.error.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );

        let public = |native: &str| encode_public_item_id(&source, native);
        let outcomes = items(collect(FolderId("inbox".into()), vec![public("p1")]).await);
        let qualify =
            |owner, native| ObjectId(crate::account::foreign::qualify_with_owner(owner, native));
        assert_eq!(moved(&outcomes[0]), Some(qualify(None, "AA_-AA==")));
        assert_eq!(script.requests().len(), 7);
        let outcomes = items(
            collect(
                encode_foreign("shared@contoso.com", "box"),
                vec![public("p2")],
            )
            .await,
        );
        assert_eq!(
            moved(&outcomes[0]),
            Some(qualify(Some("shared@contoso.com"), "AQ_-"))
        );
        let outcomes = items(collect(FolderId("inbox".into()), vec![public("p5")]).await);
        assert_eq!(moved(&outcomes[0]), None);
        let outcomes = items(collect(FolderId("inbox".into()), vec![public("p3")]).await);
        assert!(
            matches!(outcomes.as_slice(), [ItemOutcome::Failed(_)]),
            "{outcomes:?}"
        );

        let outcomes = items(
            collect(
                public_folder_id(&destination.0),
                ["m4", "m4", "m5", "m6"]
                    .map(|id| ObjectId(id.into()))
                    .to_vec(),
            )
            .await,
        );
        let [twice, both, first, repeat] = outcomes.as_slice() else {
            panic!("{outcomes:?}");
        };
        assert_eq!(moved(first), None);
        assert_eq!(moved(repeat), None);
        for refused in [twice, both] {
            let ItemOutcome::Failed(refused) = refused else {
                panic!("{refused:?}");
            };
            assert_eq!(
                refused.error.kind(),
                &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
            );
        }

        let requests = script.requests();
        assert_eq!(requests.len(), 18);
        let body = |index: usize| {
            std::str::from_utf8(requests[index].body.as_deref().unwrap_or_default())
                .expect("UTF-8")
                .to_owned()
        };
        let url = |index: usize| requests[index].url.as_str().to_owned();
        assert!(url(0).ends_with("/me/translateExchangeIds"));
        assert!(body(0).contains(r#""inputIds":["m1","m3"]"#), "{}", body(0));
        assert!(body(0).contains(r#""targetIdType":"ewsId""#));
        assert!(
            url(1).ends_with("/users/shared%40contoso.com/translateExchangeIds"),
            "{}",
            url(1)
        );
        for (index, item, to, anchor) in [
            (2, "ews1", "dest", "destination@contoso.com"),
            (3, "ews2", "dest", "destination@contoso.com"),
            (6, "p1", "ews-inbox", "source@contoso.com"),
            (9, "p2", "ews-box", "source@contoso.com"),
            (12, "p5", "ews-inbox", "source@contoso.com"),
        ] {
            assert_eq!(requests[index].headers["X-AnchorMailbox"], anchor);
            assert_eq!(requests[index].headers["X-PublicFolderMailbox"], anchor);
            let xml = body(index);
            assert!(
                xml.contains(&format!(r#"<t:ItemId Id="{item}"/>"#)),
                "{xml}"
            );
            assert!(
                xml.contains(&format!(r#"<t:FolderId Id="{to}"/>"#)),
                "{xml}"
            );
        }
        // No mailbox-landing move is followed by an ewsId-to-restId lookup.
        for index in 0..requests.len() {
            assert!(!body(index).contains(r#""targetIdType":"restId""#));
        }
        assert!(url(7).contains("/users/shared%40contoso.com/mailFolders/box"));
        assert!(url(8).ends_with("/users/shared%40contoso.com/translateExchangeIds"));
        assert!(
            body(15).contains(r#""inputIds":["m4","m5","m6"]"#),
            "{}",
            body(15)
        );
        for index in [16, 17] {
            assert!(body(index).contains(r#"<t:ItemId Id="ews4"/>"#));
        }
    }

    /// A mailbox source rides the destination's route. Losing that route
    /// after admission must name the destination, not report the source
    /// message missing from a mailbox it still sits in.
    #[tokio::test]
    async fn a_lost_destination_route_never_reports_a_mailbox_source_missing() {
        use crate::account::{GraphClient, PushMode};
        let script = ScriptedDispatch::new([]);
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_net(&script, NetConfig::default()).attach_account(
            AccountId("lost-route".into()),
            AccountSpec::new(Some(Arc::clone(&token))),
        );
        let client = GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let write = Write::Move {
            to: "dest".into(),
            landing: Landing::Public(FolderId("dest".into())),
        };
        let source = ObjectId("m1".into());
        let ItemOutcome::Failed(failure) = submit(
            &account,
            &source,
            "dest",
            "ews1",
            &write,
            AccountOperation::BulkMove,
        )
        .await
        else {
            panic!("a lost route is a local failure");
        };
        assert!(
            !matches!(failure.error.kind(), AccountErrorKind::NotFound(_)),
            "{failure:?}"
        );
        assert_eq!(
            failure.error.scope(),
            Some(&ErrorScope::Mailbox {
                id: crate::account::foreign::public_folder_id("dest").0.into(),
            })
        );
        assert!(script.requests().is_empty());
    }

    #[test]
    fn public_bulk_write_rejects_contradictory_or_unbound_verdicts() {
        let write = Write::Flags(FlagPatch::default());
        let valid = answer(
            "UpdateItem",
            "Success",
            "NoError",
            r#"<m:Items><t:Message><t:ItemId Id="source"/></t:Message></m:Items>"#,
        );
        assert_eq!(
            parse_verdict(&valid, &write, "source"),
            Some(Verdict::Applied)
        );
        for bad in [
            valid.replace(r#"Id="source""#, r#"Id="other""#),
            valid.replace(r#"<t:ItemId Id="source"/>"#, r#"<t:ItemId Id="source"/><t:ItemId Id="source"/>"#),
            valid.replace("NoError", "ErrorItemNotFound"),
            valid.replace("ResponseClass=\"Success\"", "ResponseClass=\"Error\""),
            valid.replace(MESSAGES, "urn:unrelated"),
            valid.replace("</m:ResponseMessages>", r#"<m:UpdateItemResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorItemNotFound</m:ResponseCode></m:UpdateItemResponseMessage></m:ResponseMessages>"#),
            valid.replace("</s:Envelope>", ""),
        ] {
            assert!(parse_verdict(&bad, &write, "source").is_none(), "{bad}");
        }
    }
}
