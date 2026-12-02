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

pub(super) enum Write {
    // This is the shared bulk flag projection, before either wire encoding.
    Flags(FlagPatch),
    Destroy,
}

impl Write {
    fn operation(&self) -> AccountOperation {
        match self {
            Self::Flags(_) => AccountOperation::UpdateFlags,
            Self::Destroy => AccountOperation::BulkDestroy,
        }
    }

    fn response(&self) -> (&'static str, &'static str) {
        match self {
            Self::Flags(_) => ("UpdateItemResponse", "UpdateItemResponseMessage"),
            Self::Destroy => ("DeleteItemResponse", "DeleteItemResponseMessage"),
        }
    }

    fn body(&self, native: &str) -> String {
        let id = xml_escape(native);
        match self {
            Self::Flags(flags) => {
                let mut updates = String::new();
                if let Some(read) = flags.read {
                    set_field(
                        &mut updates,
                        "message:IsRead",
                        "Message",
                        &format!("<t:IsRead>{read}</t:IsRead>"),
                    );
                }
                if let Some(status) = flags.flagged {
                    let status = if status { "Flagged" } else { "NotFlagged" };
                    set_field(
                        &mut updates,
                        "item:Flag",
                        "Item",
                        &format!("<t:Flag><t:FlagStatus>{status}</t:FlagStatus></t:Flag>"),
                    );
                }
                if let Some(categories) = &flags.categories {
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
                    r#"<m:UpdateItem MessageDisposition="SaveOnly" ConflictResolution="AlwaysOverwrite" SuppressReadReceipts="true"><m:ItemChanges><t:ItemChange><t:ItemId Id="{id}"/><t:Updates>{updates}</t:Updates></t:ItemChange></m:ItemChanges></m:UpdateItem>"#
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

pub(super) async fn submit(
    account: &GraphAccount,
    id: &ObjectId,
    folder: &str,
    native: &str,
    write: &Write,
) -> ItemOutcome<MutationSuccess> {
    let operation = write.operation();
    let scope = ErrorScope::Message { id: id.clone() };
    let mut context = GraphErrorContext::ews(operation).with_scope(scope.clone());
    context.idempotency_override = Some(false);
    if folder.is_empty() || native.is_empty() {
        return ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            super::graph_error::invalid_item_error(operation, scope, "empty EWS folder or item id")
                .into_builder()
                .context(context.identity())
                .try_build()
                .expect("valid EWS target refusal"),
        ));
    }
    let folder = FolderId(folder.to_owned());
    let Some(route) = account.public_folders.public_folder_routing(&folder).await else {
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
    let answer = ews
        .execute_write(&write.body(native), &route.headers())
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
        // Each admitted operation names a single source and no destination.
        Some(Verdict::Absent) => {
            ItemOutcome::Succeeded(BatchSuccess::new(id.clone(), MutationSuccess::Skipped))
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

const SOAP: &str = "http://schemas.xmlsoap.org/soap/envelope/";
const MESSAGES: &str = "http://schemas.microsoft.com/exchange/services/2006/messages";
const TYPES: &str = "http://schemas.microsoft.com/exchange/services/2006/types";

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Applied,
    Absent,
    Refused(String),
    SoapRefused(SoapFaultCode),
}

/// Read through EOF before publishing a verdict. A response code in an
/// unrelated operation, result, namespace or SOAP header proves nothing.
fn parse_verdict(xml: &str, write: &Write, native: &str) -> Option<Verdict> {
    let (response, message) = write.response();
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
    let mut identity = false;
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
                            || matches!(write, Write::Destroy)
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
                        if namespace != TYPES
                            || identity
                            || extract_attribute(element, "Id").ok()? != native
                            || native.is_empty()
                        {
                            return None;
                        }
                        identity = true;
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
    if !path.is_empty() || item != identity {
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
        ("Success", "NoError") => Some(Verdict::Applied),
        ("Error", "ErrorItemNotFound") => Some(Verdict::Absent),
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
                ["a&b", "key"].map(|native| encode_public_item_id(&folder, native)),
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
        let [
            SyncEvent::Warning(_),
            SyncEvent::Batch(batch),
            SyncEvent::Done(None),
        ] = events.as_slice()
        else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Succeeded(partial), ItemOutcome::Failed(key)] = batch.items.as_slice()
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
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Failed(denial),
            ItemOutcome::Succeeded(absent),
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
        assert_eq!(absent.output, MutationSuccess::Skipped);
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
        assert_eq!(requests.len(), 8);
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
        for request in &requests[2..] {
            let body =
                std::str::from_utf8(request.body.as_deref().expect("SOAP body")).expect("UTF-8");
            assert!(body.contains(r#"DeleteType="HardDelete""#), "{body}");
            assert_eq!(body.matches("<t:ItemId ").count(), 1);
            assert!(!body.contains("ChangeKey"));
        }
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
