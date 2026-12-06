use crate::account::pim::drafts::{
    draft_discard, draft_send, draft_update, graph_attachment_from_inline, message_from_draft_patch,
};
use crate::account::{GraphAccount, PushMode};
use crate::client::{GraphClient, ScriptedRestResponse};
use crate::etag::GraphETag;
use bifrost_types::{AccountOperation, AttachmentInline, DraftPatch};
use bytes::Bytes;
use serde_json::{Value, json};

/// `DraftPatch` is `#[non_exhaustive]`, so functional-update syntax is
/// unavailable outside `bifrost-types`; build through a closure so the
/// tests below read as one expression each.
fn draft_patch(fill: impl FnOnce(&mut DraftPatch)) -> DraftPatch {
    let mut patch = DraftPatch::default();
    fill(&mut patch);
    patch
}

#[test]
fn inline_attachment_is_base64_encoded() {
    let attachment = AttachmentInline {
        filename: "note.txt".to_string(),
        mime: "text/plain".to_string(),
        data: Bytes::from_static(b"hello"),
        inline: false,
        content_id: None,
    };
    let value = graph_attachment_from_inline(&attachment).expect("attachment builds");
    assert_eq!(value["contentBytes"], json!("aGVsbG8="));
    // No content_id -> no contentId key emitted.
    assert!(value.get("contentId").is_none());
}

#[test]
fn inline_attachment_emits_content_id_when_set() {
    let attachment = AttachmentInline {
        filename: "logo.png".to_string(),
        mime: "image/png".to_string(),
        data: Bytes::from_static(b"img"),
        inline: true,
        content_id: Some("<logo@x>".to_string()),
    };
    let value = graph_attachment_from_inline(&attachment).expect("attachment builds");
    // Angle brackets are stripped to the bare cid token.
    assert_eq!(value["contentId"], json!("logo@x"));
}

#[test]
fn a_draft_patch_of_one_field_touches_only_that_field() {
    // The partial-update seam: `draft_update` passes
    // `include_empty = false`, so a subject-only rename must not emit
    // `null` / `[]` for the untouched recipient and body buckets (Graph
    // reads those as clears).
    let patch = draft_patch(|patch| {
        patch.subject = Some(Some("Renamed".to_string()));
    });
    let message = message_from_draft_patch(&patch, false, AccountOperation::DraftUpdate)
        .expect("patch builds");
    let object = message.as_object().expect("object");
    assert_eq!(object.get("subject"), Some(&json!("Renamed")));
    for untouched in [
        "toRecipients",
        "ccRecipients",
        "bccRecipients",
        "replyTo",
        "from",
        "body",
        "attachments",
    ] {
        assert!(
            !object.contains_key(untouched),
            "{untouched} must not appear in a sparse draft patch: {message}"
        );
    }
    assert_eq!(object.len(), 1);
}

#[test]
fn an_explicitly_cleared_draft_field_still_emits_its_clear() {
    // The flip side: `Some(None)` is a deliberate clear and MUST reach
    // the wire, so the sparse rule cannot just drop every empty value.
    let patch = draft_patch(|patch| {
        patch.subject = Some(None);
        patch.from = Some(None);
        patch.cc = Some(Vec::new());
    });
    let message = message_from_draft_patch(&patch, false, AccountOperation::DraftUpdate)
        .expect("patch builds");
    assert_eq!(message.get("subject"), Some(&json!("")));
    assert_eq!(message.get("from"), Some(&Value::Null));
    assert_eq!(message.get("cc"), None);
    assert_eq!(message.get("ccRecipients"), Some(&json!([])));
}

#[tokio::test]
async fn direct_draft_writes_evict_only_after_success() {
    for operation in [
        AccountOperation::DraftUpdate,
        AccountOperation::DraftDiscard,
        AccountOperation::Send,
    ] {
        for succeeds in [true, false] {
            let client = GraphClient::new("token");
            let status = if succeeds {
                reqwest::StatusCode::NO_CONTENT
            } else {
                reqwest::StatusCode::FORBIDDEN
            };
            client.script_rest([ScriptedRestResponse::empty(status)]);
            let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
            {
                let mut cache = account.etag_index.lock();
                cache.insert("draft".into(), GraphETag::from_change_key("before"));
                cache.insert("other".into(), GraphETag::from_change_key("other"));
            }
            let draft = bifrost_types::DraftHandle("draft".into());
            let result = match operation {
                AccountOperation::DraftUpdate => {
                    draft_update(
                        account.clone(),
                        draft,
                        draft_patch(|patch| {
                            patch.subject = Some(Some("Updated".into()));
                        }),
                    )
                    .await
                }
                AccountOperation::DraftDiscard => draft_discard(account.clone(), draft).await,
                AccountOperation::Send => {
                    draft_send(account.clone(), draft, None).await.map(|_| ())
                }
                _ => unreachable!("only direct draft writes are listed"),
            };
            assert_eq!(result.is_ok(), succeeds, "{operation:?}");
            let mut cache = account.etag_index.lock();
            assert_eq!(
                cache.get("draft").as_deref(),
                if succeeds { None } else { Some("W/\"before\"") },
                "{operation:?}",
            );
            assert_eq!(cache.get("other").as_deref(), Some("W/\"other\""));
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 1);
            let (method, suffix) = match operation {
                AccountOperation::DraftUpdate => ("PATCH", "/me/messages/draft"),
                AccountOperation::DraftDiscard => ("DELETE", "/me/messages/draft"),
                AccountOperation::Send => ("POST", "/me/messages/draft/send"),
                _ => unreachable!("only direct draft writes are listed"),
            };
            assert_eq!(requests[0].method, method);
            assert!(requests[0].url.ends_with(suffix));
        }
    }
}

fn threading_of(body: &Value) -> Vec<(String, String)> {
    body.get("singleValueExtendedProperties")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|p| {
            (
                p["id"].as_str().unwrap().to_owned(),
                p["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_structured_reply_carries_its_threading_on_every_door() {
    use super::super::drafts::{IN_REPLY_TO_PROPERTY_ID, REFERENCES_PROPERTY_ID, draft_create};
    use super::super::send::send_message;
    use reqwest::StatusCode;

    let client = GraphClient::new("token");
    client.script_rest([
        ScriptedRestResponse::json(StatusCode::CREATED, json!({"id": "draft"})),
        ScriptedRestResponse::empty(StatusCode::OK),
        ScriptedRestResponse::json(StatusCode::CREATED, json!({"id": "sent"})),
        ScriptedRestResponse::empty(StatusCode::ACCEPTED),
    ]);
    let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
    let threaded = |patch: &mut DraftPatch| {
        patch.in_reply_to = Some(Some("<parent@example.org>".into()));
        patch.references = Some(vec![
            "<root@example.org>".into(),
            "<parent@example.org>".into(),
        ]);
    };
    let _created = draft_create(account.clone(), draft_patch(threaded))
        .await
        .unwrap();
    draft_update(
        account.clone(),
        bifrost_types::DraftHandle("draft".into()),
        draft_patch(threaded),
    )
    .await
    .unwrap();
    let mut request = bifrost_types::SendRequest::default();
    request.in_reply_to = Some("<parent@example.org>".into());
    request.references = vec!["<root@example.org>".into(), "<parent@example.org>".into()];
    send_message(account.clone(), request).await.unwrap();

    let expected = vec![
        (
            IN_REPLY_TO_PROPERTY_ID.to_owned(),
            "<parent@example.org>".to_owned(),
        ),
        (
            REFERENCES_PROPERTY_ID.to_owned(),
            "<root@example.org> <parent@example.org>".to_owned(),
        ),
    ];
    let requests = client.take_rest_requests();
    assert_eq!(requests.len(), 4);
    for request in &requests[..2] {
        assert_eq!(threading_of(request.body.as_ref().unwrap()), expected);
    }
    // The send's create carries the threading and its lookup token in one
    // POST, so a draft resumed after a lost answer is already threaded.
    let send_create = threading_of(requests[2].body.as_ref().unwrap());
    assert_eq!(send_create.len(), 3);
    assert_eq!(send_create[..2], expected[..]);
    assert!(send_create[2].0.ends_with("Name BifrostSendDraft"));
    // Literal tags, not the production constants, so a wrong tag cannot
    // pass by agreeing with itself.
    assert_eq!(IN_REPLY_TO_PROPERTY_ID, "String 0x1042");
    assert_eq!(REFERENCES_PROPERTY_ID, "String 0x1039");
}

#[tokio::test]
async fn a_threading_id_with_a_control_character_is_refused_before_any_write() {
    let client = GraphClient::new("token");
    let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
    let error = draft_update(
        account,
        bifrost_types::DraftHandle("draft".into()),
        draft_patch(|patch| {
            patch.references = Some(vec!["<a@b>\r\nBcc: x@y".into()]);
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.operation(), Some(AccountOperation::DraftUpdate));
    assert!(client.take_rest_requests().is_empty());
}

// The joined value is split on whitespace by every reader, so ["a b"] would
// read back as two ids.
#[tokio::test]
async fn a_references_entry_holding_whitespace_is_refused_before_any_write() {
    let client = GraphClient::new("token");
    let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
    let error = draft_update(
        account,
        bifrost_types::DraftHandle("draft".into()),
        draft_patch(|patch| {
            patch.references = Some(vec!["<a@b>".into(), "<c d@e>".into()]);
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(error.operation(), Some(AccountOperation::DraftUpdate));
    assert!(client.take_rest_requests().is_empty());
}

#[tokio::test]
async fn a_threading_clear_deletes_the_properties_after_the_patch() {
    use reqwest::StatusCode;

    let clear = |patch: &mut DraftPatch| {
        patch.in_reply_to = Some(None);
        patch.references = Some(Vec::new());
    };
    let committed_steps = |error: &bifrost_types::AccountError| {
        let record = error.partial_commit().expect("committed legs are recorded");
        assert_eq!(
            record.primary().effect,
            Some(bifrost_types::StepEffect::Updated)
        );
        record
            .steps()
            .iter()
            .filter(|step| matches!(step.outcome(), bifrost_types::StepOutcome::Committed))
            .count()
    };
    // A shared-mailbox draft: every leg routes to its owner.
    let mailbox = "shared@contoso.com";
    let handle = || {
        bifrost_types::DraftHandle(crate::account::foreign::qualify_with_owner(
            Some(mailbox),
            "draft",
        ))
    };
    let run = |script: Vec<ScriptedRestResponse>| async move {
        let client = GraphClient::new("token");
        client.script_rest(script);
        let account = GraphAccount::new_for_tests_with_shared(
            client.clone(),
            PushMode::GraphSubscriptions,
            &[mailbox.into()],
        );
        let prefix = account
            .mailboxes
            .client_for_owner(Some(mailbox))
            .unwrap()
            .api_path_prefix()
            .clone();
        let result = draft_update(account, handle(), draft_patch(clear)).await;
        (result, client.take_rest_requests(), prefix)
    };

    // A 404 on a DELETE is already clear only once a probe shows the draft
    // is still there.
    let (result, requests, prefix) = run(vec![
        ScriptedRestResponse::empty(StatusCode::OK),
        ScriptedRestResponse::empty(StatusCode::NO_CONTENT),
        ScriptedRestResponse::empty(StatusCode::NOT_FOUND),
        ScriptedRestResponse::json(StatusCode::OK, json!({"id": "draft"})),
    ])
    .await;
    result.unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].method, "PATCH");
    assert!(threading_of(requests[0].body.as_ref().unwrap()).is_empty());
    for (request, tag) in requests[1..3]
        .iter()
        .zip(["String 0x1042", "String 0x1039"])
    {
        assert_eq!(request.method, "DELETE");
        let url = reqwest::Url::parse(&request.url).unwrap();
        let path = url.path().replace("%20", " ");
        assert!(
            path.ends_with(&format!(
                "{prefix}/messages/draft/singleValueExtendedProperties/{tag}"
            )),
            "{path}"
        );
    }
    assert_eq!(requests[3].method, "GET");

    // A draft that vanished after the PATCH is not a saved clear.
    let (result, requests, _) = run(vec![
        ScriptedRestResponse::empty(StatusCode::OK),
        ScriptedRestResponse::empty(StatusCode::NOT_FOUND),
        ScriptedRestResponse::empty(StatusCode::NOT_FOUND),
    ])
    .await;
    assert_eq!(requests.len(), 3);
    assert_eq!(committed_steps(&result.unwrap_err()), 1);

    // A refused clear after the PATCH and one clear committed lists both.
    let (result, _, _) = run(vec![
        ScriptedRestResponse::empty(StatusCode::OK),
        ScriptedRestResponse::empty(StatusCode::NO_CONTENT),
        ScriptedRestResponse::empty(StatusCode::FORBIDDEN),
    ])
    .await;
    assert_eq!(committed_steps(&result.unwrap_err()), 2);
}

#[tokio::test]
async fn graph_draft_saves_use_identity_as_from_unless_explicit() {
    use super::super::drafts::draft_create;
    use bifrost_types::{Address, DraftHandle, IdentityId};
    use reqwest::StatusCode;

    let client = GraphClient::new("token");
    client.script_rest([
        ScriptedRestResponse::json(StatusCode::CREATED, json!({"id": "draft"})),
        ScriptedRestResponse::empty(StatusCode::NO_CONTENT),
        ScriptedRestResponse::empty(StatusCode::NO_CONTENT),
        ScriptedRestResponse::empty(StatusCode::NO_CONTENT),
    ]);
    let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
    let mut patch = draft_patch(|patch| patch.identity = Some(IdentityId("me@example.org".into())));
    let created = draft_create(account.clone(), patch.clone()).await.unwrap();
    assert_eq!(created.id(), Some(&DraftHandle("draft".into())));
    for from in [
        None,
        Some(None),
        Some(Some(Address::bare("other@example.org"))),
    ] {
        patch.from = from;
        draft_update(account.clone(), DraftHandle("draft".into()), patch.clone())
            .await
            .unwrap();
    }

    let requests = client.take_rest_requests();
    let expected = [
        json!({"emailAddress": {"address": "me@example.org"}}),
        json!({"emailAddress": {"address": "me@example.org"}}),
        Value::Null,
        json!({"emailAddress": {"address": "other@example.org"}}),
    ];
    assert_eq!(requests.len(), expected.len());
    for (request, from) in requests.into_iter().zip(expected) {
        let body = request.body.unwrap();
        assert_eq!(body.get("from"), Some(&from));
        if request.method == "PATCH" {
            assert_eq!(body, json!({"from": from}));
        }
    }
}
