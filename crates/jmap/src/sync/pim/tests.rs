use super::body::*;
use super::containers::*;
use super::mail_mutation::*;
use super::message::*;
use super::search::*;
use super::settings::*;
use super::submission::*;
use super::*;
use crate::email::{BodyProperty, Email, EmailBodyPart, EmailId};
use crate::mailbox::Mailbox;
use crate::sync::state_cache;
use crate::sync::state_cache::StateMap;
use bifrost_types::{
    AccountError, AccountOperation, Application, AttachmentSource, BlobCapabilities, BlobEncoding,
    BlobHandle, BlobId, CompensationOutcome, ContainerId, ContainerKind, ContainerNamespace,
    ErrorScope, Importance, MailboxId, MembershipScope, MessageAttachment, MutationTarget,
    ObjectId, PrincipalId, SearchFilter, SearchRequest, StepEffect, StepReplay, ThreadId,
    VacationConfig,
};
use bytes::Bytes;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

fn attachment_account(max: Option<usize>) -> MailAccount {
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    let core = session["capabilities"]["urn:ietf:params:jmap:core"]
        .as_object_mut()
        .expect("core object");
    if let Some(max) = max {
        core.insert("maxSizeUpload".to_string(), serde_json::json!(max));
    } else {
        core.remove("maxSizeUpload");
    }
    let client = crate::client::Client::with_transport(
        SendTransport::new(false, false, false, false),
        serde_json::from_value(session).expect("session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    crate::sync::registry::Slot::new(client, "primary")
}

#[tokio::test]
async fn attachment_upload_stops_polling_at_the_first_oversize_chunk() {
    for chunks in [vec!["four"], vec!["ab", "cd"]] {
        let prefix = futures::stream::iter(
            chunks
                .into_iter()
                .map(|chunk| Ok(Bytes::from_static(chunk.as_bytes()))),
        );
        let tail =
            futures::stream::poll_fn(|_| panic!("oversize upload must not poll another chunk"));
        let error = attachment_upload(
            attachment_account(Some(3)),
            Box::pin(prefix.chain(tail)),
            "text/plain".to_string(),
        )
        .await
        .expect_err("oversize stream is refused before it is drained");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(
                bifrost_types::RequestErrorKind::PayloadTooLarge,
            ),
        );
    }
}

#[tokio::test]
async fn attachment_upload_requires_the_limit_before_polling_input() {
    let input =
        futures::stream::poll_fn(|_| panic!("invalid session must not poll the caller's input"));
    let error = attachment_upload(
        attachment_account(None),
        Box::pin(input),
        "text/plain".to_string(),
    )
    .await
    .expect_err("missing upload limit is a session contract violation");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Protocol(
            bifrost_types::ProtocolErrorKind::ContractViolation,
        ),
    );
}

#[tokio::test]
async fn attachment_upload_accepts_the_exact_limit_and_empty_zero_limit() {
    for (max, chunks) in [(4, vec!["ab", "cd"]), (0, vec![])] {
        let input = futures::stream::iter(
            chunks
                .into_iter()
                .map(|chunk| Ok(Bytes::from_static(chunk.as_bytes()))),
        );
        attachment_upload(
            attachment_account(Some(max)),
            Box::pin(input),
            "text/plain".to_string(),
        )
        .await
        .expect("upload within the advertised limit succeeds");
    }
}

/// An id of the `primary` test account as every door mints it.
fn pq(native: &str) -> String {
    super::super::foreign::encode_object("primary", native)
}

fn mailbox_json(id: &str, parent: Option<&str>, rights: serde_json::Value) -> Mailbox {
    let mut value = serde_json::json!({
        "id": id,
        "name": "Reports",
        "myRights": rights,
        "isSubscribed": true,
    });
    if let Some(parent) = parent {
        value["parentId"] = serde_json::Value::String(parent.to_string());
    }
    serde_json::from_value(value).expect("mailbox deserializes")
}

/// Answers one `Mailbox/get` with two shared mailboxes: one that
/// reports `myRights`, one that omits it.
#[derive(Clone)]
struct RightsTransport;

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for RightsTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value =
            serde_json::from_slice(&body).expect("the client emits JSON");
        let call = &request["methodCalls"][0];
        assert_eq!(call[0], "Mailbox/get");
        let call_id = call[2].clone();
        let response = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[
                "Mailbox/get",
                {
                    "accountId": "shared",
                    "state": "s1",
                    "list": [
                        {
                            "id": "mbx-rights",
                            "name": "Reports",
                            "isSubscribed": true,
                            "myRights": {
                                "mayReadItems": true, "mayAddItems": false,
                                "mayRemoveItems": false, "maySetSeen": true,
                                "maySetKeywords": false, "mayCreateChild": false,
                                "mayRename": false, "mayDelete": false,
                                "maySubmit": false
                            }
                        },
                        {
                            "id": "mbx-bare",
                            "name": "Silent",
                            "isSubscribed": true
                        }
                    ],
                    "notFound": []
                },
                call_id
            ]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

/// Answers every `*/set` call with neither a success nor an error entry
/// for any id: the omission an RFC 8620 server must not produce, but one
/// that does not prove the write failed. `created`, when set, is the
/// `created` map every answer carries instead.
#[derive(Clone, Default)]
struct OmittingSetTransport {
    created: Option<serde_json::Value>,
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for OmittingSetTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value =
            serde_json::from_slice(&body).expect("the client emits JSON");
        let call = &request["methodCalls"][0];
        let method = call[0].as_str().expect("method name").to_string();
        if method == "Email/get" {
            // `draft_discard` reads its draft before the destroy.
            let response = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[method, {
                    "accountId": call[1]["accountId"].clone(),
                    "state": "s1",
                    "list": call[1]["ids"].as_array().unwrap().iter()
                        .map(|id| serde_json::json!({"id": id, "keywords": {"$draft": true}}))
                        .collect::<Vec<_>>(),
                    "notFound": []
                }, call[2].clone()]]
            });
            return Ok(bytes::Bytes::from(response.to_string()));
        }
        if method == "EmailSubmission/get" {
            // A cancel's held-Email read: refused, so the cancel goes on
            // as the plain withdrawal this double answers.
            let response = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [["error", {"type": "forbidden"}, call[2].clone()]]
            });
            return Ok(bytes::Bytes::from(response.to_string()));
        }
        assert!(method.ends_with("/set"), "unexpected {method}");
        let mut answer =
            serde_json::json!({"accountId": "primary", "oldState": "s1", "newState": "s2"});
        answer["accountId"] = call[1]["accountId"].clone();
        if call[1]["accountId"] == "shared" {
            assert_eq!(call[1]["create"]["c0"]["parentId"], "parent");
        }
        if let Some(created) = &self.created {
            answer["created"] = created.clone();
        }
        let response = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[method, answer, call[2].clone()]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

#[tokio::test]
async fn settings_changes_require_an_answer_for_the_requested_id() {
    for identity in [true, false] {
        let client = crate::client::Client::with_transport(
            OmittingSetTransport::default(),
            search_session(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        let result = if identity {
            let account = SubmissionAccount::new(client, "primary");
            let mut patch = bifrost_types::IdentityPatch::default();
            patch.name = Some("Renamed".into());
            identity_update(
                Some(account),
                bifrost_types::IdentityId(pq("identity")),
                patch,
            )
            .await
        } else {
            let account = VacationAccount::new(client, "primary");
            vacation_set(
                Some(account),
                VacationConfig {
                    is_enabled: true,
                    subject: None,
                    body_text: None,
                    body_html: None,
                    starts_at: None,
                    ends_at: None,
                },
            )
            .await
        };
        let error = result.expect_err("omission cannot confirm saved settings");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        ));
    }
}

/// BITES the owner check on identity writes: an identity id naming another
/// account, or none, is refused before any request. Sent on, it would edit a
/// same-id identity of whichever account is the Submission primary now -
/// somebody else's signature.
#[tokio::test]
async fn an_identity_not_listed_by_this_submission_account_is_refused_before_io() {
    for raw in [
        "identity".to_owned(),
        super::super::foreign::encode_object("former", "identity"),
    ] {
        // The `unexpected` server panics on any request.
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            search_session(),
        );
        let mut patch = bifrost_types::IdentityPatch::default();
        patch.name = Some("Renamed".into());
        let error = identity_update(
            Some(SubmissionAccount::new(client, "primary")),
            bifrost_types::IdentityId(raw.clone()),
            patch,
        )
        .await
        .expect_err("not this account's identity");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Identity),
            "{raw}"
        );
    }
}

/// A send selecting an identity of another account (or one naming none) is
/// refused before the identity lookup: a same-id identity of the sending
/// account would be another persona than the one the user picked.
#[tokio::test]
async fn a_send_selecting_another_accounts_identity_is_refused_before_io() {
    for raw in [
        "identity-selected".to_owned(),
        super::super::foreign::encode_object("former", "identity-selected"),
    ] {
        let transport = SendTransport::new(false, false, false, false);
        let mut request = basic_send_request();
        request.identity = Some(bifrost_types::IdentityId(raw.clone()));
        let error = send_message(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            3600,
            None,
            request,
        )
        .await
        .expect_err("not this account's identity");
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::IdentitySelection),
            "{raw}"
        );
        assert!(transport.method_sequence().is_empty(), "{raw}");
    }
}

#[test]
fn container_wire_ids_strip_only_the_selected_owner() {
    let shared = ContainerId(super::super::foreign::encode_foreign("shared", "mbx").0);
    let registry = crate::sync::registry::test_registry(
        "primary",
        &[bifrost_types::CursorScope::Folder(
            super::super::foreign::encode_foreign_account("shared"),
        )],
    );
    assert_eq!(
        container_wire_id(&shared, registry.shared_slot("shared").unwrap()).as_str(),
        "mbx"
    );
    assert_eq!(
        container_wire_id(&shared, &registry.primary).as_str(),
        shared.0
    );
    assert_eq!(
        container_wire_id(&ContainerId(pq("mbx")), &registry.primary).as_str(),
        "mbx"
    );
}

#[tokio::test]
async fn container_changes_require_an_answer_for_the_requested_id() {
    for rename in [true, false] {
        let client = crate::client::Client::with_transport(
            OmittingSetTransport::default(),
            search_session(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        let mail = crate::sync::registry::Slot::new(client, "primary");
        let result = if rename {
            container_rename(mail, ContainerId("mbx".into()), "Renamed".to_string(), None).await
        } else {
            container_move(mail, ContainerId("mbx".into()), None).await
        };
        let error = result.expect_err("newState alone does not acknowledge this id");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        );
        assert_eq!(
            error.operation(),
            Some(if rename {
                AccountOperation::ContainerRename
            } else {
                AccountOperation::ContainerMove
            })
        );
    }
}

#[tokio::test]
async fn container_move_refuses_a_parent_in_another_account() {
    let client = crate::client::Client::with_transport(
        OmittingSetTransport::default(),
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let error = container_move(
        crate::sync::registry::Slot::new(client, "shared"),
        ContainerId(super::super::foreign::encode_foreign("shared", "mbx").0),
        Some(ContainerId(pq("parent"))),
    )
    .await
    .expect_err("different owners");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
}

#[tokio::test]
async fn shared_child_create_returns_a_qualified_container() {
    let client = crate::client::Client::with_transport(
        OmittingSetTransport {
            created: Some(serde_json::json!({"c0": {"id": "child"}})),
        },
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let child = container_create(
        crate::sync::registry::Slot::new(client, "shared"),
        ContainerKind::Folder,
        "new".to_string(),
        Some(ContainerId(
            super::super::foreign::encode_foreign("shared", "parent").0,
        )),
        None,
    )
    .await
    .expect("created");
    assert_eq!(
        child.id().expect("the server named the mailbox").0,
        super::super::foreign::encode_foreign("shared", "child").0
    );
}

/// The direct single-id mail writes classify an omitted set answer as a
/// reconcilable or retryable partial response, never the terminal
/// `MissingField` a missing id once translated to.
#[tokio::test]
async fn an_omitted_mail_set_answer_is_a_partial_response() {
    let partial = bifrost_types::AccountErrorKind::Protocol(
        bifrost_types::ProtocolErrorKind::PartialResponse,
    );
    let mail = || {
        let mut session = serde_json::to_value(search_session()).unwrap();
        session["primaryAccounts"]["urn:ietf:params:jmap:submission"] =
            serde_json::json!("primary");
        let client = crate::client::Client::with_transport(
            OmittingSetTransport::default(),
            serde_json::from_value(session).unwrap(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        crate::sync::registry::Slot::new(client, "primary")
    };
    let states = send_state_map;
    // `draft_update` reads the stored draft before it writes; its omitted
    // replacement answer is pinned with the draft-update tests.
    let discard = draft_discard(
        crate::sync::registry::Slot::from_test(mail(), states()),
        None,
        bifrost_types::DraftHandle(pq("d1")),
    )
    .await
    .unwrap_err();
    assert_eq!(discard.kind(), &partial, "{discard:?}");
    assert!(matches!(
        discard.recovery(),
        bifrost_types::RecoveryClass::Reconcile(_)
    ));

    let delete = container_delete(mail(), ContainerId("mbx".into()))
        .await
        .unwrap_err();
    assert_eq!(delete.kind(), &partial, "{delete:?}");

    let create = container_create(mail(), ContainerKind::Folder, "new".to_string(), None, None)
        .await
        .unwrap_err();
    assert_eq!(create.kind(), &partial, "{create:?}");
    assert!(create.recovery().requires_reconciliation(), "{create:?}");

    let cancel = cancel_scheduled_send(
        (mail())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("sub")),
    )
    .await
    .unwrap_err();
    assert_eq!(cancel.kind(), &partial, "{cancel:?}");
}

/// A mailbox create answered in the success map without a usable id is an
/// unidentified success, never handed back as `ContainerId("")`.
#[tokio::test]
async fn a_created_mailbox_without_a_usable_id_is_an_unidentified_success() {
    let run = |created: serde_json::Value| async move {
        let client = crate::client::Client::with_transport(
            OmittingSetTransport {
                created: Some(created),
            },
            search_session(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        container_create(
            crate::sync::registry::Slot::new(client, "primary"),
            ContainerKind::Folder,
            "new".to_string(),
            None,
            None,
        )
        .await
    };
    for entry in [serde_json::json!({}), serde_json::json!({"id": ""})] {
        let created = run(serde_json::json!({"c0": entry}))
            .await
            .expect("an acknowledged create is a success");
        crate::sync::error::assert_unidentified_create(&created);
    }
    let result = run(serde_json::json!({"c0": {"id": "mbx-1"}})).await;
    assert_eq!(
        result.expect("a usable created id").id(),
        Some(&ContainerId(pq("mbx-1")))
    );
}

/// A share whose `Mailbox/get` answers without `myRights` projected
/// as `rights: None` - byte-identical to a protocol that has no
/// rights notion at all - so the sidebar could not tell "this share
/// is read-only" from "rights were never reported". The container
/// still lists (a share with unknown rights beats a missing share),
/// but the omission is now a `SkippedScope` naming that container.
#[tokio::test]
async fn a_share_omitting_my_rights_is_reported_as_a_degradation() {
    let client = crate::client::Client::with_transport(
        RightsTransport,
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mut foreign = HashMap::new();
    foreign.insert(
        "shared".into(),
        crate::sync::registry::Slot::new(client.clone(), "shared"),
    );
    let foreign = crate::sync::registry::Registry::from_test(
        crate::sync::registry::Slot::new(client, "primary"),
        Arc::new(foreign),
    );

    let (containers, skipped) =
        fetch_foreign_containers(&foreign, &HashMap::new(), AccountOperation::ContainersList).await;

    // Both shares are still listed.
    assert_eq!(containers.len(), 2);
    let bare = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-bare").0);
    assert!(
        containers
            .iter()
            .find(|c| c.id == bare)
            .expect("the bare share is listed")
            .rights
            .is_none()
    );

    // Exactly the rights-less one is classified.
    assert_eq!(skipped.len(), 1);
    assert_eq!(
        skipped[0].scope,
        bifrost_types::ErrorScope::Mailbox {
            id: bare.0.clone().into()
        }
    );
    assert_eq!(
        *skipped[0].error.kind(),
        bifrost_types::AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::MissingField)
    );
}

fn projection_email(value: serde_json::Value) -> Email {
    serde_json::from_value(value).expect("email deserializes")
}

fn project(
    requested: &[&str],
    not_found: &[&str],
    rows: Vec<serde_json::Value>,
) -> crate::Result<(Vec<ThreadId>, Vec<EmailId>)> {
    let requested: Vec<_> = requested.iter().copied().map(EmailId::new).collect();
    let not_found: Vec<_> = not_found.iter().copied().map(EmailId::new).collect();
    reconcile_search_threads(
        &requested,
        &not_found,
        rows.into_iter().map(projection_email).collect(),
        crate::core::answer::AnswerContext {
            method: "Email/get",
            guarded: false,
            write: false,
        },
    )
}

/// A thread search is a query for emails projected onto their threads.
/// An email `Email/get` declares `notFound` was deleted after the query
/// and is simply absent; one thread hit by two messages is one thread;
/// a row for an email nobody asked for (or with an empty id) answers
/// nothing. Nothing rides `failed_ids`, whose namespace is threads.
#[test]
fn search_thread_projection_drops_deleted_hits_and_dedups_threads() {
    let items = project(
        &["M0", "M1", "M2"],
        &["M0", "UNASKED-GONE"],
        vec![
            serde_json::json!({"id": "M1", "threadId": "T1"}),
            serde_json::json!({"id": "UNASKED", "threadId": "T-foreign"}),
            serde_json::json!({"id": "", "threadId": "T-empty"}),
            serde_json::json!({"id": "M2", "threadId": "T1"}),
        ],
    )
    .expect("a deleted hit is not a failure");
    assert_eq!(items, (vec![ThreadId("T1".to_string())], Vec::new()));
}

/// BITES the unplaced lane: a row without the mandatory `threadId` (absent
/// or empty) is a confirmed match with no thread, returned by its requested
/// id in query order beside the placed threads instead of failing the page.
#[test]
fn search_thread_projection_reports_a_thread_less_email_as_unplaced() {
    let (items, unplaced) = project(
        &["M3", "M1", "M5"],
        &[],
        vec![
            serde_json::json!({"id": "M1", "threadId": "T1"}),
            serde_json::json!({"id": "M3"}),
            serde_json::json!({"id": "M5", "threadId": ""}),
        ],
    )
    .expect("a thread-less row does not fail the page");
    assert_eq!(items, vec![ThreadId("T1".to_string())]);
    assert_eq!(unplaced, vec![EmailId::new("M3"), EmailId::new("M5")]);
}

/// An unplaced hit names its email in the owner-qualified object namespace
/// `search_messages` uses, and carries a contract violation scoped to it.
#[test]
fn an_unplaced_search_hit_is_owner_qualified() {
    let hits = unplaced_hits(
        Some("shared"),
        vec!["M3".to_string()],
        bifrost_types::AccountOperation::Search,
    );
    let qualified = super::super::foreign::encode_object("shared", "M3");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, ObjectId(qualified.clone()));
    assert_eq!(
        *hits[0].error.kind(),
        bifrost_types::AccountErrorKind::Protocol(
            bifrost_types::ProtocolErrorKind::ContractViolation
        )
    );
    assert_eq!(
        hits[0].error.scope(),
        Some(&bifrost_types::ErrorScope::Message {
            id: qualified.into()
        })
    );
}

/// BITES the projection's failure rule for an answer that contradicts
/// itself: an id in neither list, an id carried by two rows naming
/// different threads and an id carried by a row beside `notFound` each
/// fail the page; the first failure in query order names the error.
#[test]
fn search_thread_projection_fails_on_a_self_contradicting_answer() {
    let ok = serde_json::json!({"id": "M1", "threadId": "T1"});
    let err = project(&["M1", "M4"], &[], vec![ok.clone()]).expect_err("an unanswered id fails");
    assert!(matches!(err, crate::Error::IdUnanswered { ref id, .. } if id == "M4"));
    // An empty id names no email, so a row carrying one answers nothing,
    // not even a requested empty id.
    let err = project(
        &["M1", ""],
        &[],
        vec![
            ok.clone(),
            serde_json::json!({"id": "", "threadId": "T-empty"}),
        ],
    )
    .expect_err("an empty-id row answers nothing");
    assert!(matches!(err, crate::Error::IdUnanswered { ref id, .. } if id.is_empty()));
    let err = project(
        &["M1", "M2", "M4"],
        &[],
        vec![
            ok.clone(),
            serde_json::json!({"id": "M2", "threadId": "T2"}),
            serde_json::json!({"id": "M2", "threadId": "T-other"}),
        ],
    )
    .expect_err("two rows for one id fail");
    assert!(matches!(err, crate::Error::IdContradicted { ref id, .. } if id == "M2"));
    let err = project(
        &["M1", "M3"],
        &["M3"],
        vec![ok, serde_json::json!({"id": "M3", "threadId": "T3"})],
    )
    .expect_err("a row beside notFound is no deletion");
    assert!(matches!(err, crate::Error::IdContradicted { ref id, .. } if id == "M3"));
}

/// A JMAP boundary that expands one thread to a growing message set:
/// the first `Thread/get` answers one message, every later one answers
/// two. A `move_thread` that resolved the thread per leg would add
/// only M1 to the target and then remove BOTH M1 and M2 from the
/// source, stranding M2 with no membership at all.
struct GrowingThreadTransport {
    thread_gets: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    sets: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for GrowingThreadTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        let name = call[0].as_str().expect("method name").to_string();
        let call_id = call[2].as_str().expect("call id").to_string();
        let arguments = match name.as_str() {
            "Thread/get" => {
                let seen = self
                    .thread_gets
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let email_ids = if seen == 0 {
                    serde_json::json!(["M1"])
                } else {
                    serde_json::json!(["M1", "M2"])
                };
                serde_json::json!({
                    "accountId": "primary",
                    "state": "t1",
                    "list": [{"id": "T1", "emailIds": email_ids}],
                    "notFound": []
                })
            }
            "Email/get" => serde_json::json!({
                "accountId": "primary",
                "state": if self.sets.lock().unwrap().is_empty() { "s1" } else { "s2" },
                "list": [{"id": "M1", "keywords": {}}],
                "notFound": []
            }),
            "Email/set" => {
                self.sets.lock().expect("sets").push(call[1].clone());
                let updated: serde_json::Map<String, serde_json::Value> = call[1]["update"]
                    .as_object()
                    .expect("update map")
                    .keys()
                    .map(|id| (id.clone(), serde_json::Value::Null))
                    .collect();
                serde_json::json!({
                    "accountId": "primary",
                    "oldState": "s1",
                    "newState": "s2",
                    "updated": updated
                })
            }
            other => panic!("unexpected method {other}"),
        };
        let response = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[name, arguments, call_id]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

/// The two legs of a thread move must run over ONE resolved id set.
/// Re-resolving between them let a message that arrived in the middle
/// be removed from the source without ever being added to the target.
#[tokio::test]
async fn a_thread_move_resolves_the_thread_once_for_both_legs() {
    let thread_gets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sets = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (mail, states) = growing_thread_mail(&thread_gets, &sets);

    move_thread(
        crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        ThreadId(pq("T1")),
        ContainerId(pq("archive")),
        Some(ContainerId(pq("inbox"))),
    )
    .await
    .expect("move succeeds");

    assert_eq!(
        thread_gets.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the thread must be resolved once for both legs"
    );
    let sets = sets.lock().expect("sets");
    assert_eq!(sets.len(), 2, "two legs, one Email/set each");
    let ids_of = |call: &serde_json::Value| {
        let mut ids: Vec<String> = call["update"]
            .as_object()
            .expect("update map")
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(
        ids_of(&sets[0]),
        ids_of(&sets[1]),
        "both legs must address the same message set"
    );
}

/// The double always answers thread `T1`. A move of `T9` must not take
/// `T1`'s members as its own: that would move another conversation.
#[tokio::test]
async fn a_thread_target_answered_by_an_unrelated_thread_writes_nothing() {
    let thread_gets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sets = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (mail, states) = growing_thread_mail(&thread_gets, &sets);

    let error = move_thread(
        crate::sync::registry::Slot::from_test(mail, states),
        ThreadId(pq("T9")),
        ContainerId(pq("archive")),
        Some(ContainerId(pq("inbox"))),
    )
    .await
    .expect_err("an unrelated thread row is no answer");

    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Protocol(
            bifrost_types::ProtocolErrorKind::PartialResponse
        )
    );
    assert_eq!(error.operation(), Some(AccountOperation::BulkMove));
    assert!(sets.lock().expect("sets").is_empty(), "nothing is written");
}

fn growing_thread_mail(
    thread_gets: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    sets: &std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
) -> (crate::sync::registry::Slot, StateMap) {
    let session: crate::core::session::Session = serde_json::from_value(serde_json::json!({
        "capabilities": {
            "urn:ietf:params:jmap:core": {
                "maxSizeUpload": 1000,
                "maxConcurrentUpload": 2,
                "maxSizeRequest": 100_000,
                "maxConcurrentRequests": 4,
                "maxCallsInRequest": 8,
                "maxObjectsInGet": 256,
                "maxObjectsInSet": 256,
                "collationAlgorithms": []
            },
            "urn:ietf:params:jmap:mail": {}
        },
        "accounts": {
            "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
        },
        "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .expect("session parses");
    let client = crate::client::Client::with_transport(
        GrowingThreadTransport {
            thread_gets: std::sync::Arc::clone(thread_gets),
            sets: std::sync::Arc::clone(sets),
        },
        session,
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());
    (mail, states)
}

/// The search page cursor is a bare integer position, so the query it
/// pages MUST carry an explicit comparator: RFC 8621 gives an unsorted
/// `Email/query` a server-defined order with no stability guarantee, and
/// paging an unstable order duplicates and skips results.
#[test]
fn a_search_query_pins_its_sort_order() {
    let mut request = SearchRequest::default();
    request.limit = Some(10);
    let query = build_search_query(
        request,
        true,
        20,
        10,
        SearchDialect::default(),
        AccountOperation::Search,
    )
    .expect("filter is supported");
    let value = serde_json::to_value(&query).expect("query serializes");

    assert_eq!(
        value.get("sort"),
        Some(&serde_json::json!([
            {"isAscending": false, "property": "receivedAt"}
        ]))
    );
    assert_eq!(value.get("position"), Some(&serde_json::json!(20)));
    assert_eq!(value.get("limit"), Some(&serde_json::json!(10)));
    assert_eq!(value.get("collapseThreads"), Some(&serde_json::json!(true)));
}

/// On a Cyrus session `Attachment(Name)` is the bare `attachmentName` leaf
/// under any operator, and the query names the extension in `using` exactly
/// when such a leaf is present. Attachment-type search stays refused.
#[test]
fn attachment_name_search_uses_the_cyrus_extension_when_advertised() {
    use crate::core::method::JmapMethod;
    use bifrost_types::{AccountErrorKind, AttachmentFilter, MediaTypePattern, RequestErrorKind};
    let cyrus = SearchDialect {
        attachment_name: true,
        ..SearchDialect::default()
    };
    let query_of = |filter: SearchFilter| {
        build_search_query(
            SearchRequest::filter(filter),
            false,
            0,
            10,
            cyrus,
            AccountOperation::Search,
        )
    };

    let query = query_of(SearchFilter::Or(vec![
        SearchFilter::Not(Box::new(SearchFilter::Attachment(AttachmentFilter::Name(
            "invoice".into(),
        )))),
        SearchFilter::Subject("urgent".into()),
    ]))
    .expect("the extension answers a name search");
    assert_eq!(
        serde_json::to_value(&query).expect("serializes")["filter"],
        serde_json::json!({"operator": "OR", "conditions": [
            {"operator": "NOT", "conditions": [{"attachmentName": "invoice"}]},
            {"subject": "urgent"},
        ]})
    );
    assert_eq!(
        query.additional_capabilities(),
        vec![crate::email::query::CYRUS_MAIL_CAPABILITY]
    );

    let plain = query_of(SearchFilter::Attachment(AttachmentFilter::Any)).expect("presence");
    assert!(plain.additional_capabilities().is_empty());

    let err = query_of(SearchFilter::Attachment(AttachmentFilter::MediaType(
        MediaTypePattern::parse("application/pdf").unwrap(),
    )))
    .expect_err("no attachment-type condition");
    assert!(matches!(err.kind(), AccountErrorKind::Unsupported(_)));

    let err = query_of(SearchFilter::Attachment(AttachmentFilter::Name(" ".into())))
        .expect_err("blank name");
    assert!(matches!(
        err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    ));
}

#[test]
fn sent_date_search_requires_the_stalwart_capability_and_preserves_bounds() {
    use crate::core::method::JmapMethod;
    use std::time::{Duration, UNIX_EPOCH};

    let filter = SearchFilter::DateRange {
        after: Some(UNIX_EPOCH + Duration::from_secs(10)),
        before: Some(UNIX_EPOCH + Duration::from_millis(20_500)),
    };
    let build = |dialect| {
        build_search_query(
            SearchRequest::filter(filter.clone()),
            false,
            0,
            10,
            dialect,
            AccountOperation::SearchMessages,
        )
    };
    let error = build(SearchDialect::default()).expect_err("extension must be advertised");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::SearchMessages)
    );

    let mut session = serde_json::to_value(search_session()).unwrap();
    let capability = crate::email::query::STALWART_CAPABILITY;
    session["capabilities"][capability] = serde_json::json!({});
    let session = serde_json::from_value(session).unwrap();
    let query = build(SearchDialect::of(&session)).unwrap();
    assert_eq!(query.additional_capabilities(), [capability]);
    assert_eq!(
        serde_json::to_value(query).unwrap()["filter"],
        serde_json::json!({
            "operator": "AND",
            "conditions": [
                {"sentAfter":"1970-01-01T00:00:09Z"},
                {"sentBefore":"1970-01-01T00:00:21Z"}
            ]
        })
    );
}

/// The dialect is read from the session's advertised capabilities.
#[test]
fn search_dialect_follows_the_cyrus_capability() {
    let session = |extra: serde_json::Value| -> crate::core::session::Session {
        let mut capabilities = serde_json::json!({"urn:ietf:params:jmap:core": {
            "maxSizeUpload": 50_000_000,
            "maxConcurrentUpload": 4,
            "maxSizeRequest": 10_000_000,
            "maxConcurrentRequests": 4,
            "maxCallsInRequest": 16,
            "maxObjectsInGet": 500,
            "maxObjectsInSet": 500,
            "collationAlgorithms": []
        }});
        if let serde_json::Value::Object(extra) = extra {
            capabilities.as_object_mut().unwrap().extend(extra);
        }
        serde_json::from_value(serde_json::json!({
            "capabilities": capabilities,
            "accounts": {},
            "primaryAccounts": {},
            "username": "u",
            "apiUrl": "https://example.test/api",
            "downloadUrl": "https://example.test/d/{accountId}/{blobId}/{name}?type={type}",
            "uploadUrl": "https://example.test/u/{accountId}",
            "eventSourceUrl": "https://example.test/e?types={types}&closeafter={closeafter}&ping={ping}",
            "state": "s",
        }))
        .expect("session parses")
    };
    assert!(
        SearchDialect::of(&session(serde_json::json!({
            "https://cyrusimap.org/ns/jmap/mail": {}
        })))
        .attachment_name
    );
    assert!(!SearchDialect::of(&session(serde_json::json!({}))).attachment_name);
}

/// Without a server extension JMAP has no attachment-name or attachment-type
/// condition, so the wire projection refuses those forms rather than sending
/// a `text` search over other fields (the search doors answer `Name` by
/// client verification instead; see `search_verify_tests.rs`). The old
/// full-text behaviour composes as
/// `Attachment(Any)` plus a raw leaf.
#[test]
fn attachment_search_maps_only_presence_and_the_raw_leaf_is_text() {
    use bifrost_types::{AccountErrorKind, AttachmentFilter, MediaTypePattern, RequestErrorKind};
    let filter_of = |filter: SearchFilter| {
        build_search_query(
            SearchRequest::filter(filter),
            false,
            0,
            10,
            SearchDialect::default(),
            AccountOperation::Search,
        )
        .map(|query| serde_json::to_value(&query).expect("serializes")["filter"].clone())
    };

    let composed = filter_of(SearchFilter::Or(vec![
        SearchFilter::And(vec![
            SearchFilter::Attachment(AttachmentFilter::Any),
            SearchFilter::ProviderQuery(" invoice ".into()),
        ]),
        SearchFilter::Subject("urgent".into()),
    ]))
    .expect("presence and raw text are supported");
    assert_eq!(
        composed,
        serde_json::json!({"operator": "OR", "conditions": [
            {"operator": "AND", "conditions": [
                {"hasAttachment": true},
                {"text": " invoice "},
            ]},
            {"subject": "urgent"},
        ]})
    );

    for refused in [
        AttachmentFilter::Name("invoice".into()),
        AttachmentFilter::MediaType(MediaTypePattern::parse("application/pdf").unwrap()),
    ] {
        let err = filter_of(SearchFilter::Not(Box::new(SearchFilter::Attachment(
            refused,
        ))))
        .expect_err("no JMAP condition");
        assert!(matches!(err.kind(), AccountErrorKind::Unsupported(_)));
    }

    for blank in [
        SearchFilter::ProviderQuery("  ".into()),
        SearchFilter::Attachment(AttachmentFilter::Name(" ".into())),
    ] {
        let err = filter_of(blank).expect_err("blank operand");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
    }
}

/// Scripted `Email/query` + `Email/get` server for the search routing
/// tests. Records every request so the account the query addressed and
/// the ids it carried can be asserted.
#[derive(Clone)]
struct SearchTransport {
    requests: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

impl SearchTransport {
    fn new() -> Self {
        Self {
            requests: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    fn calls(&self, method: &str) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .expect("requests")
            .iter()
            .filter(|call| call[0] == serde_json::json!(method))
            .map(|call| call[1].clone())
            .collect()
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for SearchTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        self.requests.lock().expect("requests").push(call.clone());
        let name = call[0].as_str().expect("method name").to_string();
        let call_id = call[2].as_str().expect("call id").to_string();
        let account_id = call[1]["accountId"].clone();
        let arguments = match name.as_str() {
            "Email/query" => serde_json::json!({
                "accountId": account_id,
                "queryState": "q-1",
                "canCalculateChanges": false,
                "position": call[1]["position"].clone(),
                // Three hits, one served per page: a page is short of
                // `total`, so the walk continues on `total`, not on the
                // page having come back full.
                "total": 3,
                "ids": ["M1"]
            }),
            "Email/get" => serde_json::json!({
                "accountId": account_id,
                "state": "s-1",
                "list": [{"id": "M1", "threadId": "T1"}],
                "notFound": []
            }),
            other => panic!("unexpected method {other}"),
        };
        Ok(bytes::Bytes::from(
            serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[name, arguments, call_id]]
            })
            .to_string(),
        ))
    }
}

fn search_session() -> crate::core::session::Session {
    serde_json::from_value(serde_json::json!({
        "capabilities": {
            "urn:ietf:params:jmap:core": {
                "maxSizeUpload": 1000,
                "maxConcurrentUpload": 2,
                "maxSizeRequest": 100_000,
                "maxConcurrentRequests": 4,
                "maxCallsInRequest": 8,
                "maxObjectsInGet": 256,
                "maxObjectsInSet": 256,
                "collationAlgorithms": []
            },
            "urn:ietf:params:jmap:mail": {}
        },
        "accounts": {
            "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
            "shared": {"name": "Shared", "isPersonal": false, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
        },
        "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .expect("session parses")
}

/// Primary handle, foreign routing table, and the scripted transport
/// backing both.
type SearchHandles = (
    MailAccount,
    Arc<HashMap<crate::core::id::AccountId, MailAccount>>,
    SearchTransport,
);

/// Primary handle plus one registered share (`shared`), over one
/// scripted transport.
fn search_handles() -> SearchHandles {
    let transport = SearchTransport::new();
    let client = crate::client::Client::with_transport(
        transport.clone(),
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let primary = crate::sync::registry::Slot::new(client.clone(), "primary");
    let mut foreign = HashMap::new();
    foreign.insert(
        "shared".into(),
        crate::sync::registry::Slot::new(client, "shared"),
    );
    (primary, Arc::new(foreign), transport)
}

fn in_container(id: ContainerId) -> SearchRequest {
    let mut request = SearchRequest::default();
    request.filter = Some(SearchFilter::In(id));
    request.limit = Some(1);
    request
}

/// The defect: a `SearchFilter::In` naming a shared mailbox sent the
/// owner-QUALIFIED id as `inMailbox` to the PRIMARY account, which
/// matches nothing, so the consumer got an empty page and no error.
/// The query must address the owner with the native mailbox id, and
/// the hits must come back in the foreign object namespace.
#[tokio::test]
async fn a_foreign_container_search_routes_to_its_owner_account() {
    let (primary, foreign, transport) = search_handles();
    let container = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-1").0);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        in_container(container),
    )
    .await
    .expect("search succeeds");

    let queries = transport.calls("Email/query");
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0]["accountId"], serde_json::json!("shared"));
    assert_eq!(
        queries[0]["filter"]["inMailbox"],
        serde_json::json!("mbx-1"),
        "the owner qualifier must be stripped from the wire filter"
    );
    assert_eq!(
        page.items,
        vec![ObjectId(super::super::foreign::encode_object(
            "shared", "M1"
        ))]
    );
}

/// The thread door projects query hits through `Email/get`. Both legs
/// must run against the owner, and the thread ids must be qualified:
/// a bare foreign thread id asserts primary ownership, and every
/// thread-keyed door would then act on an unrelated primary thread.
#[tokio::test]
async fn a_foreign_thread_search_qualifies_its_thread_ids() {
    let (primary, foreign, transport) = search_handles();
    let container = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-1").0);

    let page = search(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        in_container(container),
    )
    .await
    .expect("search succeeds");

    let gets = transport.calls("Email/get");
    assert_eq!(gets.len(), 1);
    assert_eq!(gets[0]["accountId"], serde_json::json!("shared"));
    assert_eq!(
        gets[0]["ids"],
        serde_json::json!(["M1"]),
        "the follow-up get sends native ids to the owner"
    );
    assert_eq!(
        page.page.items,
        vec![ThreadId(super::super::foreign::encode_object(
            "shared", "T1"
        ))]
    );
    assert!(page.unplaced.is_empty());
}

#[tokio::test]
async fn search_messages_retains_its_operation_on_local_filter_refusal() {
    let (primary, foreign, transport) = search_handles();
    let error = search_messages(
        Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        SearchRequest::filter(SearchFilter::Not(Box::new(SearchFilter::ProviderQuery(
            " ".into(),
        )))),
    )
    .await
    .expect_err("blank operands are malformed");
    assert_eq!(error.operation(), Some(AccountOperation::SearchMessages));
    assert!(transport.calls("Email/query").is_empty());
}

/// An `In` naming a share this session cannot reach must fail
/// honestly, before the wire. Falling back to the primary account is
/// the silent-empty-result defect in a different costume.
#[tokio::test]
async fn an_unregistered_foreign_container_search_is_refused() {
    let (primary, foreign, transport) = search_handles();
    let container = ContainerId(super::super::foreign::encode_foreign("ghost", "mbx-1").0);

    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        in_container(container),
    )
    .await
    .expect_err("an unreachable share is an error");

    // The folder has no usable route: a local not-found naming it, as at
    // every door, never an empty page from another account.
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Mailbox)
    );
    assert_eq!(
        error.scope(),
        Some(&ErrorScope::Mailbox {
            id: super::super::foreign::encode_foreign("ghost", "mbx-1")
                .0
                .into()
        })
    );
    assert!(
        transport.calls("Email/query").is_empty(),
        "nothing may reach the wire"
    );
}

/// A blank operand is refused on the tree as written, wherever it sits and
/// before routing can report a sibling first: an `Or` beside a valid leaf,
/// or a qualified folder whose mailbox part is blank under an owner this
/// session cannot reach.
#[tokio::test]
async fn a_blank_search_operand_is_refused_before_routing() {
    let blank_native = ContainerId(super::super::foreign::encode_foreign("ghost", "").0);
    let cases = [
        (
            SearchFilter::Or(vec![
                SearchFilter::From("ann@example.test".into()),
                SearchFilter::Subject(" ".into()),
            ]),
            "subject search needs a value",
        ),
        (
            SearchFilter::And(vec![
                SearchFilter::In(ContainerId(
                    super::super::foreign::encode_foreign("ghost", "mbx-1").0,
                )),
                SearchFilter::Not(Box::new(SearchFilter::To(String::new()))),
            ]),
            "recipient search needs a value",
        ),
        (
            SearchFilter::In(blank_native),
            "folder search needs a folder",
        ),
        (
            SearchFilter::In(ContainerId(" ".into())),
            "folder search needs a folder",
        ),
        (
            SearchFilter::Labeled(bifrost_types::LabelId("\t".into())),
            "label search needs a label",
        ),
        (
            SearchFilter::Body(String::new()),
            "body search needs a value",
        ),
        (
            SearchFilter::ProviderQuery(" ".into()),
            "provider query leaf is empty",
        ),
    ];
    for (filter, detail) in cases {
        for messages in [true, false] {
            let (primary, foreign, transport) = search_handles();
            let registry =
                std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign));
            let request = SearchRequest::filter(filter.clone());
            let error = if messages {
                search_messages(registry, request).await.map(drop)
            } else {
                search(registry, request).await.map(drop)
            }
            .expect_err("a blank operand is malformed");
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Request(
                        bifrost_types::RequestErrorKind::Malformed
                    )
                ),
                "{error:?}"
            );
            assert!(format!("{error:?}").contains(detail), "{detail}: {error:?}");
            assert!(transport.calls("Email/query").is_empty());
        }
    }
}

#[test]
fn a_blank_request_level_query_is_no_query() {
    let mut request = SearchRequest::default();
    request.provider_query = Some("  ".into());
    let query = build_search_query(
        request,
        false,
        0,
        10,
        SearchDialect::default(),
        AccountOperation::SearchMessages,
    )
    .expect("blank request-level query");
    assert!(serde_json::to_value(query).unwrap().get("filter").is_none());
    // A nonblank one goes verbatim, untrimmed.
    let mut request = SearchRequest::default();
    request.provider_query = Some(" q3 ".into());
    let query = build_search_query(
        request,
        false,
        0,
        10,
        SearchDialect::default(),
        AccountOperation::SearchMessages,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(query).unwrap()["filter"]["text"],
        " q3 "
    );
}

/// One `Email/query` carries one `accountId`. Two `In` filters naming
/// different owners is an error, not an implicit union and not a
/// silent pick of one of them.
#[tokio::test]
async fn a_mixed_owner_search_filter_is_refused() {
    let (primary, foreign, transport) = search_handles();
    let mut request = SearchRequest::default();
    request.filter = Some(SearchFilter::And(vec![
        SearchFilter::In(ContainerId(
            super::super::foreign::encode_foreign("shared", "mbx-1").0,
        )),
        SearchFilter::In(ContainerId(pq("mbx-1"))),
    ]));

    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        request,
    )
    .await
    .expect_err("a cross-account filter is an error");

    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert!(transport.calls("Email/query").is_empty());
}

/// A search page cursor is a bare position into ONE account's result
/// order. It must name that account so a page 2 cannot be paged
/// against another one - which would duplicate and skip silently.
#[tokio::test]
async fn a_foreign_search_cursor_resumes_on_the_same_account() {
    let (primary, foreign, transport) = search_handles();
    let container = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-1").0);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        in_container(container),
    )
    .await
    .expect("search succeeds");
    let cursor = page.next_cursor.expect("a full page has a next cursor");
    assert_eq!(
        search_cursor_parts(cursor.as_bytes(), Some("shared")),
        (1, "q-1".to_string()),
        "the cursor names the account it was minted against, \
             the position it resumes at, and the queryState it belongs to"
    );

    // The same cursor replayed with another search in the same account
    // (another mailbox, same owner, same queryState) restarts paging
    // instead of paging that search by this one's offsets.
    let other = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-2").0);
    let mut replayed = in_container(other);
    replayed.page_cursor = Some(cursor.clone());
    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        replayed,
    )
    .await
    .expect_err("a cursor may not cross searches");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert_eq!(transport.calls("Email/query").len(), 1);

    // Page 2 with the same filter resumes on the same account at the
    // decoded position.
    let container = ContainerId(super::super::foreign::encode_foreign("shared", "mbx-1").0);
    let mut resume = in_container(container);
    resume.page_cursor = Some(cursor.clone());
    search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        resume,
    )
    .await
    .expect("resume succeeds");
    let queries = transport.calls("Email/query");
    assert_eq!(queries.len(), 2);
    assert_eq!(queries[1]["accountId"], serde_json::json!("shared"));
    assert_eq!(queries[1]["position"], serde_json::json!(1));

    // The same cursor replayed with a primary-routing request is
    // refused rather than paging the primary account by the share's
    // offsets.
    let mut crossed = SearchRequest::default();
    crossed.limit = Some(1);
    crossed.page_cursor = Some(cursor);
    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        crossed,
    )
    .await
    .expect_err("a cursor may not cross accounts");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert_eq!(
        transport.calls("Email/query").len(),
        2,
        "the refused resume never reached the wire"
    );
}

/// The primary path names its account like any other: an `In` naming a
/// primary container addresses the primary account with the native
/// mailbox id, and the result ids and the cursor carry the primary's
/// accountId.
#[tokio::test]
async fn a_primary_container_search_names_the_primary_account() {
    let (primary, foreign, transport) = search_handles();

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        in_container(ContainerId(pq("mbx-1"))),
    )
    .await
    .expect("search succeeds");

    let queries = transport.calls("Email/query");
    assert_eq!(queries[0]["accountId"], serde_json::json!("primary"));
    assert_eq!(
        queries[0]["filter"]["inMailbox"],
        serde_json::json!("mbx-1")
    );
    assert_eq!(page.items, vec![ObjectId(pq("M1"))]);
    assert_eq!(
        search_cursor_parts(
            page.next_cursor.expect("a next cursor").as_bytes(),
            Some("primary")
        ),
        (1, "q-1".to_string())
    );
}

/// The position and `queryState` a search cursor carries for `owner`.
fn search_cursor_parts(cursor: &[u8], owner: Option<&str>) -> (u64, String) {
    let decoded =
        crate::sync::page_cursor::decode_search(Some(cursor), owner, AccountOperation::Search)
            .expect("a well-formed search cursor")
            .expect("a cursor was supplied");
    (decoded.position, decoded.query_state)
}

/// BITES the legacy refusal at the search door: an `In` naming no account
/// is refused by name before the wire, never searched in the primary.
#[tokio::test]
async fn an_unqualified_container_search_is_refused_before_the_wire() {
    let (primary, foreign, transport) = search_handles();
    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        in_container(ContainerId("mbx-1".to_string())),
    )
    .await
    .expect_err("an unqualified folder names no account");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Mailbox)
    );
    assert!(transport.calls("Email/query").is_empty());
}

/// A scripted `Email/query` server whose answers are given per call:
/// `(ids, total, queryState)`. Deliberately independent of
/// `SearchTransport`, whose single canned answer cannot express a
/// short page, an absent `total`, or a moving result set.
#[derive(Clone)]
struct PagingTransport {
    pages: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<serde_json::Value>>>,
    positions: std::sync::Arc<std::sync::Mutex<Vec<i64>>>,
    /// When set, every response echoes this `position` instead of the
    /// one the request asked for - the "server ignores `position`" shape.
    forced_position: Option<i64>,
}

impl PagingTransport {
    fn new(pages: Vec<(Vec<&'static str>, Option<usize>, &'static str)>) -> Self {
        let pages = pages
            .into_iter()
            .map(|(ids, total, query_state)| {
                serde_json::json!({
                    "ids": ids,
                    "total": total,
                    "queryState": query_state,
                })
            })
            .collect();
        Self {
            pages: std::sync::Arc::new(std::sync::Mutex::new(pages)),
            positions: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            forced_position: None,
        }
    }

    fn echoing(mut self, position: i64) -> Self {
        self.forced_position = Some(position);
        self
    }

    fn positions(&self) -> Vec<i64> {
        self.positions.lock().expect("positions").clone()
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for PagingTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        let name = call[0].as_str().expect("method name").to_string();
        assert_eq!(name, "Email/query", "these tests only page the query");
        let call_id = call[2].as_str().expect("call id").to_string();
        let position = call[1]["position"].as_i64().unwrap_or(0);
        self.positions.lock().expect("positions").push(position);
        let page = self
            .pages
            .lock()
            .expect("pages")
            .pop_front()
            .expect("an unscripted page was requested");
        let mut arguments = serde_json::json!({
            "accountId": call[1]["accountId"].clone(),
            "queryState": page["queryState"].clone(),
            "canCalculateChanges": false,
            "position": self.forced_position.unwrap_or(position),
            "ids": page["ids"].clone(),
        });
        if !page["total"].is_null() {
            arguments["total"] = page["total"].clone();
        }
        Ok(bytes::Bytes::from(
            serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[name, arguments, call_id]]
            })
            .to_string(),
        ))
    }
}

type PagingHandles = (
    MailAccount,
    Arc<HashMap<crate::core::id::AccountId, MailAccount>>,
    PagingTransport,
);

fn paging_handles(pages: Vec<(Vec<&'static str>, Option<usize>, &'static str)>) -> PagingHandles {
    handles_for(PagingTransport::new(pages))
}

fn handles_for(transport: PagingTransport) -> PagingHandles {
    let client = crate::client::Client::with_transport(
        transport.clone(),
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let primary = crate::sync::registry::Slot::new(client, "primary");
    (primary, Arc::new(HashMap::new()), transport)
}

fn search_with_limit(limit: u32) -> SearchRequest {
    let mut request = SearchRequest::default();
    request.limit = Some(limit);
    request
}

/// The defect: `next_cursor` was derived from "the page came back full",
/// so a page short of its `limit` ended the walk in Done-shaped silence -
/// the consumer sees a complete search missing most of its hits. `total`
/// is the authority on whether more remains.
///
/// Note the fixture is a NON-CONFORMING server, deliberately. RFC 8620
/// s5.5 does not permit an arbitrary short non-final page (`ids` runs to
/// the end of the results or to the effective limit), which is what a
/// wrong justification in three comments and the reference used to
/// claim. The rule survives the correction: fullness is still not a
/// completion test, because it would rest on a `limit` echo a server may
/// omit, and `total` costs nothing to prefer.
#[tokio::test]
async fn a_short_non_final_page_still_yields_a_next_cursor() {
    let (primary, foreign, _transport) = paging_handles(vec![(vec!["M1", "M2"], Some(9), "q-1")]);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        search_with_limit(5),
    )
    .await
    .expect("search succeeds");

    assert_eq!(page.items.len(), 2, "the server served a short page");
    assert_eq!(page.estimated_total, Some(9));
    assert_eq!(
        page.next_cursor
            .map(|c| search_cursor_parts(c.as_bytes(), Some("primary"))),
        Some((2, "q-1".to_string())),
        "seven hits remain, so the walk must continue"
    );
}

/// The mirror case: a page that came back FULL but exhausted `total`
/// is final, and must not hand back a cursor that would page past the
/// end of the result set.
#[tokio::test]
async fn a_full_final_page_ends_the_walk() {
    let (primary, foreign, _transport) = paging_handles(vec![(vec!["M1", "M2"], Some(2), "q-1")]);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        search_with_limit(2),
    )
    .await
    .expect("search succeeds");

    assert!(page.next_cursor.is_none(), "position + served == total");
}

/// With no `total` the walk continues until an EMPTY page. Page fullness
/// used to be the fallback here and it truncated: the FIRST short page
/// ended the search in Done-shaped silence - the same defect
/// `a_short_non_final_page_still_yields_a_next_cursor` pins for the
/// total-bearing case, surviving on the other branch. The honest argument
/// for continue-until-empty is that an absent `total` is not evidence of
/// completion while a conforming empty page is conclusive; it is NOT
/// "the RFC permits an arbitrary short non-final page", which is false.
///
/// The rule transfers from the anchored PIM walks to this positional
/// cursor because the successor position is the server's own echo plus
/// what it served, and `validate_search_page` refuses an echo that
/// disagrees with the request, so it advances by at least one per
/// nonempty page.
///
/// Bite check: with the fullness fallback restored, the second assertion
/// fails - page two is short, so the walk would stop with M4 unread.
#[tokio::test]
async fn a_server_that_omits_total_pages_until_an_empty_page() {
    let (primary, foreign, transport) = paging_handles(vec![
        (vec!["M1", "M2"], None, "q-1"),
        (vec!["M3"], None, "q-1"),
        (vec!["M4"], None, "q-1"),
        (vec![], None, "q-1"),
    ]);

    let mut seen: Vec<String> = Vec::new();
    let mut cursor = None;
    for _ in 0..4 {
        let mut request = search_with_limit(2);
        request.page_cursor = cursor;
        let page = search_messages(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test(
                primary.clone(),
                Arc::clone(&foreign),
            )),
            request,
        )
        .await
        .expect("search succeeds");
        seen.extend(page.items.iter().map(|id| id.0.clone()));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }

    assert_eq!(seen, vec![pq("M1"), pq("M2"), pq("M3"), pq("M4")]);
    assert!(cursor.is_none(), "the empty page is what ends it");
    assert_eq!(transport.positions(), vec![0, 2, 3, 4]);
}

/// The defect: page 2 was taken from whatever order the server had at
/// the time, with no check that it was the order page 1's position
/// indexed. One delivered message reorders `receivedAt desc` and the
/// window slides, silently duplicating one hit and dropping another.
/// A moved `queryState` must be refused, as a concurrency conflict the
/// caller resolves by searching again - never as terminal.
#[tokio::test]
async fn a_moved_query_state_refuses_the_next_page() {
    let (primary, foreign, _transport) = paging_handles(vec![
        (vec!["M1", "M2"], Some(9), "q-1"),
        (vec!["M2", "M3"], Some(10), "q-2"),
    ]);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        search_with_limit(2),
    )
    .await
    .expect("search succeeds");
    let mut resume = search_with_limit(2);
    resume.page_cursor = Some(page.next_cursor.expect("more remains"));

    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        resume,
    )
    .await
    .expect_err("a reordered result set must not be paged");

    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::ConcurrencyConflict
    );
    assert!(
        !error.recovery().is_terminal(),
        "ordinary mail delivery must not permanently kill search"
    );
}

/// An unmoved `queryState` is the normal case and must page through
/// without complaint, at the position the previous page ended on.
#[tokio::test]
async fn an_unmoved_query_state_pages_on() {
    let (primary, foreign, transport) = paging_handles(vec![
        (vec!["M1", "M2"], Some(4), "q-1"),
        (vec!["M3", "M4"], Some(4), "q-1"),
    ]);

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        search_with_limit(2),
    )
    .await
    .expect("search succeeds");
    let mut resume = search_with_limit(2);
    resume.page_cursor = Some(page.next_cursor.expect("more remains"));
    let second = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        resume,
    )
    .await
    .expect("resume succeeds");

    assert_eq!(transport.positions(), vec![0, 2]);
    assert_eq!(second.items, vec![ObjectId(pq("M3")), ObjectId(pq("M4"))]);
    assert!(second.next_cursor.is_none(), "total is exhausted");
}

/// BITES, at the envelope level. All four refusals in
/// `validate_search_page`, each stated as the smallest input that
/// separates it from the old behaviour.
///
/// Bite check per row, against the code this replaced (`served_from`
/// trusted verbatim, `next_position >= total` the only test):
///
/// - `2 + 2 > 3`: `4 >= 3` ended the walk and reported it complete.
/// - echo 0 for a page requested at 2: accepted silently, and since the
///   successor is `0 + 2 = 2` the walk re-requests position 2 forever.
///
/// The advance rule is a real backstop rather than a restatement: on the
/// "echo that ignores the request" row it catches the same envelope on
/// its own (`0 + 2 <= 2`), so removing EITHER rule leaves that row
/// refused. The echo rule is the strictly stronger of the two - the
/// "moved the window" row advances to 7 and only the echo rule sees it -
/// and it runs first, which is why the advance rule has no row of its own
/// that reaches it through `search_email_ids`. It is exercised here at
/// the function, and this doc says that rather than implying a coverage
/// it does not have.
#[test]
fn a_search_page_envelope_is_validated_before_it_can_end_the_walk() {
    let op = AccountOperation::Search;
    for (case, requested, served_from, served, total) in [
        ("served past the reported total", 0, 2, 2, Some(3)),
        ("served past a zero total", 0, 0, 1, Some(0)),
        ("an echo that ignores the request", 2, 0, 2, None),
        ("an echo that moved the window", 2, 5, 2, Some(50)),
    ] {
        let error =
            validate_search_page(requested, served_from, served, total, op).expect_err(case);
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation
                )
            ),
            "{case} must be a ProviderContractViolation, got {:?}",
            error.kind()
        );
    }

    // An EMPTY page is exempt from all three content rules: it carries no
    // first id for `position` to index and it terminates the walk anyway.
    // Refusing it here would turn every ordinary end-of-list into an
    // error.
    assert_eq!(
        validate_search_page(4, 4, 0, None, op).expect("an empty page is a legitimate ending"),
        4
    );
    assert_eq!(
        validate_search_page(4, 99, 0, Some(4), op).expect("so is an empty page past the end"),
        99
    );

    // The controls: conforming envelopes still produce a successor.
    assert_eq!(
        validate_search_page(0, 0, 2, Some(9), op).expect("valid first page"),
        2
    );
    assert_eq!(
        validate_search_page(2, 2, 2, Some(4), op).expect("valid continuation"),
        4
    );
    assert_eq!(
        validate_search_page(2, 2, 1, None, op).expect("valid, total-less continuation"),
        3
    );
}

/// BITES end to end, and covers the case `reference/jmap/paging.md`
/// "Envelope validation" names detectable: a server that omits `total` and IGNORES
/// `position` re-serves its first page forever, and the walk never
/// terminates.
///
/// It is detectable because the `queryState` is pinned. This server
/// answers `q-1` on both pages, so by its own account the result list is
/// one stable finite list - and a stable finite list cannot answer a
/// request for position 2 with the rows that live at position 0.
///
/// Bite check: with the echo rule removed the advance rule still refuses
/// this page (`0 + 2` does not pass 2); with BOTH removed, page two
/// mints `2:2:q-1` again and the caller loops on the same two ids
/// forever, which is precisely the behaviour the reference used to
/// document as unavoidable.
#[tokio::test]
async fn a_server_that_ignores_position_cannot_page_forever() {
    let (primary, foreign, transport) = handles_for(
        PagingTransport::new(vec![
            (vec!["M1", "M2"], None, "q-1"),
            (vec!["M1", "M2"], None, "q-1"),
        ])
        .echoing(0),
    );

    let page = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(
            primary.clone(),
            Arc::clone(&foreign),
        )),
        search_with_limit(2),
    )
    .await
    .expect("first page succeeds");
    let mut resume = search_with_limit(2);
    resume.page_cursor = Some(page.next_cursor.expect("more may remain"));

    let error = search_messages(
        std::sync::Arc::new(crate::sync::registry::Registry::from_test(primary, foreign)),
        resume,
    )
    .await
    .expect_err("a re-served page must not extend the walk");
    assert!(
        matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        ),
        "got {:?}",
        error.kind()
    );
    assert_eq!(
        transport.positions(),
        vec![0, 2],
        "the walk did ask for the second page"
    );
}

/// The cursor codec: version, position and an opaque `queryState`
/// round-trip, on the primary account and on a share alike. The state
/// is the payload TAIL, so a state containing the field separator
/// survives verbatim.
#[test]
fn the_search_cursor_round_trips_position_state_and_owner() {
    for owner in [None, Some("shared")] {
        for state in ["q-1", "a:b:c", ""] {
            let encoded = encode_position(42, state, "c0ffee", owner);
            let decoded = decode_position(Some(&encoded), owner, AccountOperation::Search)
                .expect("round-trips");
            assert_eq!(decoded.position, 42);
            assert_eq!(decoded.query_state.as_deref(), Some(state));
            assert_eq!(decoded.criteria.as_deref(), Some("c0ffee"));
        }
    }
}

#[test]
fn search_cursors_have_a_distinct_tag_and_refuse_the_shared_old_tag() {
    for owner in [None, Some("shared")] {
        let encoded = encode_position(42, "q:1", "c0ffee", owner);
        assert_eq!(
            encoded,
            qualify(owner, "search-4:c0ffee:42:q:1".to_string()).into_bytes()
        );
        for payload in ["2:42:q:1", "2:[\"c2\",\"q1\"]", "search-3:42:q:1"] {
            let foreign_or_primary = qualify(owner, payload.to_string()).into_bytes();
            let error = decode_position(Some(&foreign_or_primary), owner, AccountOperation::Search)
                .expect_err("a cursor with the anchored codec's tag must be refused");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            );
        }
    }
}

/// A v1 cursor (a bare integer position, no `queryState`) is REFUSED,
/// not silently upgraded: continuing it is exactly the unpinned paging
/// the version bump exists to stop.
#[test]
fn a_v1_search_cursor_is_refused_as_invalid_argument() {
    let error = decode_position(Some(b"7"), None, AccountOperation::Search)
        .expect_err("a v1 cursor must not resume");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    );

    let foreign = super::super::foreign::encode_object("shared", "7").into_bytes();
    let error = decode_position(Some(&foreign), Some("shared"), AccountOperation::Search)
        .expect_err("a foreign v1 cursor must not resume either");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    );
}

/// The owner qualification that landed with the account-mismatch fix
/// still binds: a v2 cursor minted on a share is refused against the
/// primary account, before the wire.
#[test]
fn a_v2_cursor_still_refuses_to_cross_accounts() {
    let cursor = encode_position(3, "q-1", "c0ffee", Some("shared"));
    let error = decode_position(Some(&cursor), Some("primary"), AccountOperation::Search)
        .expect_err("a cursor may not cross accounts");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    );
    // A primary cursor minted before cursors named their account is
    // refused too: it could page whichever account is primary now.
    let legacy = encode_position(3, "q-1", "c0ffee", None);
    decode_position(Some(&legacy), Some("primary"), AccountOperation::Search)
        .expect_err("an unbound cursor may not resume");
}

// A foreign-account hydration must come back in the SAME id namespace
// the foreign inventory minted, or the consumer's follow-up blob read
// and container join both address the primary account.
#[test]
fn rebase_foreign_requalifies_message_memberships_and_blob_ids() {
    let mut id = ObjectId("M1".to_string());
    let mut thread_id = ThreadId("T1".to_string());
    let mut memberships = vec![MembershipScope::Mailbox(MailboxId("inbox".to_string()))];
    let mut attachments = vec![
        MessageAttachment {
            filename: None,
            content_type: None,
            content_id: None,
            inline: false,
            size: None,
            source: AttachmentSource::Blob(BlobHandle {
                id: BlobId("B1".to_string()),
                size: None,
                content_type: None,
                digest: None,
                capabilities: BlobCapabilities {
                    supports_range: false,
                    supports_parallel: false,
                    digest_available_pre_download: false,
                    encoding: BlobEncoding::Raw8Bit,
                },
            }),
            truncated: false,
        },
        MessageAttachment {
            filename: None,
            content_type: None,
            content_id: None,
            inline: false,
            size: Some(6),
            source: AttachmentSource::Inline(Bytes::from_static(b"inline")),
            truncated: false,
        },
    ];

    let registry = crate::sync::registry::test_registry(
        "primary",
        &[bifrost_types::CursorScope::Folder(
            super::super::foreign::encode_foreign_account("acct-9"),
        )],
    );
    qualify_message_ids(
        &mut id,
        Some(&mut thread_id),
        &mut memberships,
        &mut attachments,
        registry.shared_slot("acct-9").expect("share"),
    );

    // Object ids (message, blob) ride the OBJECT namespace, which
    // `open_blob` / `get_stream` decode.
    assert_eq!(id.0, super::super::foreign::encode_object("acct-9", "M1"));
    // The thread id rides the same namespace: it is what the consumer
    // hands to `thread_hydrate` and `MutationTarget::Thread`, and both
    // expand it through an accountId-scoped `Thread/get`.
    assert_eq!(
        thread_id.0,
        super::super::foreign::encode_object("acct-9", "T1")
    );
    assert_eq!(
        match &attachments[0].source {
            AttachmentSource::Blob(blob) => blob.id.0.as_str(),
            _ => panic!("blob attachment must stay blob-backed"),
        },
        super::super::foreign::encode_object("acct-9", "B1")
    );
    assert!(matches!(
        &attachments[1].source,
        AttachmentSource::Inline(bytes) if bytes == &Bytes::from_static(b"inline")
    ));
    // Foreign placement uses inventory's qualified folders and owner tag,
    // keeping the container join and shared-mailbox attribution intact.
    assert_eq!(
        memberships,
        vec![
            MembershipScope::Folder(super::super::foreign::encode_foreign("acct-9", "inbox")),
            MembershipScope::Owner(PrincipalId("acct-9".to_string())),
        ]
    );
}

#[test]
fn attachment_without_a_size_keeps_the_blob_and_reports_it_unknown() {
    let part: EmailBodyPart =
        serde_json::from_value(serde_json::json!({"blobId": "blob-1", "type": "image/png"}))
            .expect("attachment body part deserializes");
    let attachment = attachment_from_part(&part).expect("blob-backed attachment");
    assert_eq!(attachment.size, None);
    assert!(matches!(
        attachment.source,
        AttachmentSource::Blob(BlobHandle { size: None, .. })
    ));
}

#[test]
fn attachment_from_part_fills_cid_and_disposition() {
    let part: EmailBodyPart = serde_json::from_value(serde_json::json!({
        "blobId": "blob-1",
        "size": 42,
        "name": "logo.png",
        "type": "image/png",
        "cid": "logo@example.test",
        "disposition": "inline"
    }))
    .expect("attachment body part deserializes");

    let attachment = attachment_from_part(&part).expect("blob-backed attachment");
    assert_eq!(attachment.filename.as_deref(), Some("logo.png"));
    assert_eq!(attachment.content_type.as_deref(), Some("image/png"));
    assert_eq!(attachment.content_id.as_deref(), Some("logo@example.test"));
    assert!(attachment.inline);
    assert_eq!(attachment.size, Some(42));
    assert!(!attachment.truncated);
    assert!(matches!(
        attachment.source,
        AttachmentSource::Blob(BlobHandle { id, size: Some(42), content_type: Some(content_type), .. })
            if id.0 == "blob-1" && content_type == "image/png"
    ));

    let requested = body_properties();
    assert!(requested.contains(&BodyProperty::Cid));
    assert!(requested.contains(&BodyProperty::Disposition));
}

/// The routing decision behind every thread-keyed door.
///
/// A qualified id names the account that must expand it, the primary
/// included. An unqualified id, or one naming a share that has gone away,
/// resolves to NO account: it is never stripped into a native id some
/// other account could resolve.
#[test]
fn a_thread_id_declares_the_account_that_must_expand_it() {
    let scope =
        bifrost_types::CursorScope::Folder(super::super::foreign::encode_foreign_account("shared"));
    let registry = crate::sync::registry::test_registry("primary", &[scope]);

    let foreign = ThreadId(super::super::foreign::encode_object("shared", "T9"));
    assert_eq!(
        registry.object(&foreign.0).map(|slot| slot.id_str()),
        Some("shared")
    );
    let own = ThreadId(super::super::foreign::encode_object("primary", "T9"));
    assert_eq!(
        registry.object(&own.0).map(|slot| slot.id_str()),
        Some("primary")
    );
    assert!(registry.object("T9").is_none());
    let departed = ThreadId(super::super::foreign::encode_object("revoked", "T9"));
    assert!(registry.object(&departed.0).is_none());
}

/// The qualification round-trip a thread-keyed door performs: qualify
/// at the projection site, decode at the door, and the wire id is the
/// native id the owning account issued.
#[test]
fn a_qualified_thread_id_round_trips_to_its_native_wire_form() {
    let qualified = super::super::foreign::encode_object("shared", "T9");
    let registry = crate::sync::registry::test_registry(
        "primary",
        &[bifrost_types::CursorScope::Folder(
            super::super::foreign::encode_foreign_account("shared"),
        )],
    );
    let slot = registry.object(&qualified).expect("held share");
    assert_eq!(slot.wire(&qualified), "T9");
    // Byte-stable: re-qualifying the decoded native id reproduces it.
    assert_eq!(
        super::super::foreign::encode_object("shared", slot.wire(&qualified)),
        qualified
    );
    // The primary's own thread id strips on the primary route alike.
    let own = super::super::foreign::encode_object("primary", "T9");
    assert_eq!(registry.primary.wire(&own), "T9");
}

/// A thread target answers the cross-account question the same way a
/// message target does. Before this, threads asserted primary
/// ownership unconditionally, so a foreign thread paired with a bare
/// primary container passed the guard.
#[test]
fn a_thread_target_and_its_container_must_name_the_same_account() {
    let foreign_thread = MutationTarget::Thread(ThreadId(super::super::foreign::encode_object(
        "shared", "T9",
    )));
    let foreign_container = ContainerId(super::super::foreign::encode_foreign("shared", "inbox").0);
    let primary_container = ContainerId(pq("inbox"));

    assert!(
        cross_account_container(
            &foreign_thread,
            &foreign_container,
            AccountOperation::BulkMove
        )
        .is_ok()
    );
    let err = cross_account_container(
        &foreign_thread,
        &primary_container,
        AccountOperation::BulkMove,
    )
    .expect_err("a foreign thread cannot be filed into a primary mailbox id");
    assert_eq!(
        err.kind(),
        &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    );

    // The mirror case: a primary thread and a foreign container.
    let primary_thread = MutationTarget::Thread(ThreadId(pq("T9")));
    assert!(
        cross_account_container(
            &primary_thread,
            &primary_container,
            AccountOperation::BulkMove
        )
        .is_ok()
    );
    assert!(
        cross_account_container(
            &primary_thread,
            &foreign_container,
            AccountOperation::BulkMove
        )
        .is_err()
    );
    // A container naming no account is not found, not another account's.
    let err = cross_account_container(
        &primary_thread,
        &ContainerId("inbox".to_string()),
        AccountOperation::BulkMove,
    )
    .expect_err("an unqualified container names no account");
    assert_eq!(
        err.kind(),
        &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Mailbox)
    );
}

// A primary id names the primary account and strips to its native form.
#[test]
fn primary_hydration_ids_name_the_primary_account() {
    let route = super::super::hydrate::route_for_id(
        &ObjectId(pq("M1")),
        &crate::sync::registry::test_registry("primary", &[]),
    );
    assert_eq!(route, super::super::hydrate::HydrationRoute::Primary);
    assert_eq!(super::super::foreign::native_object(&pq("M1")), "M1");
}

fn full_rights() -> serde_json::Value {
    serde_json::json!({
        "mayReadItems": true,
        "mayAddItems": true,
        "mayRemoveItems": true,
        "maySetSeen": true,
        "maySetKeywords": true,
        "mayCreateChild": true,
        "mayRename": true,
        "mayDelete": true,
        "maySubmit": true,
    })
}

#[test]
fn foreign_mailbox_projects_as_shared_namespaced_container() {
    let container = container_from_mailbox(
        mailbox_json("mbx-12", Some("mbx-1"), full_rights()),
        "acct-9",
        true,
        Some("owner@example.test"),
    )
    .expect("container");

    assert_eq!(container.namespace, ContainerNamespace::Shared);
    assert_eq!(container.owner_email.as_deref(), Some("owner@example.test"));
    assert_eq!(
        container.owner,
        Some(bifrost_types::PrincipalId("acct-9".to_string()))
    );
    // `native_id` is the per-account namespaced form (what the cursor
    // scope keys on); `owner_local_id` is the bare mailbox id.
    assert_eq!(
        container.native_id(),
        super::super::foreign::encode_foreign("acct-9", "mbx-12").0
    );
    assert_eq!(container.owner_local_id.as_deref(), Some("mbx-12"));
    // The parent is re-encoded in the same namespace, so a foreign child
    // never points at a same-id primary mailbox.
    assert_eq!(
        container.parent,
        Some(ContainerId(
            super::super::foreign::encode_foreign("acct-9", "mbx-1").0
        ))
    );
    // JMAP rights still project (they already did) and JMAP folders
    // carry no content class.
    assert_eq!(
        container.rights.as_ref().and_then(|r| r.may_submit),
        Some(true)
    );
    assert!(container.content_class.is_none());
}

/// The container's `native_id` must be byte-identical to the
/// `MembershipScope::Folder` qualification the foreign inventory and
/// hydration stamp on the same mailbox - that identity is the join
/// key between a message's membership and its container. (The
/// share's SYNC scope is coarser: one account-level `Folder` scope
/// per account, pinned in `factory.rs`.)
#[test]
fn foreign_container_native_id_matches_qualified_membership() {
    let container = container_from_mailbox(
        mailbox_json("mbx-12", None, full_rights()),
        "acct-9",
        true,
        None,
    )
    .expect("container");
    let mut memberships = vec![bifrost_types::MembershipScope::Mailbox(
        bifrost_types::MailboxId("mbx-12".to_string()),
    )];
    super::super::inventory::qualify_memberships(&mut memberships, "acct-9", true);
    assert!(
        memberships.contains(&bifrost_types::MembershipScope::Folder(
            bifrost_types::FolderId(container.native_id().to_string())
        )),
        "container {:?} does not join the qualified memberships {memberships:?}",
        container.native_id()
    );
}

/// A primary mailbox stays personal but names its account like any other:
/// its id and parent are byte-equal to the memberships inventory stamps on
/// the primary's messages.
#[test]
fn primary_mailbox_stays_personal_and_names_its_account() {
    let container = container_from_mailbox(
        mailbox_json("mbx-12", Some("mbx-1"), full_rights()),
        "primary",
        false,
        None,
    )
    .expect("container");
    assert_eq!(container.namespace, ContainerNamespace::Personal);
    assert!(container.owner.is_none());
    assert!(container.owner_email.is_none());
    assert!(container.owner_local_id.is_none());
    let q = |native| super::super::foreign::encode_foreign("primary", native).0;
    assert_eq!(container.native_id(), q("mbx-12"));
    assert_eq!(container.parent, Some(ContainerId(q("mbx-1"))));
    let mut memberships = vec![bifrost_types::MembershipScope::Mailbox(
        bifrost_types::MailboxId("mbx-12".to_string()),
    )];
    super::super::inventory::qualify_memberships(&mut memberships, "primary", false);
    assert_eq!(
        memberships,
        vec![bifrost_types::MembershipScope::Mailbox(
            bifrost_types::MailboxId(container.native_id().to_string())
        )]
    );
}

// -- owner-email resolution (the two-level RFC 9670 gate) ------------

#[test]
fn owner_email_plan_prefers_principal_over_name() {
    // A present principal id always routes through `Principal/get`
    // first, even when the account name looks like an address.
    assert_eq!(
        owner_email_plan(Some("p-1"), "shared@example.test"),
        OwnerEmailPlan::FromPrincipal {
            principal_id: "p-1".to_string(),
            name_fallback: Some("shared@example.test".to_string()),
        }
    );
    assert_eq!(
        owner_email_plan(None, "shared@example.test"),
        OwnerEmailPlan::FromName("shared@example.test".to_string())
    );
    assert_eq!(
        owner_email_plan(None, "Shared Mailbox"),
        OwnerEmailPlan::Skip
    );
}

#[test]
fn unresolvable_principal_degrades_to_the_name_instead_of_blanking() {
    // A principal the server answers for and does not know leaves
    // nothing authoritative, so the plan carries the parsed session
    // name to degrade to. (Only `PrincipalEmail::Absent` actually
    // consumes it; a failed lookup does not.)
    let plan = owner_email_plan(Some("p-unreadable"), "shared@example.test");
    let OwnerEmailPlan::FromPrincipal { name_fallback, .. } = plan else {
        panic!("a present principal id must plan a principal lookup");
    };
    assert_eq!(name_fallback.as_deref(), Some("shared@example.test"));
}

#[test]
fn account_name_must_parse_as_an_address_not_merely_contain_an_at() {
    // RFC 8620 Account.name is a user-facing label. Sniffing for
    // '@' stored display-name forms wholesale as owner addresses.
    assert_eq!(
        account_name_as_address("shared@example.test").as_deref(),
        Some("shared@example.test")
    );
    assert_eq!(
        account_name_as_address("  shared@example.test  ").as_deref(),
        Some("shared@example.test"),
        "surrounding whitespace is trimmed, not a rejection"
    );

    for rejected in [
        "Support <support@example.com>",
        "Shared Mailbox",
        "Ada Lovelace ada@example.test",
        "@example.test",
        "ada@",
        "ada@@example.test",
        "ada@localhost",
        "ada@.example.test",
        "ada@example.",
        "\"quoted\"@example.test",
        "a@b.test, c@d.test",
        "",
        "   ",
    ] {
        assert_eq!(
            account_name_as_address(rejected),
            None,
            "{rejected:?} must not be treated as an owner address"
        );
    }
}

#[test]
fn a_display_name_account_never_becomes_a_fallback() {
    // The plan for an account whose name is a display string must
    // carry no fallback at all, so a completed-but-empty lookup
    // resolves to nothing rather than to a label.
    assert_eq!(
        owner_email_plan(Some("p-1"), "Support <support@example.com>"),
        OwnerEmailPlan::FromPrincipal {
            principal_id: "p-1".to_string(),
            name_fallback: None,
        }
    );
    assert_eq!(
        owner_email_plan(None, "Support <support@example.com>"),
        OwnerEmailPlan::Skip
    );
}

#[test]
fn only_a_completed_lookup_permits_the_name_fallback() {
    // The rule the resolver applies, stated directly: `Absent`
    // (the server answered, no address) may degrade to the parsed
    // name; `Unavailable` (no answer) must not, or a transient
    // failure overwrites real ownership with a guess.
    let fallback = || Some("shared@example.test".to_string());
    assert_eq!(
        owner_email_from_lookup(
            PrincipalEmail::Resolved("owner@example.test".into()),
            fallback()
        )
        .as_deref(),
        Some("owner@example.test"),
        "an authoritative answer always wins over the name"
    );
    assert_eq!(
        owner_email_from_lookup(PrincipalEmail::Absent, fallback()).as_deref(),
        Some("shared@example.test"),
        "a completed lookup with no address may degrade to the name"
    );
    assert_eq!(
        owner_email_from_lookup(PrincipalEmail::Unavailable, fallback()),
        None,
        "a failed lookup must not be papered over with the account name"
    );
    assert_eq!(
        owner_email_from_lookup(PrincipalEmail::Absent, None),
        None,
        "and with no parseable name there is nothing to degrade to"
    );
}

#[test]
fn unresolvable_principal_without_an_address_name_has_nothing_to_fall_back_to() {
    // A non-address name is not an email and must never be guessed
    // into one; the fallback stays empty and the account resolves to
    // no owner email at all.
    assert_eq!(
        owner_email_plan(Some("p-unreadable"), "Shared Mailbox"),
        OwnerEmailPlan::FromPrincipal {
            principal_id: "p-unreadable".to_string(),
            name_fallback: None,
        }
    );
}

fn gate_session(with_principals_capability: bool) -> crate::core::session::Session {
    let mut capabilities = serde_json::json!({
        "urn:ietf:params:jmap:core": {
            "maxSizeUpload": 50000000,
            "maxConcurrentUpload": 4,
            "maxSizeRequest": 10000000,
            "maxConcurrentRequests": 4,
            "maxCallsInRequest": 16,
            "maxObjectsInGet": 500,
            "maxObjectsInSet": 500,
            "collationAlgorithms": []
        },
    });
    if with_principals_capability {
        capabilities["urn:ietf:params:jmap:principals"] = serde_json::json!({});
    }
    serde_json::from_value(serde_json::json!({
        "capabilities": capabilities,
        "accounts": {
            "acct-owner": {
                "name": "Shared Mailbox",
                "isPersonal": false,
                "isReadOnly": false,
                "accountCapabilities": {
                    "urn:ietf:params:jmap:principals:owner": {
                        "accountIdForPrincipal": "acct-principals",
                        "principalId": "p-owner"
                    }
                }
            },
            "acct-name": {
                "name": "shared@example.test",
                "isPersonal": false,
                "isReadOnly": false,
                "accountCapabilities": {}
            },
            "acct-plain": {
                "name": "Shared Mailbox",
                "isPersonal": false,
                "isReadOnly": false,
                "accountCapabilities": {}
            }
        },
        "primaryAccounts": {},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/",
        "downloadUrl": "https://example.test/jmap/download/{accountId}/{blobId}/{name}",
        "uploadUrl": "https://example.test/jmap/upload/{accountId}/",
        "eventSourceUrl": "https://example.test/jmap/es/",
        "state": "s1"
    }))
    .expect("gate session deserializes")
}

#[test]
fn session_without_principals_capability_plans_nothing() {
    // Level ONE of the gate: no session principals capability means no
    // resolution at all - INCLUDING the name fallback. Resolving from
    // the account name here would populate emails where the legacy
    // behavior left them NULL.
    let session = gate_session(false);
    let acct_owner = "acct-owner".to_string();
    let acct_name = "acct-name".to_string();
    let ids = vec![&acct_owner, &acct_name];
    assert!(owner_email_plans(&session, &ids).is_empty());
}

#[test]
fn session_with_principals_capability_plans_per_account() {
    let session = gate_session(true);
    let acct_owner = "acct-owner".to_string();
    let acct_name = "acct-name".to_string();
    let acct_plain = "acct-plain".to_string();
    let acct_unknown = "acct-unknown".to_string();
    let ids = vec![&acct_owner, &acct_name, &acct_plain, &acct_unknown];
    let plans = owner_email_plans(&session, &ids);
    assert_eq!(
        plans,
        vec![
            (
                "acct-owner".to_string(),
                // "Shared Mailbox" is not address-shaped, so this
                // account has no name to degrade to.
                OwnerEmailPlan::FromPrincipal {
                    principal_id: "p-owner".to_string(),
                    name_fallback: None,
                }
            ),
            (
                "acct-name".to_string(),
                OwnerEmailPlan::FromName("shared@example.test".to_string())
            ),
            ("acct-plain".to_string(), OwnerEmailPlan::Skip),
            // `acct-unknown` is absent from the session and yields no
            // plan at all (fail-soft: absent, never an error).
        ]
    );
}

#[test]
fn importance_high_sets_keyword_others_clear() {
    // High -> set `$important`; Normal/Low -> clear it. One keyword op,
    // never an expand-into-two.
    assert!(importance_sets_important_keyword(Importance::High));
    assert!(!importance_sets_important_keyword(Importance::Normal));
    assert!(!importance_sets_important_keyword(Importance::Low));
}

fn sending_rows(rows: &[(&str, &str)]) -> IdentityListing {
    IdentityListing {
        rows: rows
            .iter()
            .map(|(id, email)| SendingIdentity {
                id: (*id).to_string(),
                name: Some(format!("name-{id}")),
                email: (*email).to_string(),
            })
            .collect(),
        unreadable: false,
    }
}

fn compose(
    rows: &IdentityListing,
    selected: Option<&str>,
    from: Option<&str>,
    rule: AuthorRule,
    hint: Option<&str>,
) -> Result<(String, String), &'static str> {
    resolve_compose_identity(
        rows,
        selected,
        from.map(bifrost_types::Address::bare),
        rule,
        hint.as_slice(),
    )
    .map(|(id, from)| (id.as_str().to_string(), from.address))
}

#[test]
fn covering_identity_covers_the_whole_author_list_before_ranking() {
    // The exact row for alice does not cover bob; the wildcard covers both.
    let rows = sending_rows(&[("a", "alice@example.test"), ("w", "*@example.test")]);
    let picked = covering_identity(&rows.rows, &["alice@example.test", "bob@example.test"]);
    assert_eq!(picked.map(|row| row.id.as_str()), Some("w"));
    // A bare `*` identity is a wildcard even for a literal-star author; a
    // quoted `"*"` identity is that literal mailbox and ranks exact.
    let rows = sending_rows(&[("w", "*@example.test")]);
    assert_eq!(
        identity_covers("*@example.test", "*@example.test"),
        Some(true)
    );
    let picked = covering_identity(&rows.rows, &["*@example.test"]);
    assert_eq!(picked.map(|row| row.id.as_str()), Some("w"));
    let rows = sending_rows(&[("a", "*@example.test"), ("z", "\"*\"@example.test")]);
    let picked = covering_identity(&rows.rows, &["*@example.test"]);
    assert_eq!(picked.map(|row| row.id.as_str()), Some("z"));
    // A single author prefers exact over wildcard, whatever the row order
    // and even when the wildcard has the lower id.
    let rows = sending_rows(&[("a", "*@EXAMPLE.test"), ("z", "alice@example.test")]);
    let picked = covering_identity(&rows.rows, &["alice@example.test"]);
    assert_eq!(picked.map(|row| row.id.as_str()), Some("z"));
    assert!(covering_identity(&rows.rows, &[]).is_none());
    assert!(covering_identity(&rows.rows, &["alice@other.test"]).is_none());
}

#[test]
fn a_quoted_local_part_is_the_same_mailbox_as_its_bare_spelling() {
    // RFC 5322 section 3.4.1: `"alias"@x` and `alias@x` are one local part.
    // bifrost-mime keeps the raw From as written, quotes included.
    assert_eq!(
        identity_covers("alias@example.test", "\"alias\"@example.test"),
        Some(false)
    );
    assert_eq!(
        identity_covers("\"alias\"@example.test", "alias@example.test"),
        Some(false)
    );
    // Case is still the receiving host's to judge, and a local part that is
    // not a whole quoted-string is no match for the unquoted one.
    assert_eq!(
        identity_covers("alias@example.test", "\"Alias\"@example.test"),
        None
    );
    assert_eq!(identity_covers("alias@example.test", "garbled"), None);
    let rows = sending_rows(&[("m", "me@example.test"), ("a", "alias@example.test")]);
    let authors = raw_authors(b"From: Alias <\"alias\"@example.test>\r\n\r\n").expect("from");
    assert_eq!(authors, vec!["\"alias\"@example.test".to_string()]);
    assert_eq!(
        resolve_fixed_author_identity(&rows, Some(&authors), None, &["me@example.test"])
            .map(crate::core::id::Id::into_string),
        Ok("a".to_string())
    );
}

#[test]
fn default_identity_never_guesses_by_order() {
    let rows = sending_rows(&[
        ("b", "billing@example.test"),
        ("m", "me@example.test"),
        ("w", "*@example.test"),
    ]);
    // A login address typed in another case still names its identity.
    assert_eq!(
        default_identity(&rows, &["ME@example.test"]).unwrap().id,
        "m"
    );
    // Two identities differing only in case: a hint spelled exactly as one
    // names it, a hint in a third spelling tells them apart no more.
    let cased = sending_rows(&[("u", "Sales@example.test"), ("l", "sales@example.test")]);
    assert_eq!(
        default_identity(&cased, &["sales@example.test"])
            .unwrap()
            .id,
        "l"
    );
    assert!(default_identity(&cased, &["SALES@example.test"]).is_err());
    // An exact mailbox match is not lost to a quoted spelling that only
    // folds to the same case.
    let quoted = sending_rows(&[
        ("u", "Sales@example.test"),
        ("q", "\"sales\"@example.test"),
        ("b", "billing@example.test"),
    ]);
    assert_eq!(
        default_identity(&quoted, &["Sales@example.test", "billing@example.test"])
            .unwrap()
            .id,
        "u"
    );
    // A later hint's exact mailbox beats an earlier hint's folded match.
    let folded = sending_rows(&[("q", "\"sales\"@example.test"), ("m", "me@example.test")]);
    assert_eq!(
        default_identity(&folded, &["Sales@example.test", "me@example.test"])
            .unwrap()
            .id,
        "m"
    );
    assert!(default_identity(&rows, &[]).is_err());
    assert!(default_identity(&rows, &["nobody@example.test"]).is_err());
    // A login address with no identity yields to the next discovered
    // address, the Principal's own.
    assert_eq!(
        default_identity(&rows, &["login@example.test", "me@example.test"])
            .unwrap()
            .id,
        "m"
    );
    // The one concrete identity of an account is its default.
    let rows = sending_rows(&[("w", "*@example.test"), ("s", "shared@example.test")]);
    assert_eq!(default_identity(&rows, &[]).unwrap().id, "s");
    // Two rows for the hinted address are ambiguous, not a lowest-id pick.
    let rows = sending_rows(&[("m1", "me@example.test"), ("m2", "me@example.test")]);
    assert!(default_identity(&rows, &["me@example.test"]).is_err());
    // Only a local part of exactly `*` is a wildcard.
    let rows = sending_rows(&[("o", "ops*alerts@example.test")]);
    assert_eq!(default_identity(&rows, &[]).unwrap().id, "o");
    // An unreadable row might be the user's own identity, so the remaining
    // alias is not provably the only one, and a hint naming the alias
    // proves nothing either: the unreadable row could carry the same address.
    let mut rows = sending_rows(&[("a", "alias@example.test")]);
    rows.unreadable = true;
    assert!(default_identity(&rows, &[]).is_err());
    assert!(default_identity(&rows, &["alias@example.test"]).is_err());
    // A hint that is not an address names nothing; the next one is tried.
    let rows = sending_rows(&[("b", "billing@example.test"), ("m", "me@example.test")]);
    assert_eq!(
        default_identity(&rows, &["opaque-login", "me@example.test"])
            .unwrap()
            .id,
        "m"
    );
}

#[test]
fn an_identity_row_without_one_addr_spec_is_unreadable() {
    let rows = identity_rows(serde_json::json!([
        {"id": "i0", "name": "Shared", "email": "shared@example.test"},
        {"id": "i1", "email": "garbled"},
        {"id": "i2", "email": "user@"},
        {"id": "i3", "email": "a..b@example.test"},
        {"id": "i4"},
        {"id": "", "email": "blank-id@example.test"},
        {"id": "i5", "email": "*@example.test"},
        {"id": "i6", "email": "\"quoted\"@example.test"},
    ]));
    let read = rows
        .iter()
        .map(|row| SendingIdentity::from_row(row).map(|row| row.id))
        .collect::<Vec<_>>();
    assert_eq!(
        read,
        vec![
            Some("i0".to_string()),
            None,
            None,
            None,
            None,
            None,
            Some("i5".to_string()),
            Some("i6".to_string()),
        ]
    );
    // An unaddressable email is never a wildcard: the old check read any
    // `@`-less email as one.
    let garbled = SendingIdentity {
        id: "g".into(),
        name: None,
        email: "garbled".into(),
    };
    assert_eq!(identity_covers(&garbled.email, "me@example.test"), None);
}

#[test]
fn sole_concrete_mailbox_names_one_mailbox_or_none() {
    let rows = sending_rows(&[("a", "Me@example.test"), ("b", "Me@EXAMPLE.test")]);
    assert_eq!(
        sole_concrete_mailbox(&rows).map(|address| address.address),
        Some("Me@example.test".to_string())
    );
    let rows = sending_rows(&[("a", "me@example.test"), ("w", "*@example.test")]);
    assert_eq!(
        sole_concrete_mailbox(&rows).map(|address| address.address),
        Some("me@example.test".to_string())
    );
    let rows = sending_rows(&[("a", "me@example.test"), ("b", "other@example.test")]);
    assert!(sole_concrete_mailbox(&rows).is_none());
    let mut rows = sending_rows(&[("a", "me@example.test")]);
    rows.unreadable = true;
    assert!(sole_concrete_mailbox(&rows).is_none());
    assert!(sole_concrete_mailbox(&sending_rows(&[("w", "*@example.test")])).is_none());
}

#[test]
fn personal_send_keeps_its_author_and_associates_the_covering_identity() {
    let rows = sending_rows(&[("m", "me@example.test"), ("a", "alias@example.test")]);
    let keep = AuthorRule::Keep;
    let hint = Some("me@example.test");
    assert_eq!(
        compose(&rows, None, Some("alias@example.test"), keep, hint),
        Ok(("a".into(), "alias@example.test".into()))
    );
    // Neither identity nor From: the default identity supplies both.
    assert_eq!(
        compose(&rows, None, None, keep, hint),
        Ok(("m".into(), "me@example.test".into()))
    );
    // An unlisted author is associated with the default and kept for the
    // server to judge.
    assert_eq!(
        compose(&rows, None, Some("unlisted@example.test"), keep, hint),
        Ok(("m".into(), "unlisted@example.test".into()))
    );
    // An explicit identity wins, and an explicit author stays on the wire.
    assert_eq!(
        compose(&rows, Some("a"), Some("me@example.test"), keep, hint),
        Ok(("a".into(), "me@example.test".into()))
    );
    assert_eq!(
        compose(&rows, Some("a"), None, keep, hint),
        Ok(("a".into(), "alias@example.test".into()))
    );
    assert_eq!(
        compose(&rows, Some("gone"), None, keep, hint),
        Err("the selected sending identity is not on this account")
    );
    // A selected identity that exists but whose row is unreadable says so.
    let unreadable = IdentityListing {
        rows: Vec::new(),
        unreadable: true,
    };
    assert_eq!(
        compose(&unreadable, Some("gone"), None, keep, hint),
        Err("the selected sending identity has no usable email address")
    );
    // A wildcard identity cannot invent an author.
    let rows = sending_rows(&[("w", "*@example.test")]);
    assert!(compose(&rows, Some("w"), None, keep, hint).is_err());
}

#[test]
fn on_behalf_of_keeps_the_consumer_author_and_picks_the_identity_covering_it() {
    // The shared mailbox holds two identities. The consumer's From selects
    // the covering one instead of whichever the server listed first.
    let rows = sending_rows(&[("s", "support@example.test"), ("b", "billing@example.test")]);
    let keep = AuthorRule::Keep;
    assert_eq!(
        compose(&rows, None, Some("billing@example.test"), keep, None),
        Ok(("b".into(), "billing@example.test".into()))
    );
    // No From and two identities: ambiguous, refused before any write.
    assert!(compose(&rows, None, None, keep, None).is_err());
    let rows = sending_rows(&[("s", "support@example.test")]);
    assert_eq!(
        compose(&rows, None, None, keep, None),
        Ok(("s".into(), "support@example.test".into()))
    );
    // An author the mailbox lists no identity for stays on the wire; the
    // server answers forbiddenFrom if it does not permit it.
    assert_eq!(
        compose(&rows, None, Some("author@example.test"), keep, None),
        Ok(("s".into(), "author@example.test".into()))
    );
}

#[test]
fn send_as_forces_the_mailbox_author_over_an_uncovered_from() {
    let force = AuthorRule::Force;
    let rows = sending_rows(&[("b", "billing@example.test")]);
    // `SendAs::As` overrides the caller's From (typically the user's own
    // address) with the mailbox.
    assert_eq!(
        compose(&rows, None, Some("me@example.test"), force, None),
        Ok(("b".into(), "billing@example.test".into()))
    );
    // A covered From selects among the mailbox's identities.
    let two = sending_rows(&[("b", "billing@example.test"), ("s", "support@example.test")]);
    assert_eq!(
        compose(&two, None, Some("support@example.test"), force, None),
        Ok(("s".into(), "support@example.test".into()))
    );
    assert!(compose(&two, None, Some("me@example.test"), force, None).is_err());
    assert_eq!(
        compose(&rows, None, None, force, None),
        Ok(("b".into(), "billing@example.test".into()))
    );
    // A selected concrete identity overrides the consumer address.
    assert_eq!(
        compose(&rows, Some("b"), Some("other@example.test"), force, None),
        Ok(("b".into(), "billing@example.test".into()))
    );
    // A wildcard never lets the caller's address through as the author:
    // the user's own address in the mailbox's domain is not the mailbox.
    let rows = sending_rows(&[("w", "*@example.test")]);
    assert!(compose(&rows, None, Some("me@example.test"), force, None).is_err());
    assert!(compose(&rows, Some("w"), Some("me@example.test"), force, None).is_err());
    let rows = sending_rows(&[("w", "*@example.test"), ("s", "support@example.test")]);
    assert_eq!(
        compose(&rows, None, Some("me@example.test"), force, None),
        Ok(("s".into(), "support@example.test".into()))
    );
    // A bare `*` identity is a wildcard even for a literal-star From, so a
    // wildcard with a lower id never hides the concrete `"*"` mailbox.
    let rows = sending_rows(&[
        ("a", "*@example.test"),
        ("z", "\"*\"@example.test"),
        ("y", "other@example.test"),
    ]);
    assert_eq!(
        compose(&rows, None, Some("*@example.test"), force, None),
        Ok(("z".into(), "\"*\"@example.test".into()))
    );
}

#[test]
fn fixed_author_identity_follows_a_completely_parsed_from() {
    let rows = sending_rows(&[("m", "me@example.test"), ("a", "alias@example.test")]);
    let authors = ["alias@example.test".to_string()];
    let hint = &["me@example.test"][..];
    assert_eq!(
        resolve_fixed_author_identity(&rows, Some(&authors), None, hint)
            .map(crate::core::id::Id::into_string),
        Ok("a".to_string())
    );
    assert_eq!(
        resolve_fixed_author_identity(&rows, None, None, hint)
            .map(crate::core::id::Id::into_string),
        Ok("m".to_string())
    );
    assert!(resolve_fixed_author_identity(&rows, None, None, &[]).is_err());
    // Two authors no identity covers together: the single Sender names the
    // transmitting mailbox.
    let authors = ["x@one.test".to_string(), "y@two.test".to_string()];
    assert_eq!(
        resolve_fixed_author_identity(&rows, Some(&authors), Some("alias@example.test"), &[])
            .map(crate::core::id::Id::into_string),
        Ok("a".to_string())
    );
}

fn identity_rows(json: serde_json::Value) -> Vec<crate::identity::Identity> {
    serde_json::from_value(json).expect("identity rows deserialize")
}

/// The authenticated user's address in the send tests: it matches the
/// stub's `identity-primary` row, so a personal send that names no identity
/// resolves that row as its default.
const TEST_SELF_ADDRESS: &str = "identity@example.test";

// Shadow the glob-imported send doors so every send test runs with the
// personal hint the account layer passes in production.
fn send_message(
    mail: SubmissionAccount,
    max_delayed_send: usize,
    foreign: Option<ForeignSubmission>,
    request: bifrost_types::SendRequest,
) -> bifrost_types::AccountFuture<Result<bifrost_types::SendReceipt, AccountError>> {
    let hints = if foreign.is_none() {
        vec![TEST_SELF_ADDRESS.to_string()]
    } else {
        Vec::new()
    };
    super::submission::send_message(mail, max_delayed_send, foreign, hints, request)
}

fn send_raw_message(
    mail: SubmissionAccount,
    raw: Bytes,
    save_to_sent: Option<bool>,
) -> bifrost_types::AccountFuture<Result<bifrost_types::SendReceipt, AccountError>> {
    super::submission::send_raw_message(
        mail,
        raw,
        save_to_sent,
        vec![TEST_SELF_ADDRESS.to_string()],
    )
}

fn raw_authors(raw: &[u8]) -> Option<Vec<String>> {
    raw_header_addresses(raw, "from")
}

#[test]
fn raw_authors_needs_a_complete_from() {
    assert_eq!(
        raw_header_addresses(
            b"From: a@one.test, b@two.test\nSender: d@x.test\n\n",
            "sender"
        ),
        Some(vec!["d@x.test".to_string()])
    );
    assert_eq!(
        raw_authors(
            b"From: A <a@example.test>, b@example.test\r\nSubject: x\r\n\r\nFrom: c@x.test"
        ),
        Some(vec![
            "a@example.test".to_string(),
            "b@example.test".to_string()
        ])
    );
    assert_eq!(raw_authors(b"Subject: x\n\nFrom: c@example.test"), None);
    // An LF message ends its headers at the first bare blank line, even
    // when the body later holds a CRLF blank line after a From-like line.
    assert_eq!(
        raw_authors(b"Subject: x\n\nFrom: c@example.test\r\n\r\nmore"),
        None
    );
    // One unparseable mailbox makes the whole list unknown, not a shorter
    // list that would rank a covering identity on partial evidence.
    assert_eq!(
        raw_authors(b"From: a@example.test, <not an address\r\n\r\nbody"),
        None
    );
    assert_eq!(raw_authors(b"raw message"), None);
}

/// In-process JMAP server for the send commit paths. It records each
/// method call and can refuse a submission, refuse an unsend, omit the
/// linked Email, or fail the post-send state probe.
#[derive(Clone)]
struct SendTransport {
    requests: Arc<std::sync::Mutex<Vec<Vec<serde_json::Value>>>>,
    submission_seen: Arc<std::sync::atomic::AtomicBool>,
    submission_reply: Option<&'static str>,
    cleanup_reply: Option<&'static str>,
    /// Guarded cleanup destroys still to be answered `stateMismatch`, as if
    /// another writer moved the Email state after the refused send.
    cleanup_mismatches: Arc<std::sync::atomic::AtomicUsize>,
    /// The `Email/changes` list (`updated` or `destroyed`) naming the
    /// created Email; `None` reports only an unrelated Email updated.
    cleanup_touched: Option<&'static str>,
    /// The writer behind a cleanup mismatch is a rival send: from then on
    /// the eligibility query finds its submission.
    cleanup_rival: bool,
    /// `Email/changes` from the create state answers a first page with
    /// `hasMoreChanges` that names only an unrelated Email.
    cleanup_paged: bool,
    /// The `limit` an `EmailSubmission/query` answer reports, if any.
    submission_query_limit: Option<usize>,
    fail_submission: bool,
    fail_cancel: bool,
    /// Answer a submission update with neither `updated` nor `notUpdated`.
    omit_cancel: bool,
    /// The SetError type a `fail_cancel` refusal carries.
    cancel_error: &'static str,
    /// The `emailId` a created submission echoes back, if any.
    submission_echo: Option<&'static str>,
    /// The ids an `EmailSubmission/query` matches.
    submission_query_ids: Vec<&'static str>,
    /// Guarded submission creates still to be answered `stateMismatch`, as
    /// if another writer moved the EmailSubmission state first.
    create_mismatches: Arc<std::sync::atomic::AtomicUsize>,
    /// Whether that other writer submitted this very draft: once a
    /// mismatch was served, the eligibility query finds its submission.
    mismatch_is_rival_send: bool,
    rival_sent: Arc<std::sync::atomic::AtomicBool>,
    fail_probe_after_submission: bool,
    missing_email: bool,
    draft_keywords: Option<serde_json::Value>,
    draft_from_fields: Vec<&'static str>,
    implicit_email_state: Option<&'static str>,
    /// How the implicit Email/set (emitted only while
    /// `implicit_email_state` is set) answers for the Email: `"applied"`,
    /// `"refused"` (`notUpdated` / `notDestroyed`), `"unanswered"` (the id
    /// omitted), `"notfound"` (`notUpdated` / `notDestroyed` with
    /// `notFound`) or `"method"` (a method-level `forbidden`).
    implicit_answer: &'static str,
    /// Answer a submission create with this HTTP status for the whole
    /// request.
    create_http_status: Option<u16>,
    /// Replace the `EmailSubmission/get` answer's `list` and `notFound`.
    submission_get: Option<(serde_json::Value, serde_json::Value)>,
    /// A concurrent writer that moves the submission state just before
    /// this client's first guarded cancel lands.
    race: Option<Arc<std::sync::Mutex<SubmissionRace>>>,
    /// Every uploaded body, byte for byte.
    uploads: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    /// Replace the `Identity/get` rows (every account, every read).
    identity_rows: Option<serde_json::Value>,
    /// The `maxObjectsInGet` an `ids: null` Identity/get is held to.
    identity_limit: Option<usize>,
    drop_mailbox_get: bool,
    /// Replace the `Identity/get` rows of one account, over `identity_rows`.
    identity_rows_for: HashMap<&'static str, serde_json::Value>,
    /// The raw `createdIds` JSON a request asking for the map is answered
    /// with.
    created_ids_reply: Option<&'static str>,
    /// Staging Emails a restamped send linked to the draft (`Email/query`).
    stagings: Vec<String>,
    /// Whether a submission names those staging Emails.
    staging_sent: bool,
    /// Serve every Email read asking for `messageId` as a verified held
    /// Email (`held_send`) with this Message-ID, in Drafts.
    held_message_id: Option<&'static str>,
    held_markers: Arc<std::sync::Mutex<HashMap<String, std::collections::HashSet<String>>>>,
    /// Serve every keyword read as a filed schedule's Email: in Sent,
    /// without `$draft` (`filed_send`).
    filed: bool,
    /// Report `total` on the default `EmailSubmission/query` answer.
    submission_query_total: bool,
    withdraw_reply: &'static str,
    claim_reply: &'static str,
    /// The `undoStatus` of every submission naming a held Email, answered
    /// to a single-status `EmailSubmission/query` (the sweep's reads).
    held_statuses: Vec<&'static str>,
    /// Guarded Email updates (a held restore) answered `stateMismatch`
    /// before one lands: unrelated mail moving the account's Email state.
    restore_mismatches: Arc<std::sync::atomic::AtomicUsize>,
}

/// The server-side submission the race double serves: its `undoStatus`
/// and EmailSubmission state, and what a concurrent writer leaves behind.
struct SubmissionRace {
    status: &'static str,
    state: &'static str,
    /// The status the concurrent writer leaves (`canceled` when another
    /// reschedule won, `pending` for unrelated submission traffic). Applied
    /// once, as the first guarded cancel arrives.
    concurrent: Option<&'static str>,
}

impl SendTransport {
    fn new(
        fail_submission: bool,
        fail_cancel: bool,
        fail_probe_after_submission: bool,
        missing_email: bool,
    ) -> Self {
        Self {
            requests: Arc::new(std::sync::Mutex::new(Vec::new())),
            submission_seen: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            submission_reply: None,
            cleanup_reply: None,
            cleanup_mismatches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            cleanup_touched: None,
            cleanup_rival: false,
            cleanup_paged: false,
            submission_query_limit: None,
            fail_submission,
            fail_cancel,
            omit_cancel: false,
            cancel_error: "cannotUnsend",
            submission_echo: None,
            submission_query_ids: Vec::new(),
            create_mismatches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            mismatch_is_rival_send: false,
            rival_sent: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fail_probe_after_submission,
            missing_email,
            draft_keywords: Some(serde_json::json!({"$DrAfT": true})),
            draft_from_fields: vec![" identity@example.test"],
            implicit_email_state: None,
            implicit_answer: "applied",
            create_http_status: None,
            submission_get: None,
            race: None,
            uploads: Arc::new(std::sync::Mutex::new(Vec::new())),
            identity_rows: None,
            identity_limit: None,
            drop_mailbox_get: false,
            identity_rows_for: HashMap::new(),
            created_ids_reply: None,
            stagings: Vec::new(),
            staging_sent: false,
            held_message_id: None,
            held_markers: Arc::default(),
            filed: false,
            submission_query_total: false,
            withdraw_reply: "applied",
            claim_reply: "applied",
            held_statuses: Vec::new(),
            restore_mismatches: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    fn uploads(&self) -> Vec<Vec<u8>> {
        self.uploads.lock().expect("recorded uploads").clone()
    }

    fn calls(&self, method: &str) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .expect("recorded requests")
            .iter()
            .flat_map(|request| request.iter())
            .filter(|call| call[0] == serde_json::json!(method))
            .map(|call| call[1].clone())
            .collect()
    }

    fn method_sequence(&self) -> Vec<String> {
        self.requests
            .lock()
            .expect("recorded requests")
            .iter()
            .flat_map(|request| request.iter())
            .map(|call| call[0].as_str().expect("method name").to_string())
            .collect()
    }

    fn apply_held_markers(&self, id: &str, patch: &serde_json::Map<String, serde_json::Value>) {
        let mut all = self.held_markers.lock().unwrap();
        let markers = all.entry(id.to_owned()).or_default();
        for (path, value) in patch {
            let Some(keyword) = path.strip_prefix("keywords/") else {
                continue;
            };
            if keyword.starts_with("$bifrost-withdrawn-")
                || keyword.starts_with("$bifrost-dispatching-")
                || keyword.starts_with("$bifrost-withdrawing-")
                || keyword.starts_with("$bifrost-cancelling-")
                || keyword == "$bifrost-rescheduling"
            {
                if value == true {
                    markers.insert(keyword.to_owned());
                } else {
                    markers.remove(keyword);
                }
            }
        }
    }

    fn keyed(key: &str, value: serde_json::Value) -> serde_json::Value {
        let mut object = serde_json::Map::new();
        object.insert(key.to_string(), value);
        serde_json::Value::Object(object)
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for SendTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value =
            serde_json::from_slice(&body).expect("the client emits JSON");
        let calls = request["methodCalls"]
            .as_array()
            .expect("method calls array")
            .clone();
        self.requests
            .lock()
            .expect("recorded requests")
            .push(calls.clone());

        let mut responses = Vec::with_capacity(calls.len());
        for call in calls {
            let method = call[0].as_str().expect("method name");
            let args = &call[1];
            let call_id = call[2].as_str().expect("call id").to_string();
            if method == "Mailbox/get" && self.drop_mailbox_get {
                return Err(crate::test_wire::Refused::lost("scripted role lookup drop"));
            }
            if method == "EmailSubmission/set" {
                self.submission_seen
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                if let Some(code) = self.create_http_status
                    && args["create"].is_object()
                {
                    return Err(crate::test_wire::Refused::answered(code, ""));
                }
            }
            if method == "Email/get"
                && args["ids"].as_array().is_some_and(Vec::is_empty)
                && self.fail_probe_after_submission
                && self
                    .submission_seen
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(crate::test_wire::Refused::new(
                    "scripted post-submission probe failure",
                ));
            }

            let account_id = args["accountId"].clone();
            if method == "EmailSubmission/set"
                && args["create"].is_object()
                && !args["ifInState"].is_null()
                && self
                    .create_mismatches
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |left| left.checked_sub(1),
                    )
                    .is_ok()
            {
                if self.mismatch_is_rival_send {
                    self.rival_sent
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                responses.push(serde_json::json!(["error", {"type": "stateMismatch"}, call_id]));
                continue;
            }
            if method == "Email/set"
                && args["destroy"].is_array()
                && !args["ifInState"].is_null()
                && self
                    .cleanup_mismatches
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |left| left.checked_sub(1),
                    )
                    .is_ok()
            {
                if self.cleanup_rival {
                    self.rival_sent
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                responses.push(serde_json::json!(["error", {"type": "stateMismatch"}, call_id]));
                continue;
            }
            if method == "Email/set"
                && args["update"]["email-old"]["keywords/$draft"] == true
                && !args["ifInState"].is_null()
                && self
                    .restore_mismatches
                    .try_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |left| left.checked_sub(1),
                    )
                    .is_ok()
            {
                if self.cleanup_rival {
                    self.rival_sent
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                responses.push(serde_json::json!(["error", {"type": "stateMismatch"}, call_id]));
                continue;
            }
            if method == "Email/changes" {
                let first_page = self.cleanup_paged
                    && matches!(
                        args["sinceState"].as_str(),
                        Some("email-created-state" | "email-imported-state")
                    );
                let mut result = serde_json::json!({
                    "accountId": account_id,
                    "oldState": args["sinceState"],
                    "newState": if first_page { "email-page-state" } else { "email-changed-state" },
                    "hasMoreChanges": first_page,
                    "created": [],
                    "updated": ["unrelated-email"],
                    "destroyed": []
                });
                if let Some(list) = self.cleanup_touched
                    && !first_page
                {
                    result[list] = serde_json::json!(["email-created"]);
                }
                responses.push(serde_json::json!(["Email/changes", result, call_id]));
                continue;
            }
            if let Some(race) = &self.race
                && method == "EmailSubmission/set"
                && args["update"].is_object()
            {
                let mut race = race.lock().expect("race state");
                if let Some(status) = race.concurrent.take() {
                    race.status = status;
                    race.state = "submission-state-moved";
                }
                // Unguarded, the lenient server this double models accepts a
                // second `canceled` patch as an already-satisfied update.
                if !args["ifInState"].is_null()
                    && args["ifInState"] != serde_json::json!(race.state)
                {
                    responses
                        .push(serde_json::json!(["error", {"type": "stateMismatch"}, call_id]));
                    continue;
                }
                race.status = "canceled";
                race.state = "submission-state-canceled";
            }
            // RFC 8620 section 5.1: an `ids: null` get returns every record
            // only while their count is within `maxObjectsInGet`; a by-id
            // read is held to the same limit by the ids it names.
            if method == "Identity/get"
                && let Some(limit) = self.identity_limit
            {
                let count = match args["ids"].as_array() {
                    Some(ids) => ids.len(),
                    None => self
                        .identity_rows
                        .as_ref()
                        .map_or(2, |rows| rows.as_array().expect("identity rows").len()),
                };
                if count > limit {
                    responses
                        .push(serde_json::json!(["error", {"type": "requestTooLarge"}, call_id]));
                    continue;
                }
            }
            let result = match method {
                "EmailSubmission/get" if self.race.is_some() => {
                    let race = self.race.as_ref().unwrap().lock().expect("race state");
                    serde_json::json!({
                        "accountId": account_id,
                        "state": race.state,
                        "list": [{
                            "id": "old-submission",
                            "identityId": "identity-old",
                            "emailId": "email-old",
                            "undoStatus": race.status,
                            "envelope": {
                                "mailFrom": {"email": "from@example.test", "parameters": null},
                                "rcptTo": [{"email": "to@example.test", "parameters": null}]
                            }
                        }],
                        "notFound": []
                    })
                }
                "Mailbox/get" => serde_json::json!({
                    "accountId": account_id,
                    "state": "mailbox-state",
                    "list": [
                        {"id": "drafts", "name": "Drafts", "role": "drafts"},
                        {"id": "sent", "name": "Sent", "role": "sent"}
                    ],
                    "notFound": []
                }),
                "Email/query" => {
                    let position = args["position"]
                        .as_u64()
                        .and_then(|value| usize::try_from(value).ok())
                        .unwrap_or(0);
                    let ids: Vec<_> = self
                        .stagings
                        .iter()
                        .skip(position)
                        .take(
                            args["limit"]
                                .as_u64()
                                .and_then(|value| usize::try_from(value).ok())
                                .unwrap_or(256),
                        )
                        .collect();
                    serde_json::json!({
                        "accountId": account_id,
                        "queryState": "email-query",
                        "canCalculateChanges": false,
                        "position": position,
                        "ids": ids,
                        "total": self.stagings.len()
                    })
                }
                "EmailSubmission/query"
                    if args["filter"]["conditions"][1]["undoStatus"].is_string() =>
                {
                    let status = &args["filter"]["conditions"][1]["undoStatus"];
                    let found = self.held_statuses.iter().any(|held| status == held);
                    serde_json::json!({
                        "accountId": account_id,
                        "queryState": "submission-query",
                        "canCalculateChanges": false,
                        "position": 0,
                        "ids": if found { vec!["held-submission"] } else { Vec::new() }
                    })
                }
                "EmailSubmission/query"
                    if self.stagings.iter().any(|id| {
                        args["filter"]["conditions"][0]["emailIds"][0] == serde_json::json!(id)
                    }) =>
                {
                    serde_json::json!({
                        "accountId": account_id,
                        "queryState": "submission-query",
                        "canCalculateChanges": false,
                        "position": 0,
                        "ids": if self.staging_sent { vec!["staged-submission"] } else { Vec::new() }
                    })
                }
                "EmailSubmission/query" => {
                    let mut result = serde_json::json!({
                        "accountId": account_id,
                        "queryState": "submission-query",
                        "canCalculateChanges": false,
                        "position": 0,
                        "ids": if self.rival_sent.load(std::sync::atomic::Ordering::Relaxed) {
                            vec!["rival-submission"]
                        } else {
                            self.submission_query_ids.clone()
                        }
                    });
                    if let Some(limit) = self.submission_query_limit {
                        result["limit"] = serde_json::json!(limit);
                    }
                    if self.submission_query_total {
                        result["total"] =
                            serde_json::json!(result["ids"].as_array().unwrap().len());
                    }
                    result
                }
                "EmailSubmission/get" => {
                    let (list, not_found) = self.submission_get.clone().unwrap_or_else(|| {
                        (
                            serde_json::json!([{
                                "id": "old-submission",
                                "identityId": "identity-old",
                                "emailId": "email-old",
                                "undoStatus": "pending",
                                "envelope": {
                                    "mailFrom": {"email": "from@example.test", "parameters": null},
                                    "rcptTo": [{"email": "to@example.test", "parameters": null}]
                                }
                            }]),
                            serde_json::json!([]),
                        )
                    });
                    serde_json::json!({
                        "accountId": account_id,
                        "state": "submission-state",
                        "list": list,
                        "notFound": not_found
                    })
                }
                "Email/get" => {
                    let ids = args["ids"].as_array().expect("get ids");
                    if ids.is_empty() {
                        serde_json::json!({
                            "accountId": account_id,
                            "state": "email-probe-state",
                            "list": [],
                            "notFound": []
                        })
                    } else if self.missing_email {
                        serde_json::json!({
                            "accountId": account_id,
                            "state": "email-state",
                            "list": [],
                            "notFound": ids
                        })
                    } else {
                        let list = ids
                            .iter()
                            .map(|id| {
                                let mut email = serde_json::json!({"id": id});
                                if args["properties"]
                                    .as_array()
                                    .is_some_and(|names| names.iter().any(|name| name == "from"))
                                {
                                    email["from"] =
                                        serde_json::json!([{"email": "identity@example.test"}]);
                                    email["to"] =
                                        serde_json::json!([{"email": "rcpt@example.test"}]);
                                }
                                if args["properties"].as_array().is_some_and(|names| {
                                    names.iter().any(|name| name == "header:From:all")
                                }) {
                                    email["header:From:all"] =
                                        serde_json::json!(self.draft_from_fields);
                                }
                                if args["properties"]
                                    .as_array()
                                    .is_some_and(|names| names.iter().any(|name| name == "blobId"))
                                {
                                    email["blobId"] = serde_json::json!("draft-blob");
                                    email["mailboxIds"] = serde_json::json!({"drafts": true});
                                }
                                let wants_keywords =
                                    args["properties"].as_array().is_some_and(|names| {
                                        names.iter().any(|name| name == "keywords")
                                    });
                                if let Some(keywords) = &self.draft_keywords
                                    && wants_keywords
                                {
                                    email["keywords"] = keywords.clone();
                                }
                                // A filed schedule's Email: in Sent, no
                                // `$draft`, carrying whatever reschedule
                                // markers the double has applied.
                                if self.filed && wants_keywords {
                                    email["keywords"] = serde_json::json!({"$seen": true});
                                    email["mailboxIds"] = serde_json::json!({"sent": true});
                                }
                                if wants_keywords
                                    && self.held_message_id.is_none()
                                    && let Some(markers) =
                                        self.held_markers.lock().unwrap().get(id.as_str().unwrap())
                                {
                                    for marker in markers {
                                        email["keywords"][marker] = serde_json::json!(true);
                                    }
                                }
                                if let Some(message_id) = self.held_message_id
                                    && args["properties"].as_array().is_some_and(|names| {
                                        names.iter().any(|name| name == "messageId")
                                    })
                                {
                                    let [hold, digest] = super::held_send::hold_keywords(
                                        message_id,
                                        &crate::mailbox::MailboxId::new("drafts"),
                                    );
                                    email["keywords"] = serde_json::json!({
                                        hold.as_str(): true, digest.as_str(): true
                                    });
                                    email["mailboxIds"] = serde_json::json!({"drafts": true});
                                    email["messageId"] = serde_json::json!([message_id]);
                                    if let Some(markers) =
                                        self.held_markers.lock().unwrap().get(id.as_str().unwrap())
                                    {
                                        for marker in markers {
                                            email["keywords"][marker] = serde_json::json!(true);
                                        }
                                    }
                                }
                                email
                            })
                            .collect::<Vec<_>>();
                        serde_json::json!({
                            "accountId": account_id,
                            "state": "email-state",
                            "list": list,
                            "notFound": []
                        })
                    }
                }
                "Email/set" => {
                    if let Some(destroyed) = args["destroy"].as_array() {
                        if self.cleanup_reply == Some("drop") {
                            return Err(crate::test_wire::Refused::lost("cleanup drop"));
                        }
                        if self.cleanup_reply == Some("missing") {
                            serde_json::json!({"accountId":account_id,"oldState":"before","newState":"after"})
                        } else if self.cleanup_reply == Some("notfound") {
                            serde_json::json!({"accountId":account_id,"oldState":args["ifInState"],"newState":args["ifInState"],"notDestroyed":{"email-created":{"type":"notFound"}}})
                        } else if self.cleanup_reply == Some("refused") {
                            serde_json::json!({"accountId":account_id,"oldState":"before","newState":"after","notDestroyed":{"email-created":{"type":"forbidden"}}})
                        } else {
                            serde_json::json!({
                                "accountId": account_id,
                                // A real server always reports the state the
                                // set started from. An unconditional destroy
                                // follows the create or import that produced
                                // the Email, so it starts from that state.
                                "oldState": if !args["ifInState"].is_null() {
                                    args["ifInState"].clone()
                                } else if !self.calls("Email/import").is_empty() {
                                    serde_json::json!("email-imported-state")
                                } else {
                                    serde_json::json!("email-created-state")
                                },
                                "newState": "email-deleted-state",
                                "destroyed": destroyed
                            })
                        }
                    } else if let Some(updated) = args["update"].as_object() {
                        for (id, patch) in updated {
                            let patch = patch.as_object().unwrap();
                            let claiming = patch.iter().any(|(path, value)| {
                                path.starts_with("keywords/$bifrost-dispatching-") && value == true
                            });
                            if claiming && self.claim_reply == "lost-race" {
                                self.held_markers.lock().unwrap().remove(id);
                                responses.push(serde_json::json!(["error", {"type": "stateMismatch"}, call_id]));
                                break;
                            }
                            self.apply_held_markers(id, patch);
                            if claiming && self.claim_reply == "lost-answer" {
                                return Err(crate::test_wire::Refused::lost("claim answer lost"));
                            }
                        }
                        if responses.last().is_some_and(|response| {
                            response[0] == "error" && response[2] == call_id
                        }) {
                            continue;
                        }
                        let updated = updated
                            .keys()
                            .map(|id| (id.clone(), serde_json::Value::Null))
                            .collect::<serde_json::Map<_, _>>();
                        serde_json::json!({
                            "accountId": account_id,
                            "oldState": args["ifInState"],
                            "newState": "email-updated-state",
                            "updated": updated
                        })
                    } else {
                        let create_id = args["create"]
                            .as_object()
                            .expect("email create map")
                            .keys()
                            .next()
                            .expect("email create id");
                        if self.submission_reply == Some("omitted_email") {
                            serde_json::json!({
                                "accountId": account_id,
                                "oldState": "email-state-before-create",
                                "newState": "email-created-state"
                            })
                        } else if self.submission_reply == Some("refused_email") {
                            serde_json::json!({
                                "accountId": account_id,
                                "oldState": "email-state-before-create",
                                "newState": "email-state-before-create",
                                "notCreated": Self::keyed(
                                    create_id,
                                    serde_json::json!({"type": "invalidProperties"})
                                )
                            })
                        } else {
                            serde_json::json!({
                                "accountId": account_id,
                                "oldState": "email-state-before-create",
                                "newState": "email-created-state",
                                "created": Self::keyed(
                                    create_id,
                                    if matches!(
                                        self.submission_reply,
                                        Some("missing_email_id" | "missing_both_ids")
                                    ) {
                                        serde_json::json!({})
                                    } else {
                                        serde_json::json!({"id": "email-created"})
                                    }
                                )
                            })
                        }
                    }
                }
                "Identity/get" => {
                    // Two identities: the user's own and a selectable alias.
                    // A by-id read answers only the row it names.
                    let rows = [
                        ("identity-primary", "identity@example.test"),
                        ("identity-selected", "selected@example.test"),
                    ];
                    let wanted = args["ids"][0].as_str();
                    let rows_here = account_id
                        .as_str()
                        .and_then(|id| self.identity_rows_for.get(id))
                        .or(self.identity_rows.as_ref());
                    let list = match rows_here {
                        Some(rows) => rows
                            .as_array()
                            .expect("identity rows")
                            .iter()
                            .filter(|row| {
                                wanted.is_none_or(|wanted| row["id"].as_str() == Some(wanted))
                            })
                            .cloned()
                            .collect::<Vec<_>>(),
                        None => rows
                            .iter()
                            .filter(|(id, _)| wanted.is_none_or(|wanted| wanted == *id))
                            .map(|(id, email)| {
                                serde_json::json!({"id": id, "name": "Sender", "email": email})
                            })
                            .collect::<Vec<_>>(),
                    };
                    serde_json::json!({
                        "accountId": account_id,
                        "state": "identity-state",
                        "list": list,
                        "notFound": []
                    })
                }
                "Email/import" if self.submission_reply == Some("omitted_email") => {
                    serde_json::json!({
                        "accountId": account_id,
                        "oldState": "email-state-before-import",
                        "newState": "email-imported-state"
                    })
                }
                "Email/import" => serde_json::json!({
                    "accountId": account_id,
                    "oldState": "email-state-before-import",
                    "newState": "email-imported-state",
                    "created": {
                        "i0": if matches!(
                            self.submission_reply,
                            Some("missing_email_id" | "missing_both_ids")
                        ) {
                            serde_json::json!({})
                        } else {
                            serde_json::json!({"id": "email-created"})
                        }
                    }
                }),
                "Blob/copy" => {
                    let source = args["blobIds"].as_array().expect("blob ids");
                    let copied = source
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .map(|id| (id.to_string(), serde_json::json!(format!("copy-{id}"))))
                        .collect::<serde_json::Map<_, _>>();
                    serde_json::json!({
                        "fromAccountId": args["fromAccountId"],
                        "accountId": account_id,
                        "copied": copied,
                        "notCopied": {}
                    })
                }
                "EmailSubmission/set" => {
                    let mut result = serde_json::json!({
                        "accountId": account_id,
                        "oldState": "submission-state-before",
                        "newState": "submission-state-after"
                    });
                    if let Some(update) = args["update"].as_object()
                        && !self.omit_cancel
                    {
                        let id = update.keys().next().expect("submission update id");
                        if self.fail_cancel {
                            result["notUpdated"] = Self::keyed(
                                id,
                                serde_json::json!({
                                    "type": self.cancel_error,
                                    "description": "already released"
                                }),
                            );
                        } else {
                            result["updated"] = Self::keyed(id, serde_json::Value::Null);
                        }
                    }
                    if let Some(create) = args["create"].as_object() {
                        let id = create.keys().next().expect("submission create id");
                        if self.fail_submission {
                            result["notCreated"] = Self::keyed(
                                id,
                                serde_json::json!({
                                    "type": "invalidRecipients",
                                    "description": "recipient refused"
                                }),
                            );
                        } else {
                            let mut created = if matches!(
                                self.submission_reply,
                                Some("missing_submission_id" | "missing_both_ids")
                            ) {
                                serde_json::json!({})
                            } else {
                                serde_json::json!({"id": "new-submission"})
                            };
                            if let Some(echo) = self.submission_echo {
                                created["emailId"] = serde_json::json!(echo);
                            }
                            result["created"] = Self::keyed(id, created);
                        }
                    }
                    result
                }
                other => panic!("unexpected method {other}"),
            };
            if method == "EmailSubmission/set" && args["create"].is_object() {
                match self.submission_reply {
                    Some("envelope") => return Ok(Bytes::from_static(b"invalid envelope")),
                    Some("partial") => {
                        responses.push(
                            serde_json::json!(["error", {"type":"serverPartialFail"}, call_id]),
                        );
                        continue;
                    }
                    Some("transport") => {
                        // Dropped after the request was handed to the wire:
                        // whether the server applied it is unknown.
                        return Err(crate::test_wire::Refused::lost(
                            "scripted replacement transport failure",
                        ));
                    }
                    Some("refused-connection") => {
                        return Err(crate::test_wire::Refused::new("connection refused"));
                    }
                    Some("missing") => continue,
                    Some("decode") => {
                        responses.push(serde_json::json!([method, {"created": false}, call_id]));
                        continue;
                    }
                    Some("empty") => {
                        responses.push(serde_json::json!([method, {
                                "accountId": account_id,
                                "newState": "submission-state-after"
                            }, call_id]));
                        continue;
                    }
                    Some("method") => {
                        responses
                            .push(serde_json::json!(["error", {"type": "forbidden"}, call_id]));
                        continue;
                    }
                    _ => {}
                }
            }
            let submission_applied = result["updated"].is_object() || result["created"].is_object();
            responses.push(serde_json::json!([method, result, call_id.clone()]));
            if method == "EmailSubmission/set"
                && submission_applied
                && let Some(patch) = args["onSuccessUpdateEmail"]
                    .as_object()
                    .and_then(|updates| updates.values().next())
                    .and_then(serde_json::Value::as_object)
                && patch.keys().any(|key| {
                    key.starts_with("keywords/$bifrost-withdrawn-")
                        || key.starts_with("keywords/$bifrost-dispatching-")
                })
            {
                let reply = if args["update"].is_object() {
                    self.withdraw_reply
                } else {
                    "applied"
                };
                if matches!(reply, "applied" | "lost-answer") {
                    self.apply_held_markers("email-old", patch);
                }
                if matches!(reply, "applied" | "refused") {
                    let mut implicit = serde_json::json!({
                        "accountId": account_id, "oldState": "email-state", "newState": "email-state"
                    });
                    if reply == "applied" {
                        implicit["updated"] = serde_json::json!({"email-old": null});
                    } else {
                        implicit["notUpdated"] =
                            serde_json::json!({"email-old": {"type": "forbidden"}});
                    }
                    responses.push(serde_json::json!(["Email/set", implicit, call_id]));
                }
                continue;
            }
            let email_success_update = args["onSuccessUpdateEmail"].is_object();
            let email_success_destroy = args["onSuccessDestroyEmail"].is_array();
            if method == "EmailSubmission/set"
                && self.implicit_email_state.is_some()
                && !self.fail_submission
                && !(self.fail_cancel && args["update"].is_object())
                && (email_success_update || email_success_destroy)
            {
                // The implicit Email/set answers for the submitted
                // Email's real id: the draft's for `draft_send`, the
                // created/imported Email's otherwise.
                let email_id = args["create"]
                    .as_object()
                    .and_then(|create| create.values().next())
                    .and_then(|submission| submission["emailId"].as_str())
                    // A `#<creation-id>` reference resolves to the Email
                    // this request created or imported.
                    .filter(|id| !id.starts_with('#'))
                    // An update (a held cancel's restore) patches the Email
                    // the updated submission names.
                    .or_else(|| args["update"].is_object().then_some("email-old"))
                    .unwrap_or("email-created")
                    .to_string();
                let mut implicit = serde_json::json!({
                    "accountId": account_id.clone(),
                    "oldState": if responses.iter().any(|r| r[0] == "Email/import") {
                        "email-imported-state"
                    } else {
                        "email-created-state"
                    },
                    "newState": self.implicit_email_state,
                });
                let refusal = serde_json::json!({"type": "forbidden"});
                match (self.implicit_answer, email_success_update) {
                    ("method", _) => {
                        responses.push(serde_json::json!([
                            "error",
                            {"type": "forbidden"},
                            call_id
                        ]));
                        continue;
                    }
                    ("refused", true) => {
                        implicit["notUpdated"] = Self::keyed(&email_id, refusal);
                    }
                    ("refused", false) => {
                        implicit["notDestroyed"] = Self::keyed(&email_id, refusal);
                    }
                    ("notfound", true) => {
                        implicit["notUpdated"] =
                            Self::keyed(&email_id, serde_json::json!({"type": "notFound"}));
                    }
                    ("notfound", false) => {
                        implicit["notDestroyed"] =
                            Self::keyed(&email_id, serde_json::json!({"type": "notFound"}));
                    }
                    ("unanswered", _) => {}
                    (_, true) => {
                        implicit["updated"] = Self::keyed(&email_id, serde_json::Value::Null);
                    }
                    (_, false) => {
                        implicit["destroyed"] = serde_json::json!([email_id]);
                    }
                }
                responses.push(serde_json::json!(["Email/set", implicit, call_id]));
            }
        }

        let envelope = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": responses
        })
        .to_string();
        // Spliced in as raw text so a test can send what a JSON value cannot
        // hold, such as a repeated key.
        Ok(bytes::Bytes::from(match self.created_ids_reply {
            Some(created) if !request["createdIds"].is_null() => format!(
                "{},\"createdIds\":{created}}}",
                envelope.strip_suffix('}').expect("an object")
            ),
            _ => envelope,
        }))
    }

    fn upload(
        &self,
        url: &str,
        body: Vec<u8>,
        _content_type: Option<&str>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let size = body.len();
        self.uploads.lock().expect("recorded uploads").push(body);
        Ok(bytes::Bytes::from(
            serde_json::json!({
                "accountId": url.trim_end_matches('/').rsplit('/').next(),
                "blobId": "blob-1",
                "type": "message/rfc822",
                "size": size
            })
            .to_string(),
        ))
    }

    /// The stored draft's message, for a restamped send.
    fn download(&self, _url: &str) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        Ok(bytes::Bytes::from_static(STORED_DRAFT))
    }
}

/// The message the send double's draft holds, dated long before it is sent.
const STORED_DRAFT: &[u8] = b"From: identity@example.test\r\nTo: rcpt@example.test\r\nDate: Mon, 1 Jan 2001 00:00:00 +0000\r\nMessage-ID: <draft@example.test>\r\nSubject: s\r\n\r\nbody\r\n";

fn send_account(transport: SendTransport) -> MailAccount {
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    session["capabilities"]["urn:ietf:params:jmap:submission"] = serde_json::json!({});
    session["accounts"]["primary"]["accountCapabilities"]["urn:ietf:params:jmap:submission"] =
        serde_json::json!({"maxDelayedSend": 3600});
    session["primaryAccounts"]["urn:ietf:params:jmap:submission"] = serde_json::json!("primary");
    session["accounts"]["shared"]["accountCapabilities"]["urn:ietf:params:jmap:submission"] =
        serde_json::json!({"maxDelayedSend": 0});
    let client = crate::client::Client::with_transport(
        transport,
        serde_json::from_value(session).expect("submission session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    crate::sync::registry::Slot::new(client, "primary")
}

#[tokio::test]
async fn foreign_send_copies_uploaded_attachment_into_its_account() {
    let transport = SendTransport::new(false, false, false, false);
    let primary = send_account(transport.clone());
    let shared: MailAccount = crate::sync::registry::Slot::new(primary.client().clone(), "shared");
    let handle = bifrost_types::AttachmentHandle(encode_attachment_handle(
        "primary",
        "source-blob",
        Some("image/png"),
    ));

    let attachments = attachment_parts(&shared, Vec::new(), vec![handle], AccountOperation::Send)
        .await
        .expect("cross-account handle is copied before Email/set");

    let copy = transport.calls("Blob/copy");
    assert_eq!(copy.len(), 1);
    assert_eq!(copy[0]["fromAccountId"], "primary");
    assert_eq!(copy[0]["accountId"], "shared");
    assert_eq!(copy[0]["blobIds"], serde_json::json!(["source-blob"]));
    assert_eq!(
        attachments[0]
            .blob_id()
            .map(crate::core::id::BlobId::as_str),
        Some("copy-source-blob")
    );
    assert_eq!(attachments[0].content_type(), Some("image/png"));
}

/// A handle uploaded to an account the session no longer holds (a revoked
/// share) is answered locally, whichever account the draft lands in: no
/// `Blob/copy` reaches the wire, and a same-account handle does not slip
/// through the fast path either.
#[tokio::test]
async fn an_attachment_handle_from_a_departed_account_is_refused_locally() {
    let transport = SendTransport::new(false, false, false, false);
    let primary = send_account(transport.clone());
    let departed: MailAccount =
        crate::sync::registry::Slot::new(primary.client().clone(), "departed");
    for mail in [&primary, &departed] {
        let handle = bifrost_types::AttachmentHandle(encode_attachment_handle(
            "departed",
            "source-blob",
            Some("image/png"),
        ));
        let error = attachment_parts(mail, Vec::new(), vec![handle], AccountOperation::Send)
            .await
            .expect_err("the source account is gone from the session");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Account)
            ),
            "{error:?}"
        );
    }
    assert!(transport.calls("Blob/copy").is_empty());
}

#[test]
fn attachment_handles_carry_their_source_account_and_reject_legacy_values() {
    assert_eq!(
        decode_attachment_handle(&encode_attachment_handle(
            "primary",
            "B1",
            Some("image/png")
        )),
        Some((
            "primary".to_string(),
            "B1".to_string(),
            Some("image/png".to_string())
        ))
    );
    assert_eq!(decode_attachment_handle("jmap:B1\nimage/png"), None);
}

fn send_state_map() -> StateMap {
    crate::sync::state_cache::seeded(std::collections::HashMap::new())
}

fn basic_send_request() -> bifrost_types::SendRequest {
    let mut request = bifrost_types::SendRequest::default();
    request.from = Some(bifrost_types::Address::bare("from@example.test"));
    request.to = vec![bifrost_types::Address::bare("to@example.test")];
    request.body_text = Some("hello".to_string());
    request
}

#[tokio::test]
async fn keyword_patch_avoids_an_account_wide_state_probe_and_precondition() {
    let transport = SendTransport::new(false, false, false, false);
    let states = send_state_map();
    state_cache::set(&states, "primary", "cached-state".into()).await;

    set_keyword(
        crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ),
        MutationTarget::Message(ObjectId("email-old".to_string())),
        "$seen".into(),
        true,
    )
    .await
    .expect("commutative keyword patch succeeds");

    assert_eq!(transport.method_sequence(), vec!["Email/set"]);
    let sets = transport.calls("Email/set");
    assert_eq!(sets.len(), 1);
    assert!(sets[0].get("ifInState").is_none());
    assert_eq!(sets[0]["update"]["email-old"]["keywords/$seen"], true);
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("cached-state")
    );
}

#[tokio::test]
async fn send_mailbox_preflight_retries_after_connection_drop() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.drop_mailbox_get = true;
    let submission =
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap();

    let error = send_message(submission, 3600, None, basic_send_request())
        .await
        .expect_err("the mailbox lookup lost its response");

    assert_eq!(error.operation(), Some(AccountOperation::Send));
    assert!(
        matches!(error.recovery(), bifrost_types::RecoveryClass::Retry(_)),
        "{error:?}"
    );
    assert_eq!(transport.method_sequence(), ["Identity/get", "Mailbox/get"]);
}

#[tokio::test]
async fn send_does_not_bless_unobserved_concurrent_email_changes() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-send");
    let states = send_state_map();
    state_cache::set(&states, "primary", "unobserved-predecessor".into()).await;
    send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport), Arc::clone(&states)))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        None,
        basic_send_request(),
    )
    .await
    .expect("submission succeeds independently of the cached guard");
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("unobserved-predecessor")
    );
}

#[tokio::test]
async fn send_advances_email_state_from_implicit_email_set_response() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-send");
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-state-before-create".into()).await;

    let sent = send_message(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        3600,
        None,
        basic_send_request(),
    )
    .await
    .expect("submission succeeds");

    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["emailId"], "#c0");
    assert_eq!(sent.id, message_ref("email-created"));
    assert!(matches!(
        sent.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if id.0 == pq("email-created")
    ));
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-after-send")
    );
    assert_eq!(
        transport.method_sequence(),
        vec![
            "Identity/get",
            "Mailbox/get",
            "Email/set",
            "EmailSubmission/set"
        ]
    );
    // The From names no listed identity, so the user's own identity is the
    // association and the author stays for the server to judge.
    assert_eq!(submit["identityId"], "identity-primary");
}

#[tokio::test]
async fn personal_send_without_from_or_identity_sends_as_the_users_own_identity() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = None;
    request.bcc = request.to.clone();
    send_message(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        request,
    )
    .await
    .expect("submission succeeds");
    let email = &transport.calls("Email/set")[0]["create"];
    let email = email.as_object().unwrap().values().next().unwrap();
    assert_eq!(email["from"][0]["email"], "identity@example.test");
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-primary");
    // The explicit envelope names a recipient in To and Bcc once.
    let rcpt_to = submit["envelope"]["rcptTo"].as_array().expect("rcptTo");
    assert_eq!(rcpt_to.len(), 1, "{rcpt_to:?}");
    assert_eq!(rcpt_to[0]["email"], "to@example.test");
}

#[tokio::test]
async fn raw_send_advances_email_state_from_implicit_email_set_response() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-raw-send");
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-state-before-import".into()).await;

    send_raw_message(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        Bytes::from_static(b"raw message"),
        None,
    )
    .await
    .expect("submission succeeds");

    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-after-raw-send")
    );
    assert_eq!(
        transport.method_sequence(),
        vec![
            "Identity/get",
            "Mailbox/get",
            "Email/import",
            "EmailSubmission/set"
        ]
    );
    // RFC 8621 requires identityId on every submission create, the raw
    // lane included; with no parseable From it is the user's own identity.
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-primary");
    assert_eq!(submit["emailId"], "#i0");
}

#[tokio::test]
async fn raw_send_submits_the_identity_covering_the_message_from() {
    let transport = SendTransport::new(false, false, false, false);
    send_raw_message(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        Bytes::from_static(
            b"From: Alias <selected@example.test>\r\nTo: to@example.test\r\n\r\nreceipt",
        ),
        None,
    )
    .await
    .expect("submission succeeds");
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-selected");
    // The bytes are the caller's: no envelope is invented for them.
    assert!(submit.get("envelope").is_none());
}

fn raw_send_slot(transport: &SendTransport) -> SubmissionAccount {
    crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
        .view::<crate::core::capability::Submission>()
        .unwrap()
}

#[tokio::test]
async fn raw_send_uploads_the_callers_octets_verbatim() {
    // A folded, quoted From the identity parser reads, mixed line endings,
    // trailing whitespace and non-UTF-8 body octets: any rewrite after the
    // header parse would change at least one of them.
    let raw: &[u8] = b"From: Alias\r\n <\"selected\"@example.test>\r\nTo: to@example.test\n\
Subject: trailing  \r\n\r\nbody \xff\xfe line  \n\r\nend";
    let transport = SendTransport::new(false, false, false, false);
    send_raw_message(raw_send_slot(&transport), Bytes::from(raw.to_vec()), None)
        .await
        .expect("submission succeeds");
    assert_eq!(transport.uploads(), vec![raw.to_vec()]);
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    // The quoted local part is the selected identity's own mailbox.
    assert_eq!(submit["identityId"], "identity-selected");
    assert!(submit.get("envelope").is_none());
}

#[tokio::test]
async fn raw_send_with_an_uncovered_from_submits_the_identity_covering_its_sender() {
    // The From is a mailbox no identity covers; the single Sender is the
    // selected identity's own, so it picks, and the bytes stay the caller's.
    let raw: &[u8] = b"From: Boss <boss@elsewhere.test>\r\nSender: selected@example.test\r\n\
To: to@example.test\r\n\r\nbody";
    let transport = SendTransport::new(false, false, false, false);
    send_raw_message(raw_send_slot(&transport), Bytes::from(raw.to_vec()), None)
        .await
        .expect("submission succeeds");
    assert_eq!(transport.uploads(), vec![raw.to_vec()]);
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-selected");
    assert!(submit.get("envelope").is_none());
}

#[tokio::test]
async fn an_identity_listing_over_the_server_limit_refuses_the_send_before_any_write() {
    // JMAP cannot page an `ids: null` Identity/get, so a server holding more
    // identities than it will list proves no identity: the send refuses with
    // the unlistable-account reason, neither an ambiguous selection nor a
    // too-large payload.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_limit = Some(1);
    let error = send_raw_message(
        raw_send_slot(&transport),
        Bytes::from_static(b"From: selected@example.test\r\nTo: to@example.test\r\n\r\nbody"),
        None,
    )
    .await
    .expect_err("the listing is refused");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentityListingTooLarge)
    );
    assert_eq!(transport.method_sequence(), ["Identity/get"]);
    // The server's refusal is kept as evidence.
    assert!(
        error.chain().iter().any(|cause| cause.wire().is_some()),
        "{error:?}"
    );
    // A by-id read the server refuses is no listing: it stays the server's
    // too-large refusal, not an unlistable account.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_limit = Some(0);
    let mut request = basic_send_request();
    request.identity = Some(bifrost_types::IdentityId(pq("identity-selected")));
    let error = send_message(raw_send_slot(&transport), 0, None, request)
        .await
        .expect_err("the by-id read is refused");
    assert_eq!(error.unsupported_reason(), None);
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::PayloadTooLarge)
    );
    // A send naming its identity reads it by id, which the limit allows.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_limit = Some(1);
    let mut request = basic_send_request();
    request.identity = Some(bifrost_types::IdentityId(pq("identity-selected")));
    send_message(raw_send_slot(&transport), 0, None, request)
        .await
        .expect("a named identity needs no listing");
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-selected");
}

#[tokio::test]
async fn an_identity_settings_listing_over_the_server_limit_is_unlistable() {
    // The settings listing reads the same `ids: null` Identity/get, so the
    // same server refusal means the same thing: the account cannot be
    // listed, not that the caller sent too much.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_limit = Some(1);
    let error = super::settings::identities_list(Some(raw_send_slot(&transport)))
        .await
        .expect_err("the listing is refused");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentityListingTooLarge)
    );
    assert!(
        error.chain().iter().any(|cause| cause.wire().is_some()),
        "{error:?}"
    );

    let transport = SendTransport::new(false, false, false, false);
    let listed = super::settings::identities_list(Some(raw_send_slot(&transport)))
        .await
        .expect("under the limit the listing succeeds");
    assert!(!listed.is_empty());
}

#[tokio::test]
async fn raw_read_receipt_submits_a_null_reverse_path() {
    let raw: &[u8] = b"From: identity@example.test\r\nTo: Asker <asker@example.test>\r\n\
Cc: asker@EXAMPLE.test, \"other\"@example.test, other@example.test, Asker@example.test\r\n\
MIME-Version: 1.0\r\n\
Content-Type: Multipart/Report;\r\n report-type=\"Disposition-Notification\"; boundary=b\r\n\
\r\n--b\r\nContent-Type: message/disposition-notification\r\n\r\n\
Disposition: manual-action/MDN-sent-manually; displayed\r\n--b--\r\n";
    let transport = SendTransport::new(false, false, false, false);
    send_raw_message(raw_send_slot(&transport), Bytes::from(raw.to_vec()), None)
        .await
        .expect("submission succeeds");
    assert_eq!(transport.uploads(), vec![raw.to_vec()]);
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-primary");
    // RFC 8098 section 3: a receipt's reverse path is null, and RCPT TO
    // names each recipient mailbox once, first spelling kept.
    assert_eq!(submit["envelope"]["mailFrom"]["email"], "");
    let rcpt_to = submit["envelope"]["rcptTo"]
        .as_array()
        .expect("rcptTo")
        .iter()
        .map(|address| address["email"].as_str().unwrap())
        .collect::<Vec<_>>();
    // `"other"` and `other` are one mailbox; `Asker` is not `asker`, since
    // local-part case is the receiving host's to judge.
    assert_eq!(
        rcpt_to,
        [
            "asker@example.test",
            "\"other\"@example.test",
            "Asker@example.test"
        ]
    );
}

#[tokio::test]
async fn raw_read_receipt_with_an_unclear_declaration_is_refused_before_any_call() {
    for raw in [
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report; report-type=disposition-notification; boundary=b\r\n\
Content-Type: text/plain\r\n\r\nx"[..],
        &b"From: identity@example.test\r\n\
Content-Type: multipart/report; report-type=disposition-notification; boundary=b\r\n\r\nx"[..],
        // Parameter order must not decide whether this is a receipt.
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report; report-type=delivery-status;\r\n\
\treport-type=disposition-notification; boundary=b\r\n\r\nx"[..],
        // However the second value is spelled, two report-types are refused.
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report; report-type=delivery-status;\r\n\
\treport-type=\"disposition-notificat\\ion\"; boundary=b\r\n\r\nx"[..],
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report; report-type=delivery-status;\r\n\
\treport-type*0=disposition-noti; report-type*1=fication; boundary=b\r\n\r\nx"[..],
        // `*0` and `*+0` are one section to the RFC 2231 decoder.
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report; report-type*0=delivery-status;\r\n\
\treport-type*+0=disposition-notification; boundary=b\r\n\r\nx"[..],
        // A dropped line could have carried a recipient field.
        &b"From: identity@example.test\r\nTo: asker@example.test\r\nCc other@example.test\r\n\
Content-Type: multipart/report; report-type=disposition-notification; boundary=b\r\n\r\nx"[..],
        // An encoded word is a receipt only to a reader that decodes it.
        &b"From: identity@example.test\r\nTo: asker@example.test\r\n\
Content-Type: multipart/report;\r\n\
\treport-type=\"=?UTF-8?Q?disposition-notification?=\"; boundary=b\r\n\r\nx"[..],
    ] {
        let transport = SendTransport::new(false, false, false, false);
        let error = send_raw_message(raw_send_slot(&transport), Bytes::from(raw.to_vec()), None)
            .await
            .expect_err("an unclear receipt is refused");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ),
            "{error:?}"
        );
        assert!(transport.method_sequence().is_empty());
        assert!(transport.uploads().is_empty());
    }
}

#[tokio::test]
async fn an_unreadable_identity_row_blocks_the_default_before_any_write() {
    // The user's own identity is listed and the hint names it, but another
    // row has no usable address: it could be the user's identity too, so
    // the listing proves no default and nothing is uploaded or submitted.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_rows = Some(serde_json::json!([
        {"id": "identity-primary", "email": TEST_SELF_ADDRESS},
        {"id": "identity-garbled", "email": "user@"},
    ]));
    let error = send_raw_message(
        raw_send_slot(&transport),
        Bytes::from_static(b"To: to@example.test\r\n\r\nno author"),
        None,
    )
    .await
    .expect_err("no default identity is provable");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentitySelection)
    );
    assert_eq!(transport.method_sequence(), ["Identity/get"]);
    assert!(transport.uploads().is_empty());
    // A From the readable row covers still selects it.
    send_raw_message(
        raw_send_slot(&transport),
        Bytes::from(
            format!("From: {TEST_SELF_ADDRESS}\r\nTo: to@example.test\r\n\r\nx").into_bytes(),
        ),
        None,
    )
    .await
    .expect("a covered From needs no default");
}

#[tokio::test]
async fn scheduled_draft_returns_the_existing_drafts_submission_handle() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-draft-send");
    let receipt = draft_send(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800)),
        u32::MAX as usize,
    )
    .await
    .expect("the draft was held");
    assert_eq!(
        receipt.id,
        bifrost_types::SubmissionRef::Scheduled(bifrost_types::ScheduledSendHandle(pq(
            "new-submission"
        ),)),
    );
    assert_eq!(
        transport.method_sequence(),
        [
            "EmailSubmission/get",
            "Email/query",
            "Email/get",
            "EmailSubmission/query",
            "Identity/get",
            "Mailbox/get",
            "EmailSubmission/set"
        ]
    );
}

/// The draft door's twin of the structured-send case: an acknowledged
/// schedule with no submission id is scheduled without a handle, and a
/// refused Sent move still names the draft's Email on the receipt.
#[tokio::test]
async fn a_scheduled_draft_with_no_submission_id_keeps_its_staging_record() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-draft-send");
    transport.implicit_answer = "refused";
    transport.submission_reply = Some("missing_submission_id");
    let receipt = draft_send(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800)),
        u32::MAX as usize,
    )
    .await
    .expect("an acknowledged schedule is a queued send");
    assert!(
        matches!(
            &receipt.id,
            bifrost_types::SubmissionRef::ScheduledUnidentified(token) if token.0 == pq("email-old")
        ),
        "{receipt:?}"
    );
    assert_eq!(
        receipt
            .staging
            .as_ref()
            .and_then(|staging| staging.email.clone()),
        Some(bifrost_types::ObjectId(pq("email-old")))
    );
}

#[tokio::test]
async fn submission_regression_immediate_draft_uses_identity_and_implicit_state() {
    let mut transport = SendTransport::new(false, false, true, false);
    transport.implicit_email_state = Some("email-after-draft-send");
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-created-state".into()).await;

    let sent = draft_send(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        None,
        0,
    )
    .await
    .expect("submission succeeds without a post-send probe");

    let calls = transport.calls("EmailSubmission/set");
    let create = &calls[0]["create"]["submit0"];
    assert_eq!(create["identityId"], "identity-primary");
    assert!(create.get("envelope").is_none());
    assert_eq!(sent.id, message_ref("email-old"));
    assert!(matches!(
        sent.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if id.0 == pq("email-old")
    ));
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-after-draft-send")
    );
    assert_eq!(
        transport.method_sequence(),
        vec![
            "EmailSubmission/get",
            "Email/query",
            "Email/get",
            "EmailSubmission/query",
            "Identity/get",
            "Mailbox/get",
            "EmailSubmission/set"
        ]
    );
    // The create is guarded by the state read before the draft.
    assert_eq!(calls[0]["ifInState"], "submission-state");
}

#[tokio::test]
async fn submission_regression_draft_preflight_refuses_stale_or_missing_email() {
    use bifrost_types::{AccountErrorKind, ResourceKind};

    for (missing, keywords, expected) in [
        (
            false,
            Some(serde_json::json!({"$seen": true})),
            AccountErrorKind::Unsupported(AccountOperation::DraftSend),
        ),
        (
            false,
            None,
            AccountErrorKind::Unsupported(AccountOperation::DraftSend),
        ),
        (
            true,
            None,
            AccountErrorKind::NotFound(ResourceKind::Message),
        ),
    ] {
        let mut transport = SendTransport::new(false, false, false, missing);
        transport.draft_keywords = keywords;
        let error = draft_send(
            crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            )
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            bifrost_types::DraftHandle(pq("email-old")),
            None,
            None,
            0,
        )
        .await
        .expect_err("only an existing draft can be submitted");

        assert_eq!(error.kind(), &expected);
        assert_eq!(error.operation(), Some(AccountOperation::DraftSend));
        assert_eq!(
            error.scope(),
            Some(&ErrorScope::Message {
                id: ObjectId(pq("email-old"))
            })
        );
        assert_eq!(
            transport.method_sequence(),
            ["EmailSubmission/get", "Email/query", "Email/get"]
        );
    }
}

/// A receipt id as the send door mints it: a native id of the `primary`
/// test account is qualified with it; an already qualified id is kept.
fn receipt_id(id: &str) -> String {
    if super::super::foreign::parse_object(id).is_some() {
        id.to_owned()
    } else {
        pq(id)
    }
}

fn message_ref(id: &str) -> bifrost_types::SubmissionRef {
    bifrost_types::SubmissionRef::Message(ObjectId(receipt_id(id)))
}

fn correlation_ref(id: &str) -> bifrost_types::SubmissionRef {
    bifrost_types::SubmissionRef::Correlation(bifrost_types::CorrelationToken(receipt_id(id)))
}

/// The receipt id names the submitted Email as a message unless the implicit
/// `Email/set` established it is gone: an applied `save_to_sent = false`
/// destroy, or a `notFound` answer to either the move or the destroy. A
/// refused or unconfirmed outcome leaves the Email possibly in place, so the
/// id stays addressable.
#[tokio::test]
async fn submission_regression_receipt_id_and_warning_agree_on_missing_email() {
    let cases = [
        ("applied", None, message_ref("email-created")),
        ("refused", None, message_ref("email-created")),
        ("unanswered", None, message_ref("email-created")),
        ("notfound", None, correlation_ref("email-created")),
        ("applied", Some(false), correlation_ref("email-created")),
        ("refused", Some(false), message_ref("email-created")),
        ("unanswered", Some(false), message_ref("email-created")),
        ("notfound", Some(false), correlation_ref("email-created")),
    ];
    for (answer, save_to_sent, expected) in cases {
        let receipt = send_with_implicit_answer(answer, save_to_sent).await;
        assert_eq!(receipt.id, expected, "{answer} {save_to_sent:?}");
        if answer == "notfound" && save_to_sent.is_none() {
            let bifrost_types::SentCopy::NotFiled {
                reason: bifrost_types::SentCopyNotFiled::MoveRefused,
                detail: Some(warning),
            } = receipt.sent_copy
            else {
                panic!("a missing Email cannot be filed");
            };
            assert!(warning.message.as_str().contains("was gone"), "{warning:?}");
        }
    }
}

/// A per-call `save_to_sent = Some(false)` is a JMAP provider limit on
/// `draft_send`: the draft is filed to Sent exactly as with `None`, and the
/// receipt reports the filing, so the caller sees the decline was not honoured.
#[tokio::test]
async fn draft_send_files_to_sent_even_when_the_copy_is_declined() {
    let mut transport = SendTransport::new(false, false, true, false);
    transport.implicit_email_state = Some("email-after-draft-send");
    let receipt = draft_send(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        Some(false),
        None,
        0,
    )
    .await
    .expect("submission succeeds");
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if id.0 == pq("email-old")
    ));
    assert_eq!(receipt.id, message_ref("email-old"));
    let sets = transport.calls("EmailSubmission/set");
    assert!(sets[0].get("onSuccessDestroyEmail").is_none());
    assert!(sets[0]["onSuccessUpdateEmail"].is_object());
}

async fn send_with_implicit_answer(
    answer: &'static str,
    save_to_sent: Option<bool>,
) -> bifrost_types::SendReceipt {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-send");
    transport.implicit_answer = answer;
    let mut request = basic_send_request();
    request.save_to_sent = save_to_sent;
    send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        None,
        request,
    )
    .await
    .expect("a committed submission is Ok whatever the implicit Email/set says")
}

#[tokio::test]
async fn send_reports_the_implicit_sent_move_per_item() {
    use bifrost_types::{SentCopy, SentCopyNotFiled};
    assert!(matches!(
        send_with_implicit_answer("refused", None).await.sent_copy,
        SentCopy::NotFiled {
            reason: SentCopyNotFiled::MoveRefused,
            detail: Some(_)
        }
    ));
    assert!(matches!(
        send_with_implicit_answer("method", None).await.sent_copy,
        SentCopy::NotFiled {
            reason: SentCopyNotFiled::MoveRefused,
            detail: Some(_)
        }
    ));
    assert!(matches!(
        send_with_implicit_answer("unanswered", None)
            .await
            .sent_copy,
        SentCopy::Uncertain { .. }
    ));
    // No implicit response at all, though RFC 8621 s7.5 requires one.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_answer = "applied";
    let receipt = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        None,
        basic_send_request(),
    )
    .await
    .expect("submission succeeds");
    assert!(matches!(receipt.sent_copy, SentCopy::Uncertain { .. }));
}

/// Every refused or unconfirmed implicit step names the surviving Email by
/// its owner-qualified message id; an applied step or an explicit
/// `notFound` names nothing.
#[tokio::test]
async fn a_send_names_its_email_when_the_implicit_step_did_not_confirm() {
    use bifrost_types::{StagingAction, StagingOutcome};
    for (answer, save_to_sent, expected) in [
        ("applied", None, None),
        ("notfound", None, None),
        (
            "refused",
            None,
            Some((StagingAction::FileToSent, StagingOutcome::Refused)),
        ),
        (
            "method",
            None,
            Some((StagingAction::FileToSent, StagingOutcome::Refused)),
        ),
        (
            "unanswered",
            None,
            Some((StagingAction::FileToSent, StagingOutcome::Unconfirmed)),
        ),
        ("applied", Some(false), None),
        ("notfound", Some(false), None),
        (
            "refused",
            Some(false),
            Some((StagingAction::Destroy, StagingOutcome::Refused)),
        ),
        (
            "unanswered",
            Some(false),
            Some((StagingAction::Destroy, StagingOutcome::Unconfirmed)),
        ),
    ] {
        let receipt = send_with_implicit_answer(answer, save_to_sent).await;
        let got = receipt
            .staging
            .as_ref()
            .map(|staging| (staging.action, staging.outcome));
        assert_eq!(got, expected, "{answer} {save_to_sent:?}");
        if let Some(staging) = receipt.staging {
            assert_eq!(
                staging.email,
                Some(bifrost_types::ObjectId(pq("email-created")))
            );
        }
    }
}

#[tokio::test]
async fn a_declined_sent_copy_is_not_requested_whatever_the_destroy_answer() {
    for answer in ["applied", "refused", "unanswered"] {
        let receipt = send_with_implicit_answer(answer, Some(false)).await;
        assert!(
            matches!(receipt.sent_copy, bifrost_types::SentCopy::NotRequested),
            "{answer}: {:?}",
            receipt.sent_copy
        );
        assert!(receipt.draft_discard.is_none());
    }
}

#[tokio::test]
async fn raw_and_draft_sends_report_a_refused_sent_move() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-raw-send");
    transport.implicit_answer = "refused";
    let raw = send_raw_message(
        (crate::sync::registry::Slot::from_test(send_account(transport), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        Bytes::from_static(b"raw message"),
        None,
    )
    .await
    .expect("submission succeeds");
    assert!(matches!(
        raw.sent_copy,
        bifrost_types::SentCopy::NotFiled {
            reason: bifrost_types::SentCopyNotFiled::MoveRefused,
            ..
        }
    ));
    let staging = raw.staging.expect("the imported Email is named");
    assert_eq!(
        staging.email,
        Some(bifrost_types::ObjectId(pq("email-created")))
    );
    assert_eq!(staging.action, bifrost_types::StagingAction::FileToSent);

    // A scheduled draft send carries the schedule handle as its id, so the
    // staging record is the only place the submitted draft is named.
    for scheduled in [
        None,
        Some(std::time::SystemTime::now() + std::time::Duration::from_secs(600)),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.implicit_email_state = Some("email-after-draft-send");
        transport.implicit_answer = "refused";
        let draft = draft_send(
            (crate::sync::registry::Slot::from_test(send_account(transport), send_state_map()))
                .view::<crate::core::capability::Submission>()
                .unwrap(),
            bifrost_types::DraftHandle(pq("email-old")),
            None,
            scheduled,
            3600,
        )
        .await
        .expect("submission succeeds");
        assert!(matches!(
            draft.sent_copy,
            bifrost_types::SentCopy::NotFiled {
                reason: bifrost_types::SentCopyNotFiled::MoveRefused,
                ..
            }
        ));
        assert_eq!(
            matches!(draft.id, bifrost_types::SubmissionRef::Scheduled(_)),
            scheduled.is_some()
        );
        let staging = draft.staging.expect("the submitted draft is named");
        assert_eq!(
            staging.email,
            Some(bifrost_types::ObjectId(pq("email-old")))
        );
        assert_eq!(staging.outcome, bifrost_types::StagingOutcome::Refused);
    }
}

#[tokio::test]
async fn separate_submission_account_routes_receipts_and_drafts() {
    use bifrost_types::{DraftHandle, SentCopy, SubmissionRef};

    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-send");
    let primary = send_account(transport.clone());
    let submission = crate::account::Account::new(primary.client().clone(), "shared");
    let mut registry = crate::sync::registry::Registry::new(primary);
    registry.install_submission(submission);
    let submission = registry.families.submission.clone().unwrap();
    let mail = submission.view::<crate::core::capability::Mail>().unwrap();

    let created = draft_create(mail.clone(), bifrost_types::DraftPatch::default())
        .await
        .unwrap();
    let draft = created.id().unwrap().clone();
    let saved = draft_update(
        mail.clone(),
        Some(submission.clone()),
        draft.clone(),
        bifrost_types::DraftPatch::default().into(),
    )
    .await
    .unwrap();
    assert_eq!(saved.draft.id(), Some(&draft));
    let expected = super::super::foreign::encode_object("shared", "email-created");
    let ordinary = send_message(submission.clone(), 0, None, basic_send_request())
        .await
        .unwrap();
    let SubmissionRef::Message(id) = ordinary.id.clone() else {
        panic!("the receipt should name an Email");
    };
    let raw = send_raw_message(submission.clone(), Bytes::from_static(b"raw message"), None)
        .await
        .unwrap();
    let from_draft = draft_send(submission.clone(), draft.clone(), None, None, 0)
        .await
        .unwrap();
    for receipt in [ordinary, raw, from_draft] {
        assert_eq!(receipt.id, message_ref(&expected));
        assert!(matches!(
            receipt.sent_copy,
            SentCopy::Filed { id: Some(id) } if id.0 == expected
        ));
    }
    assert_eq!(draft, DraftHandle(expected));
    assert_eq!(
        registry.object(&draft.0).map(|slot| slot.id_str()),
        Some("shared")
    );
    // An unqualified id names no account at all, not the primary's.
    assert!(registry.object("email-created").is_none());
    assert_eq!(registry.shared().count(), 0);

    let before = transport.calls("Email/set").len();
    let wrong = super::super::foreign::encode_object("other", "email-created");
    assert!(
        draft_discard(mail.clone(), Some(submission.clone()), DraftHandle(wrong))
            .await
            .is_err()
    );
    assert_eq!(transport.calls("Email/set").len(), before);
    draft_discard(mail, Some(submission.clone()), draft)
        .await
        .unwrap();
    let destroy = transport.calls("Email/set").last().unwrap().clone();
    assert_eq!(destroy["destroy"], serde_json::json!(["email-created"]));
    // Guarded by the state of the read that proved it a draft.
    assert!(destroy["ifInState"].is_string(), "{destroy}");

    let mut scheduled = basic_send_request();
    scheduled.scheduled =
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
    let SubmissionRef::Scheduled(handle) =
        send_message(submission.clone(), usize::MAX, None, scheduled)
            .await
            .unwrap()
            .id
    else {
        panic!("the receipt should name a scheduled submission");
    };
    assert_eq!(
        handle.0,
        super::super::foreign::encode_object("shared", "new-submission")
    );
    let original = bifrost_types::ScheduledSendHandle(super::super::foreign::encode_object(
        "shared",
        "old-submission",
    ));
    let replacement = reschedule_send(
        submission.clone(),
        usize::MAX,
        original,
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_900),
    )
    .await
    .unwrap();
    assert_eq!(replacement, handle);
    cancel_scheduled_send(submission, replacement)
        .await
        .unwrap();
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(
        sets.last().unwrap()["update"]["new-submission"]["undoStatus"],
        "canceled"
    );

    let read = crate::sync::hydrate::stream(
        Arc::new(registry),
        Box::pin(futures::stream::iter([id, ObjectId(pq("email-created"))])),
        bifrost_types::Projection::FlagsOnly,
    );
    let _events = read.collect::<Vec<_>>().await;
    let gets = transport.calls("Email/get");
    for (get, account) in gets[gets.len() - 2..].iter().zip(["primary", "shared"]) {
        assert_eq!(get["accountId"], account);
        assert_eq!(get["ids"], serde_json::json!(["email-created"]));
    }
}

/// A send whose From is the shared mailbox's `identity-primary` address,
/// which selects that identity among the mailbox's two.
fn foreign_send_request() -> bifrost_types::SendRequest {
    let mut request = basic_send_request();
    request.from = Some(bifrost_types::Address::bare("identity@example.test"));
    request
}

fn foreign_slot(transport: &SendTransport) -> SubmissionAccount {
    let primary = send_account(transport.clone());
    let shared: MailAccount = crate::sync::registry::Slot::new(primary.client().clone(), "shared");
    crate::sync::registry::Slot::from_test(shared, send_state_map())
        .view::<crate::core::capability::Submission>()
        .unwrap()
}

#[tokio::test]
async fn ambiguous_send_as_is_refused_before_any_write() {
    // Send As overrides an uncovered From with the mailbox's default; a
    // mailbox holding two identities has none, so the send is refused
    // rather than going out under whichever the server listed first.
    let transport = SendTransport::new(false, false, false, false);
    let error = send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::As(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: None,
            hints: Vec::new(),
        }),
        basic_send_request(),
    )
    .await
    .expect_err("an uncovered send-as From is refused");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentitySelection)
    );
    assert_eq!(transport.method_sequence(), ["Identity/get"]);
}

#[tokio::test]
async fn on_behalf_of_send_submits_the_identity_covering_its_author() {
    // The mailbox holds two identities; the consumer's From selects the one
    // that covers it, stays the author, and the delegate becomes Sender.
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = Some(bifrost_types::Address::bare("selected@example.test"));
    send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId("shared".into())),
            self_address: Some(bifrost_types::Address::bare("delegate@example.test")),
            personal: None,
            hints: Vec::new(),
        }),
        request,
    )
    .await
    .expect("on-behalf-of submission succeeds");
    let email = &transport.calls("Email/set")[0]["create"];
    let email = email.as_object().unwrap().values().next().unwrap();
    assert_eq!(email["from"][0]["email"], "selected@example.test");
    assert_eq!(email["sender"][0]["email"], "delegate@example.test");
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(submit["identityId"], "identity-selected");
    assert_eq!(
        submit["envelope"]["mailFrom"]["email"],
        "selected@example.test"
    );
}

#[tokio::test]
async fn on_behalf_of_without_a_discovered_address_names_the_personal_mailbox() {
    // Bearer credentials, no Principals, an opaque login: the delegate is
    // the one mailbox the personal account's identities name, spelled as
    // the server lists it, and the shared author and envelope are untouched.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.identity_rows = Some(serde_json::json!([
        {"id": "identity-primary", "name": "Dee Legate", "email": "Dee.Legate@example.test"},
    ]));
    let mut request = basic_send_request();
    request.from = Some(bifrost_types::Address::bare("shared@example.test"));
    send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: Some(raw_send_slot(&transport)),
            hints: vec!["opaque-login".into()],
        }),
        request,
    )
    .await
    .expect("on-behalf-of submission succeeds");
    let email = &transport.calls("Email/set")[0]["create"];
    let email = email.as_object().unwrap().values().next().unwrap();
    assert_eq!(email["from"][0]["email"], "shared@example.test");
    assert_eq!(email["sender"][0]["email"], "Dee.Legate@example.test");
    assert_eq!(email["sender"][0]["name"], "Dee Legate");
    let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
    assert_eq!(
        submit["envelope"]["mailFrom"]["email"],
        "shared@example.test"
    );
    let gets = transport.calls("Identity/get");
    assert_eq!(gets[0]["accountId"], "primary");
    assert_eq!(gets[1]["accountId"], "shared");
}

/// BITES the refusal order: an on-behalf-of send selecting an identity that
/// is not the shared mailbox's is refused before the personal delegate
/// lookup, whose read would otherwise run first and could mask the refusal.
#[tokio::test]
async fn on_behalf_of_refuses_another_accounts_identity_before_the_delegate_lookup() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = Some(bifrost_types::Address::bare("shared@example.test"));
    request.identity = Some(bifrost_types::IdentityId(pq("identity-primary")));
    let error = send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: Some(raw_send_slot(&transport)),
            hints: vec!["opaque-login".into()],
        }),
        request,
    )
    .await
    .expect_err("the primary's identity is not the shared mailbox's");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentitySelection)
    );
    assert!(
        transport.method_sequence().is_empty(),
        "nothing is read first"
    );
}

#[tokio::test]
async fn on_behalf_of_with_no_provable_delegate_is_refused_before_any_write() {
    // The personal account names two mailboxes, so neither is provably the
    // user's; without a delegate the send would silently lose the
    // delegation the request asked for.
    for personal in [false, true] {
        let transport = SendTransport::new(false, false, false, false);
        let error = send_message(
            foreign_slot(&transport),
            0,
            Some(ForeignSubmission {
                mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId(
                    "shared".into(),
                )),
                self_address: None,
                personal: personal.then(|| raw_send_slot(&transport)),
                hints: Vec::new(),
            }),
            foreign_send_request(),
        )
        .await
        .expect_err("no delegate, no send");
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::IdentitySelection)
        );
        let reads = if personal {
            vec!["Identity/get"]
        } else {
            Vec::new()
        };
        assert_eq!(transport.method_sequence(), reads);
    }
}

#[tokio::test]
async fn an_address_shaped_login_only_corroborates_the_personal_delegate() {
    // The login is not put on the wire as Sender just because it looks like
    // an address; it picks among the personal identities it names.
    let transport = SendTransport::new(false, false, false, false);
    send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: Some(raw_send_slot(&transport)),
            hints: vec!["SELECTED@example.test".into()],
        }),
        foreign_send_request(),
    )
    .await
    .expect("the login names one personal identity");
    let email = &transport.calls("Email/set")[0]["create"];
    let email = email.as_object().unwrap().values().next().unwrap();
    assert_eq!(email["sender"][0]["email"], "selected@example.test");
    // A login naming no identity is not the delegate either.
    let transport = SendTransport::new(false, false, false, false);
    let error = send_message(
        foreign_slot(&transport),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::OnBehalfOf(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: Some(raw_send_slot(&transport)),
            hints: vec!["login@example.test".into()],
        }),
        foreign_send_request(),
    )
    .await
    .expect_err("two personal mailboxes and an unmatched login prove no delegate");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentitySelection)
    );
}

#[tokio::test]
async fn foreign_send_files_its_sent_copy_under_the_foreign_id() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.implicit_email_state = Some("email-after-send");
    let primary = send_account(transport);
    let shared: MailAccount = crate::sync::registry::Slot::new(primary.client().clone(), "shared");
    let receipt = send_message(
        (crate::sync::registry::Slot::from_test(shared.clone(), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::As(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: None,
            hints: Vec::new(),
        }),
        foreign_send_request(),
    )
    .await
    .expect("foreign submission succeeds");
    let expected = super::super::foreign::encode_object("shared", "email-created");
    // The receipt id and the Sent copy agree on ownership: a bare native
    // id would route an id-only reader to the primary account.
    assert_eq!(receipt.id, message_ref(&expected));
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if id.0 == expected
    ));
}

#[tokio::test]
async fn foreign_send_partial_commit_names_the_foreign_email() {
    let transport = SendTransport::new(true, false, false, false);
    let primary = send_account(transport.clone());
    let shared: MailAccount = crate::sync::registry::Slot::new(primary.client().clone(), "shared");
    let error = send_message(
        (crate::sync::registry::Slot::from_test(shared.clone(), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        Some(ForeignSubmission {
            mode: bifrost_types::SendAs::As(bifrost_types::PrincipalId("shared".into())),
            self_address: None,
            personal: None,
            hints: Vec::new(),
        }),
        foreign_send_request(),
    )
    .await
    .expect_err("the rejected submission stays an error");
    let expected = super::super::foreign::encode_object("shared", "email-created");
    assert_eq!(
        error.partial_commit().unwrap().steps()[0].targets(),
        &email_targets(Some(&EmailId::new(expected)))
    );
    // The cleanup destroy still names the native id on the wire.
    let sets = transport.calls("Email/set");
    assert_eq!(sets[1]["destroy"], serde_json::json!(["email-created"]));
}

#[tokio::test]
async fn thread_keyword_patch_batches_at_the_advertised_set_limit() {
    let transport = DeleteThreadTransport::new();
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInSet"] = serde_json::json!(2);
    let client = crate::client::Client::with_transport(
        transport.clone(),
        serde_json::from_value(session).expect("session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());

    set_keyword(
        crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        MutationTarget::Thread(ThreadId(pq("thread-1"))),
        "$seen".into(),
        true,
    )
    .await
    .expect("thread keyword patches honor maxObjectsInSet");

    let calls = transport.calls();
    assert_eq!(
        calls
            .iter()
            .map(|call| call[0].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["Thread/get", "Email/set", "Email/set", "Email/set"]
    );
    assert_eq!(calls[1][1]["update"].as_object().unwrap().len(), 2);
    assert_eq!(calls[2][1]["update"].as_object().unwrap().len(), 2);
    assert_eq!(calls[3][1]["update"].as_object().unwrap().len(), 1);
    for set in &calls[1..] {
        assert!(set[1].get("ifInState").is_none());
    }
}

#[tokio::test]
async fn draft_send_keeps_success_when_the_post_send_state_probe_fails() {
    let transport = SendTransport::new(false, false, true, false);
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-before-send".into()).await;
    let result = draft_send(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        None,
        0,
    )
    .await;

    assert_eq!(
        result.expect("send was committed").id,
        message_ref("email-old")
    );
    assert_eq!(
        transport.method_sequence(),
        vec![
            "EmailSubmission/get",
            "Email/query",
            "Email/get",
            "EmailSubmission/query",
            "Identity/get",
            "Mailbox/get",
            "EmailSubmission/set",
            "Email/get"
        ]
    );
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-before-send")
    );
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1);
    assert!(
        sets[0]["create"][SUBMISSION_CREATE_ID]
            .get("undoStatus")
            .is_none()
    );
}

#[tokio::test]
async fn ambiguous_send_retains_email_and_requires_reconciliation() {
    for reply in ["missing", "decode", "empty", "method"] {
        for raw in [false, true] {
            let mut transport = SendTransport::new(false, false, false, false);
            transport.submission_reply = Some(reply);
            let states = send_state_map();
            let error = if raw {
                send_raw_message(
                    (crate::sync::registry::Slot::from_test(
                        send_account(transport.clone()),
                        Arc::clone(&states),
                    ))
                    .view::<crate::core::capability::Submission>()
                    .unwrap(),
                    Bytes::from_static(b"raw message"),
                    None,
                )
                .await
            } else {
                send_message(
                    (crate::sync::registry::Slot::from_test(
                        send_account(transport.clone()),
                        Arc::clone(&states),
                    ))
                    .view::<crate::core::capability::Submission>()
                    .unwrap(),
                    0,
                    None,
                    basic_send_request(),
                )
                .await
            }
            .expect_err("scripted submission result must fail");
            let destroys = transport
                .calls("Email/set")
                .into_iter()
                .filter(|args| args["destroy"].is_array())
                .count();
            if reply == "method" {
                assert_eq!(destroys, 1, "confirmed method rejection permits cleanup");
            } else {
                assert_eq!(destroys, 0, "ambiguous {reply} must retain the Email");
                assert!(matches!(
                    error.recovery(),
                    bifrost_types::RecoveryClass::Reconcile(_)
                ));
                assert_eq!(
                    error.partial_commit().unwrap().primary().application,
                    Application::Uncertain
                );
                assert_eq!(
                    error.partial_commit().unwrap().steps()[0].effect(),
                    Some(StepEffect::Created)
                );
                assert!(error.partial_commit().unwrap().compensations().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn replacement_failure_preserves_confirmed_cancellation() {
    // Cancellation is verified before replacement so two schedules cannot
    // remain live. Once cancellation is confirmed it cannot be rolled back;
    // failures below therefore return an acknowledged partial outcome that
    // tells the caller the old schedule was canceled and needs reconciling.
    for reply in [
        None,
        Some("missing"),
        Some("decode"),
        Some("empty"),
        Some("method"),
        Some("transport"),
        Some("missing_submission_id"),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.fail_submission = reply != Some("missing_submission_id");
        transport.submission_reply = reply;
        let error = reschedule_send(
            (send_account(transport.clone()))
                .view::<crate::core::capability::Submission>()
                .unwrap(),
            3600,
            bifrost_types::ScheduledSendHandle(pq("old-submission")),
            SystemTime::now() + std::time::Duration::from_secs(60),
        )
        .await
        .expect_err("replacement must fail");
        let sets = transport.calls("EmailSubmission/set");
        assert_eq!(sets.len(), 2);
        assert_eq!(
            sets[0]["update"]["old-submission"]["undoStatus"],
            "canceled"
        );
        assert!(sets[1]["create"].is_object());
        assert_eq!(error.operation(), Some(AccountOperation::RescheduleSend));
        assert_eq!(
            error.partial_commit().unwrap().steps()[0].effect(),
            Some(StepEffect::Cancelled)
        );
        if reply.is_none() || reply == Some("method") {
            assert!(error.recovery().is_terminal());
        } else {
            assert!(error.recovery().requires_reconciliation());
        }
    }
}

#[tokio::test]
async fn failed_send_message_submission_best_effort_destroys_created_email() {
    let transport = SendTransport::new(true, false, false, false);
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-state-before-create".into()).await;
    let result = send_message(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await;

    assert!(
        result.is_err(),
        "the rejected submission must remain an error"
    );
    let sets = transport.calls("Email/set");
    assert_eq!(sets.len(), 2, "create, followed by best-effort destroy");
    assert!(sets[0]["create"].is_object());
    assert_eq!(sets[1]["destroy"], serde_json::json!(["email-created"]));
    assert_eq!(sets[1]["ifInState"], "email-created-state");
    let submissions = transport.calls("EmailSubmission/set");
    assert_eq!(submissions.len(), 1);
    assert!(
        submissions[0]["create"][SUBMISSION_CREATE_ID]
            .get("undoStatus")
            .is_none()
    );
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-deleted-state")
    );
}

/// An acknowledged immediate send whose Email the server named nowhere went
/// out: it is a receipt correlated by the submission id (or a minted token
/// when the submission is unnamed too), never an error inviting a resend and
/// never an empty `ObjectId`. The unattributed filing is unconfirmed, and
/// the staging record warns with no target. The Email is never destroyed.
#[tokio::test]
async fn acknowledged_send_with_an_unnamed_email_is_a_correlated_receipt() {
    for (reply, expected_prefix) in [
        ("missing_email_id", "jmap-submission:"),
        ("missing_both_ids", "jmap-local:"),
    ] {
        for raw in [false, true] {
            let mut transport = SendTransport::new(false, false, false, false);
            transport.submission_reply = Some(reply);
            transport.implicit_email_state = Some("email-after-send");
            let account = crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            )
            .view::<crate::core::capability::Submission>()
            .unwrap();
            let receipt = if raw {
                send_raw_message(account, Bytes::from_static(b"raw message"), None).await
            } else {
                send_message(account, 0, None, basic_send_request()).await
            }
            .expect("an acknowledged submission is a sent message");
            match &receipt.id {
                bifrost_types::SubmissionRef::Correlation(token) => {
                    assert!(token.0.starts_with(expected_prefix), "{token:?}");
                    if reply == "missing_email_id" {
                        assert_eq!(token.0, format!("jmap-submission:{}", pq("new-submission")));
                    }
                }
                other => panic!("{reply} raw={raw}: {other:?}"),
            }
            assert!(
                matches!(receipt.sent_copy, bifrost_types::SentCopy::Uncertain { .. }),
                "{receipt:?}"
            );
            let staging = receipt.staging.expect("the working copy is warned about");
            assert_eq!(staging.email, None);
            assert_eq!(staging.outcome, bifrost_types::StagingOutcome::Unconfirmed);
            assert_eq!(transport.calls("EmailSubmission/set").len(), 1);
            assert!(
                transport
                    .calls("Email/set")
                    .iter()
                    .all(|set| set.get("destroy").is_none())
            );
        }
    }
}

/// Both send doors ask for `createdIds`, and an Email the create answer left
/// unnamed is identified by its entry: the receipt names it and the implicit
/// filing is attributed to it. An entry that disagrees with the submission's
/// echo, or a malformed one, identifies nothing. The double answers
/// `createdIds` only to a request that asked for it, so the identified
/// receipt also proves the ask.
#[tokio::test]
async fn created_ids_name_an_email_the_create_answer_left_unnamed() {
    let send = |transport: &SendTransport, raw: bool| {
        let account = crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            send_state_map(),
        )
        .view::<crate::core::capability::Submission>()
        .unwrap();
        async move {
            if raw {
                send_raw_message(account, Bytes::from_static(b"raw message"), None).await
            } else {
                send_message(account, 0, None, basic_send_request()).await
            }
        }
    };
    for raw in [false, true] {
        let creation = if raw { "i0" } else { "c0" };
        let named: &'static str = if raw {
            r#"{"i0":"email-created","submit0":"new-submission"}"#
        } else {
            r#"{"c0":"email-created","submit0":"new-submission"}"#
        };
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_reply = Some("missing_email_id");
        transport.implicit_email_state = Some("email-after-send");
        transport.created_ids_reply = Some(named);
        let receipt = send(&transport, raw).await.expect("a sent message");
        assert_eq!(
            receipt.id,
            bifrost_types::SubmissionRef::Message(ObjectId(pq("email-created"))),
            "{creation}"
        );
        assert!(
            matches!(receipt.sent_copy, bifrost_types::SentCopy::Filed { .. }),
            "{receipt:?}"
        );
        assert!(receipt.staging.is_none());

        let disagreeing: &'static str = if raw {
            r#"{"i0":"email-other"}"#
        } else {
            r#"{"c0":"email-other"}"#
        };
        let repeated: &'static str = if raw {
            r#"{"i0":"email-created","i0":"email-other"}"#
        } else {
            r#"{"c0":"email-created","c0":"email-other"}"#
        };
        for (reply, echo) in [
            (disagreeing, Some("email-created")),
            (repeated, None),
            (r#"{"c0":42,"i0":42}"#, None),
            ("[]", None),
        ] {
            let mut transport = SendTransport::new(false, false, false, false);
            transport.submission_reply = Some("missing_email_id");
            transport.submission_echo = echo;
            transport.created_ids_reply = Some(reply);
            let error = send(&transport, raw)
                .await
                .expect_err("contradictory evidence identifies nothing");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation
                ),
                "{reply}"
            );
        }
    }
}

/// A scheduled send whose submission and Email were both left unnamed is
/// still a queued send: `ScheduledUnidentified` over a minted token, never a
/// partial error.
#[tokio::test]
async fn a_scheduled_send_naming_neither_id_is_scheduled_unidentified() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("missing_both_ids");
    transport.implicit_email_state = Some("email-after-send");
    let mut request = basic_send_request();
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
    let receipt = send_message(
        crate::sync::registry::Slot::from_test(send_account(transport), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        request,
    )
    .await
    .expect("an acknowledged schedule is a queued send");
    assert!(
        matches!(
            &receipt.id,
            bifrost_types::SubmissionRef::ScheduledUnidentified(token)
                if token.0.starts_with("jmap-local:")
        ),
        "{receipt:?}"
    );
}

/// A submission echoing an Email beside a create the server refused is a
/// contradiction: it stays a partial error that reconciles, with the
/// submission committed and no Email step asserting what the create refused.
#[tokio::test]
async fn a_refused_create_beside_an_acknowledged_submission_records_no_email() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("refused_email");
    transport.submission_echo = Some("email-elsewhere");
    let error = send_message(
        crate::sync::registry::Slot::from_test(send_account(transport), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .expect_err("a contradiction identifies nothing");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Protocol(
            bifrost_types::ProtocolErrorKind::ContractViolation
        )
    );
    let record = error.partial_commit().expect("the submission is recorded");
    assert!(
        record
            .steps()
            .iter()
            .all(|step| step.effect() != Some(StepEffect::Created)),
        "{record:?}"
    );
    assert!(
        record
            .steps()
            .iter()
            .any(|step| step.effect() == Some(StepEffect::Submitted))
    );
}

/// A scheduled send whose Email create named no id but whose submission
/// did is a queued send with its handle, not a partial error. Without an id
/// the implicit filing cannot be attributed: a method that answered is an
/// unconfirmed Sent copy, a method-level refusal proves nothing was filed,
/// and the staging record keeps its warning with no Email to name.
#[tokio::test]
async fn a_scheduled_send_missing_its_email_id_keeps_its_handle() {
    for (implicit_answer, filed_refused) in [("applied", false), ("method", true)] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_reply = Some("missing_email_id");
        transport.implicit_email_state = Some("email-after-send");
        transport.implicit_answer = implicit_answer;
        let states = send_state_map();
        state_cache::set(&states, "primary", "email-state-before-create".into()).await;
        let mut request = basic_send_request();
        request.scheduled =
            Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
        let receipt = send_message(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                Arc::clone(&states),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            usize::MAX,
            None,
            request,
        )
        .await
        .expect("a schedule with a known handle is a queued send");
        assert_eq!(
            receipt.id,
            bifrost_types::SubmissionRef::Scheduled(bifrost_types::ScheduledSendHandle(pq(
                "new-submission"
            )))
        );
        let staging = receipt
            .staging
            .as_ref()
            .expect("the working copy is warned about");
        assert_eq!(staging.email, None);
        assert_eq!(
            staging.outcome,
            if filed_refused {
                bifrost_types::StagingOutcome::Refused
            } else {
                bifrost_types::StagingOutcome::Unconfirmed
            }
        );
        if filed_refused {
            assert!(
                matches!(receipt.sent_copy, bifrost_types::SentCopy::NotFiled { .. }),
                "{receipt:?}"
            );
        } else {
            assert!(
                matches!(receipt.sent_copy, bifrost_types::SentCopy::Uncertain { .. }),
                "{receipt:?}"
            );
            // The unattributed implicit transition is still observed.
            assert_eq!(
                state_cache::guard(&states, "primary").await.as_deref(),
                Some("email-after-send")
            );
        }
    }
}

/// A submission that echoes the `emailId` it submitted identifies the
/// Email when the create answer named none, so the send reports as usual.
#[tokio::test]
async fn a_submission_echoing_its_email_id_identifies_the_sent_email() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("missing_email_id");
    transport.submission_echo = Some("email-created");
    let receipt = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .expect("the echoed id identifies the sent Email");
    assert_eq!(receipt.id, message_ref("email-created"));
}

/// An Email create and a submission naming different Emails identify
/// neither: the send reports the acknowledged contradiction rather than
/// hand back an Email target nobody can vouch for.
#[tokio::test]
async fn a_submission_naming_another_email_is_a_contradiction() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_echo = Some("email-elsewhere");
    let error = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .expect_err("two Email ids for one send");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Protocol(
            bifrost_types::ProtocolErrorKind::ContractViolation
        )
    );
    assert!(error.recovery().requires_reconciliation(), "{error:?}");
}

/// A cancel the server refuses per id names the submission either way, and
/// keeps a vanished schedule apart from one it can no longer withdraw.
#[tokio::test]
async fn a_refused_cancel_tells_a_gone_schedule_from_a_released_one() {
    use bifrost_types::{AccountErrorKind, RequestErrorKind, ResourceKind};
    for (code, expected) in [
        (
            "notFound",
            AccountErrorKind::NotFound(ResourceKind::Message),
        ),
        (
            "cannotUnsend",
            AccountErrorKind::Request(RequestErrorKind::PreconditionFailed),
        ),
    ] {
        let mut transport = SendTransport::new(false, true, false, false);
        transport.cancel_error = code;
        let error = cancel_scheduled_send(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            bifrost_types::ScheduledSendHandle(pq("old-submission")),
        )
        .await
        .expect_err("the cancel was refused");
        assert_eq!(error.kind(), &expected, "{code}: {error:?}");
        assert_eq!(
            error.scope(),
            Some(&ErrorScope::Submission {
                id: ObjectId(pq("old-submission"))
            }),
            "{code}"
        );
        assert!(!error.recovery().requires_reconciliation(), "{code}");
    }
}

/// A draft a pending or final submission already names is not sent again,
/// even while a failed Sent move left `$draft` on it.
#[tokio::test]
async fn draft_send_refuses_a_draft_already_submitted() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_query_ids = vec!["old-submission"];
    let error = draft_send(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        None,
        0,
    )
    .await
    .expect_err("a submitted draft is not sent twice");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::DraftSend)
    );
    assert_eq!(
        transport.method_sequence(),
        [
            "EmailSubmission/get",
            "Email/query",
            "Email/get",
            "EmailSubmission/query"
        ]
    );
}

#[tokio::test]
async fn draft_send_refuses_multiple_from_fields_before_staging_or_submission() {
    for (scheduled, origination) in [
        (None, None),
        (
            Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800)),
            None,
        ),
        (None, Some(pressed_send())),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.draft_from_fields = vec![" other@elsewhere.test", " identity@example.test"];
        let error = draft_send_at(
            crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            )
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            bifrost_types::DraftHandle(pq("email-old")),
            None,
            scheduled,
            origination,
            u32::MAX as usize,
        )
        .await
        .expect_err("a second From field makes the draft author ambiguous");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(transport.uploads().is_empty());
        assert!(transport.calls("Email/import").is_empty());
        assert!(transport.calls("EmailSubmission/set").is_empty());
    }
}

async fn draft_send_against(
    transport: &SendTransport,
) -> Result<bifrost_types::SendReceipt, AccountError> {
    draft_send(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        None,
        0,
    )
    .await
}

async fn draft_send_stamped(
    transport: &SendTransport,
    origination: Option<SystemTime>,
) -> Result<bifrost_types::SendReceipt, AccountError> {
    draft_send_at(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("email-old")),
        None,
        None,
        origination,
        0,
    )
    .await
}

/// 2023-11-14 22:13:20 UTC, the moment the user pressed Send.
fn pressed_send() -> SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000)
}

/// An origination instant sends a staging Email restamped with it, imported
/// and submitted in one request, the import guarded by the state the draft
/// was proved live at, the submission referencing the import; once accepted,
/// the draft is retired.
#[tokio::test]
async fn a_draft_sent_with_an_origination_instant_goes_out_restamped() {
    let transport = SendTransport::new(false, false, false, false);
    let receipt = draft_send_stamped(&transport, Some(pressed_send()))
        .await
        .expect("the restamped draft is sent");

    let uploaded = String::from_utf8(transport.uploads()[0].clone()).unwrap();
    assert!(
        uploaded.contains("Date: Tue, 14 Nov 2023 22:13:20 +0000"),
        "{uploaded}"
    );
    assert!(
        !uploaded.contains("2001"),
        "the stored Date is gone: {uploaded}"
    );
    assert!(
        !uploaded.contains("draft@example.test"),
        "a fresh Message-ID: {uploaded}"
    );
    assert!(uploaded.ends_with("\r\n\r\nbody\r\n"), "{uploaded}");

    let request = transport
        .requests
        .lock()
        .unwrap()
        .iter()
        .find(|calls| calls.iter().any(|call| call[0] == "Email/import"))
        .cloned()
        .expect("an import request");
    let methods = request
        .iter()
        .map(|call| call[0].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(methods, ["Email/import", "EmailSubmission/set"]);
    let import = &request[0][1];
    assert_eq!(import["ifInState"], "email-state");
    let staged = import["emails"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    let keywords = staged["keywords"].as_object().unwrap();
    let link = super::staged_send::staging_keyword(&EmailId::new("email-old"));
    assert!(keywords.contains_key(link.as_str()), "{keywords:?}");
    assert!(
        !keywords.keys().any(|k| k.eq_ignore_ascii_case("$draft")),
        "a staging Email is outside the draft lifecycle"
    );
    let submit = &request[1][1];
    assert_eq!(submit["ifInState"], "submission-state");
    assert_eq!(submit["create"]["submit0"]["emailId"], "#i0");

    let retired = transport
        .calls("Email/set")
        .into_iter()
        .filter(|call| call["destroy"] == serde_json::json!(["email-old"]))
        .collect::<Vec<_>>();
    assert_eq!(retired.len(), 1, "the draft is retired once");
    assert_eq!(retired[0]["ifInState"], "email-state");
    assert!(receipt.draft_discard.is_none());
    assert!(matches!(
        &receipt.id,
        bifrost_types::SubmissionRef::Message(id) if id.0 == pq("email-created")
    ));
}

/// Without an instant the stored Email is submitted as it stands: no
/// download, no import, no retirement.
#[tokio::test]
async fn a_draft_sent_without_an_instant_submits_the_stored_email() {
    let transport = SendTransport::new(false, false, false, false);
    draft_send_stamped(&transport, None)
        .await
        .expect("the draft is sent");
    assert!(transport.uploads().is_empty());
    assert!(transport.calls("Email/import").is_empty());
    assert_eq!(
        transport.calls("EmailSubmission/set")[0]["create"]["submit0"]["emailId"],
        "email-old"
    );
}

/// A refused submission of a staging Email removes it: only this request
/// could have submitted it.
#[tokio::test]
async fn a_refused_restamped_send_removes_its_staging_email() {
    let transport = SendTransport::new(true, false, false, false);
    draft_send_stamped(&transport, Some(pressed_send()))
        .await
        .expect_err("the relay refused the recipients");
    let destroys = transport
        .calls("Email/set")
        .into_iter()
        .filter(|call| call["destroy"].is_array())
        .collect::<Vec<_>>();
    assert_eq!(destroys.len(), 1);
    assert_eq!(destroys[0]["destroy"], serde_json::json!(["email-created"]));
    assert_eq!(destroys[0]["ifInState"], "email-imported-state");
}

/// A submitted staging Email is this draft's send, already accepted (a lost
/// answer, a caller that died before recording it, a rival call that won):
/// the call completes it, retiring the draft, and never submits again.
#[tokio::test]
async fn a_draft_whose_staging_email_was_submitted_completes_without_sending_again() {
    for origination in [None, Some(pressed_send())] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.stagings = vec!["email-staged".into()];
        transport.staging_sent = true;
        let receipt = draft_send_stamped(&transport, origination)
            .await
            .expect("the earlier send is reported");
        assert!(transport.calls("EmailSubmission/set").is_empty());
        assert!(transport.calls("Email/import").is_empty());
        assert!(matches!(
            &receipt.id,
            bifrost_types::SubmissionRef::Message(id) if id.0 == pq("email-staged")
        ));
        assert!(
            transport
                .calls("Email/set")
                .iter()
                .any(|call| call["destroy"] == serde_json::json!(["email-old"])),
            "the leftover draft is retired"
        );
    }
}

/// An unsubmitted staging Email belongs to a request that will never submit
/// it again (or is still in flight); `draft_send` does not reuse it.
#[tokio::test]
async fn an_unsubmitted_staging_email_is_never_reused() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.stagings = vec!["email-staged".into()];
    draft_send_stamped(&transport, Some(pressed_send()))
        .await
        .expect("sent with its own staging Email");
    assert_eq!(
        transport.calls("EmailSubmission/set")[0]["create"]["submit0"]["emailId"],
        "#i0"
    );
}

/// An out-of-range instant is refused before any wire contact, as every
/// provider refuses one RFC 5322 cannot write.
#[tokio::test]
async fn a_draft_send_refuses_an_out_of_range_instant_before_any_wire_contact() {
    let transport = SendTransport::new(false, false, false, false);
    let error = draft_send_stamped(
        &transport,
        Some(std::time::UNIX_EPOCH - std::time::Duration::from_secs(3_000_000_000)),
    )
    .await
    .expect_err("an 1874 instant is out of range");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(_)
    ));
    assert!(transport.method_sequence().is_empty());
}

/// Two sends of one draft: the other caller's submission lands between this
/// call's eligibility query and its create, so the create's `ifInState`
/// answers `stateMismatch`, and the re-run preflight finds the winner and
/// refuses. The message goes out once.
#[tokio::test]
async fn a_draft_send_that_loses_the_race_does_not_send_again() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.create_mismatches = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    transport.mismatch_is_rival_send = true;
    let error = draft_send_against(&transport)
        .await
        .expect_err("the draft was already sent by the winner");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::DraftSend)
    );
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1, "no second guarded create");
    assert_eq!(sets[0]["ifInState"], "submission-state");
    assert_eq!(transport.calls("EmailSubmission/query").len(), 2);
}

/// Unrelated submission traffic moves the state too: the send re-reads and
/// submits again, a bounded number of times, then reports the mismatch.
#[tokio::test]
async fn a_draft_send_retries_past_unrelated_submission_churn() {
    let transport = SendTransport::new(false, false, false, false);
    transport
        .create_mismatches
        .store(2, std::sync::atomic::Ordering::Relaxed);
    draft_send_against(&transport)
        .await
        .expect("the third guarded create lands");
    assert_eq!(transport.calls("EmailSubmission/set").len(), 3);

    let transport = SendTransport::new(false, false, false, false);
    transport
        .create_mismatches
        .store(3, std::sync::atomic::Ordering::Relaxed);
    let error = draft_send_against(&transport)
        .await
        .expect_err("churn past the bound is reported");
    assert!(
        error.partial_commit().is_none(),
        "nothing was sent: {error:?}"
    );
    assert_eq!(transport.calls("EmailSubmission/set").len(), 3);
}

/// An Email create the server answers in neither `created` nor `notCreated`
/// may still have landed, so a draft create is a partial response that
/// reconciles, never the terminal `MissingField` of a create that came back
/// without its id. Beside an acknowledged submission it certainly landed.
#[tokio::test]
async fn an_omitted_email_create_answer_is_a_partial_response() {
    let partial = bifrost_types::AccountErrorKind::Protocol(
        bifrost_types::ProtocolErrorKind::PartialResponse,
    );
    let omitting = || {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_reply = Some("omitted_email");
        transport
    };

    let draft = draft_create(
        crate::sync::registry::Slot::from_test(send_account(omitting()), send_state_map()),
        bifrost_types::DraftPatch::default(),
    )
    .await
    .expect_err("an omitted draft create answer");
    assert_eq!(draft.kind(), &partial, "{draft:?}");
    assert!(draft.recovery().requires_reconciliation(), "{draft:?}");

    let transport = omitting();
    let send = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    // Beside an acknowledged submission the omission proves nothing is
    // missing but the id: the submission referenced the create by its
    // creation id, which resolves only once the Email exists, so the send
    // went out and is a correlated receipt.
    .expect("an omitted Email create answer after an acknowledged submission");
    assert!(
        matches!(send.id, bifrost_types::SubmissionRef::Correlation(_)),
        "{send:?}"
    );
    assert_eq!(transport.calls("Email/set").len(), 1, "no cleanup destroy");

    let raw = send_raw_message(
        (crate::sync::registry::Slot::from_test(send_account(omitting()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        Bytes::from_static(b"raw message"),
        None,
    )
    .await
    .expect("an omitted Email import answer after an acknowledged submission");
    assert!(
        matches!(raw.id, bifrost_types::SubmissionRef::Correlation(_)),
        "{raw:?}"
    );
}

/// A proven send refusal leaves unidentified or unproven working copies
/// as residual evidence, without gating retry or destroying the Email.
#[tokio::test]
async fn a_refused_send_records_an_unidentified_email_without_gating_the_retry() {
    for raw in [false, true] {
        for reply in ["missing_email_id", "omitted_email"] {
            let mut transport = SendTransport::new(true, false, false, false);
            transport.submission_reply = Some(reply);
            let slot = (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap();
            let error = if raw {
                send_raw_message(slot, Bytes::from_static(b"raw message"), None).await
            } else {
                send_message(slot, 0, None, basic_send_request()).await
            }
            .expect_err("the submission was refused");
            assert!(
                transport
                    .calls("Email/set")
                    .iter()
                    .all(|call| call.get("destroy").is_none()),
                "{reply}: nothing unidentified is destroyed"
            );
            let record = error.partial_commit().expect("the Email leg is recorded");
            assert_eq!(record.primary().application, Application::NotApplied);
            let step = &record.steps()[0];
            assert_eq!(step.effect(), Some(StepEffect::Created));
            assert!(step.targets().refs.is_empty() && !step.targets().complete);
            assert_eq!(step.replay(), bifrost_types::StepReplay::AuxiliaryResidual);
            match (reply, step.outcome()) {
                ("missing_email_id", bifrost_types::StepOutcome::Committed)
                | (
                    "omitted_email",
                    bifrost_types::StepOutcome::Failed {
                        application: Application::Uncertain,
                        ..
                    },
                ) => {}
                _ => panic!("{reply}: {step:?}"),
            }
            assert_eq!(record.plan().residual, vec![step.id()]);
            assert!(record.plan().gating.is_empty(), "{reply}: {record:?}");
            assert_eq!(error.recovery(), error.leg_recovery());
        }
    }
}

/// A refused send whose Email create answered no id has the Email named
/// from `createdIds`, so the user can find the working copy, and it is still
/// never destroyed: only an id the create's own answer named is cleaned up.
/// The refusal stays a retryable refusal.
#[tokio::test]
async fn a_refused_send_names_its_email_from_created_ids_without_destroying_it() {
    for raw in [false, true] {
        let listed: &'static str = if raw {
            r#"{"i0":"email-created"}"#
        } else {
            r#"{"c0":"email-created"}"#
        };
        let mut transport = SendTransport::new(true, false, false, false);
        transport.submission_reply = Some("missing_email_id");
        transport.created_ids_reply = Some(listed);
        let slot = crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            send_state_map(),
        )
        .view::<crate::core::capability::Submission>()
        .unwrap();
        let error = if raw {
            send_raw_message(slot, Bytes::from_static(b"raw message"), None).await
        } else {
            send_message(slot, 0, None, basic_send_request()).await
        }
        .expect_err("the submission was refused");
        assert!(
            transport
                .calls("Email/set")
                .iter()
                .all(|call| call.get("destroy").is_none()),
            "{raw}: an Email named only by createdIds is never destroyed"
        );
        let record = error
            .partial_commit()
            .expect("the created Email is recorded");
        assert_eq!(record.primary().application, Application::NotApplied);
        let step = &record.steps()[0];
        assert_eq!(step.effect(), Some(StepEffect::Created));
        assert!(
            step.targets().complete && format!("{:?}", step.targets()).contains("email-created"),
            "{raw}: {record:?}"
        );
        assert!(record.plan().gating.is_empty(), "{raw}: {record:?}");
    }
}

/// A submission refusal beside a `createdIds` entry for the submission is
/// contradicted by the server's own record of a create: the send may be
/// queued, so it is uncertain and its Email is not cleaned up. A map that
/// is not an object names no submission and leaves the refusal standing;
/// as identity evidence for the Email it is contradictory, so the Email is
/// not cleaned up either.
#[tokio::test]
async fn a_refusal_beside_a_listed_submission_is_uncertain() {
    for (listed, uncertain) in [
        (r#"{"submit0":"new-submission","c0":"email-created"}"#, true),
        (r#"{"submit0":42,"c0":"email-created"}"#, true),
        ("[]", false),
    ] {
        let mut transport = SendTransport::new(true, false, false, false);
        transport.created_ids_reply = Some(listed);
        let error = send_message(
            crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            )
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            0,
            None,
            basic_send_request(),
        )
        .await
        .expect_err("not a success");
        let destroyed = transport
            .calls("Email/set")
            .iter()
            .any(|call| call.get("destroy").is_some());
        assert!(!destroyed, "{listed}: {error:?}");
        let record = error.partial_commit().expect("a record");
        let expected = if uncertain {
            Application::Uncertain
        } else {
            Application::NotApplied
        };
        assert_eq!(record.primary().application, expected, "{listed}");
    }
    // The same refusal with no map cleans up the Email its answer named.
    let transport = SendTransport::new(true, false, false, false);
    send_message(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .expect_err("refused");
    assert!(
        transport
            .calls("Email/set")
            .iter()
            .any(|call| call.get("destroy").is_some())
    );
}

/// A scheduled send whose submission create answered no id takes its handle
/// from the `createdIds` entry for `submit0`; an entry that disagrees with
/// the answer, or an empty one, names no handle and the send stays a queued
/// `ScheduledUnidentified`.
#[tokio::test]
async fn a_scheduled_send_recovers_its_handle_from_created_ids() {
    let schedule = |reply: &'static str, created_ids: &'static str| {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_reply = Some(reply);
        transport.implicit_email_state = Some("email-after-send");
        transport.created_ids_reply = Some(created_ids);
        let mut request = basic_send_request();
        request.scheduled =
            Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
        async move {
            send_message(
                crate::sync::registry::Slot::from_test(send_account(transport), send_state_map())
                    .view::<crate::core::capability::Submission>()
                    .unwrap(),
                usize::MAX,
                None,
                request,
            )
            .await
            .expect("an acknowledged schedule is a queued send")
            .id
        }
    };
    assert_eq!(
        schedule(
            "missing_submission_id",
            r#"{"submit0":"listed-submission"}"#
        )
        .await,
        bifrost_types::SubmissionRef::Scheduled(bifrost_types::ScheduledSendHandle(pq(
            "listed-submission"
        )))
    );
    assert_eq!(
        schedule("named", r#"{"submit0":"new-submission"}"#).await,
        bifrost_types::SubmissionRef::Scheduled(bifrost_types::ScheduledSendHandle(pq(
            "new-submission"
        )))
    );
    for (reply, created_ids) in [
        ("named", r#"{"submit0":"other-submission"}"#),
        ("missing_submission_id", r#"{"submit0":""}"#),
    ] {
        let id = schedule(reply, created_ids).await;
        assert!(
            matches!(id, bifrost_types::SubmissionRef::ScheduledUnidentified(_)),
            "{created_ids}: {id:?}"
        );
    }
}

#[tokio::test]
async fn failed_raw_send_submission_best_effort_destroys_imported_email() {
    let transport = SendTransport::new(true, false, false, false);
    let states = send_state_map();
    state_cache::set(&states, "primary", "email-state-before-import".into()).await;
    let result = send_raw_message(
        (crate::sync::registry::Slot::from_test(
            send_account(transport.clone()),
            Arc::clone(&states),
        ))
        .view::<crate::core::capability::Submission>()
        .unwrap(),
        Bytes::from_static(b"raw message"),
        None,
    )
    .await;

    assert!(
        result.is_err(),
        "the rejected submission must remain an error"
    );
    let imports = transport.calls("Email/import");
    assert_eq!(imports.len(), 1);
    let destroys = transport.calls("Email/set");
    assert_eq!(destroys.len(), 1, "the imported email is destroyed");
    assert_eq!(destroys[0]["destroy"], serde_json::json!(["email-created"]));
    assert_eq!(destroys[0]["ifInState"], "email-imported-state");
    let submissions = transport.calls("EmailSubmission/set");
    assert_eq!(submissions.len(), 1);
    assert!(
        submissions[0]["create"][SUBMISSION_CREATE_ID]
            .get("undoStatus")
            .is_none()
    );
    assert_eq!(
        state_cache::guard(&states, "primary").await.as_deref(),
        Some("email-deleted-state")
    );
}

#[tokio::test]
async fn created_draft_with_missing_email_id_is_an_unidentified_success() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("missing_email_id");
    let created = draft_create(
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()),
        bifrost_types::DraftPatch::default(),
    )
    .await
    .expect("the draft was saved; a missing id never becomes a failure");

    crate::sync::error::assert_unidentified_create(&created);
}

#[tokio::test]
async fn scheduled_send_omits_server_owned_undo_status() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.save_to_sent = Some(false);
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
    let result = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        request,
    )
    .await;

    assert_eq!(
        result.expect("scheduled send was committed").id,
        bifrost_types::SubmissionRef::Scheduled(bifrost_types::ScheduledSendHandle(pq(
            "new-submission"
        )))
    );
    let submissions = transport.calls("EmailSubmission/set");
    assert_eq!(submissions.len(), 1);
    let create = &submissions[0]["create"][SUBMISSION_CREATE_ID];
    assert!(create.get("undoStatus").is_none());
    assert!(create["envelope"]["mailFrom"]["parameters"]["holduntil"].is_string());
}

/// A scheduled send that declines its Sent copy keeps its Email, held, so
/// the schedule can still be moved: created without `$draft`, carrying the
/// hold keyword and the digest of the Message-ID minted for it and its
/// Drafts mailbox, and submitted with no `onSuccess*` action at all.
#[tokio::test]
async fn a_scheduled_send_without_a_sent_copy_holds_its_email() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.save_to_sent = Some(false);
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
    let receipt = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        request,
    )
    .await
    .expect("scheduled send was committed");
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::NotRequested
    ));
    assert!(receipt.staging.is_none());

    let submissions = transport.calls("EmailSubmission/set");
    assert_eq!(submissions.len(), 1);
    assert!(submissions[0].get("onSuccessDestroyEmail").is_none());
    assert!(submissions[0].get("onSuccessUpdateEmail").is_none());

    let create = transport.calls("Email/set")[0]["create"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let message_id = create["messageId"][0]
        .as_str()
        .expect("a minted Message-ID");
    let [hold, digest] =
        super::held_send::hold_keywords(message_id, &crate::mailbox::MailboxId::new("drafts"));
    assert_eq!(
        create["keywords"],
        serde_json::json!({hold.as_str(): true, digest.as_str(): true})
    );
    assert_eq!(create["mailboxIds"], serde_json::json!({"drafts": true}));
}

/// An acknowledged scheduled send whose submission answer names no id is a
/// queued send without a handle, not a failure: the receipt says it was
/// scheduled, and the Sent copy and staging outcome of the implicit
/// `Email/set` still reach the consumer.
#[tokio::test]
async fn acknowledged_scheduled_send_with_missing_submission_id_is_scheduled_unidentified() {
    for (implicit_answer, staged) in [("applied", false), ("refused", true)] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_reply = Some("missing_submission_id");
        transport.implicit_email_state = Some("email-after-send");
        transport.implicit_answer = implicit_answer;
        let mut request = basic_send_request();
        request.scheduled =
            Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));

        let receipt = send_message(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            usize::MAX,
            None,
            request,
        )
        .await
        .expect("an acknowledged schedule is a queued send");

        assert!(
            matches!(
                &receipt.id,
                bifrost_types::SubmissionRef::ScheduledUnidentified(token)
                    if token.0 == pq("email-created")
            ),
            "{receipt:?}"
        );
        assert_eq!(transport.calls("EmailSubmission/set").len(), 1);
        assert!(transport.calls("Email/set")[0].get("destroy").is_none());
        // The implicit filing is reported as for any send.
        assert!(
            matches!(
                (&receipt.sent_copy, staged),
                (bifrost_types::SentCopy::Filed { .. }, false)
                    | (bifrost_types::SentCopy::NotFiled { .. }, true)
            ),
            "{receipt:?}"
        );
        match receipt.staging.as_ref() {
            Some(staging) => {
                assert!(staged, "{receipt:?}");
                assert_eq!(
                    staging.email,
                    Some(bifrost_types::ObjectId(pq("email-created")))
                );
            }
            None => assert!(!staged, "the refused filing must be staged: {receipt:?}"),
        }
    }
}

#[tokio::test]
async fn draft_create_stores_the_selected_identity_as_from() {
    let transport = SendTransport::new(false, false, false, false);
    let mail =
        crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map());
    let mut patch = bifrost_types::DraftPatch::default();
    patch.identity = Some(bifrost_types::IdentityId(pq("identity-selected")));

    let _created = draft_create(mail, patch).await.unwrap();

    let calls = transport.calls("Email/set");
    let create = calls[0]["create"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    assert_eq!(create["from"][0]["email"], "selected@example.test");
}

#[tokio::test]
async fn scheduled_send_uses_the_selected_identity_when_from_is_absent() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = None;
    request.identity = Some(bifrost_types::IdentityId(pq("identity-selected")));
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));

    let result = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        request,
    )
    .await;

    assert!(result.is_ok());
    assert_eq!(
        transport.method_sequence(),
        vec![
            "Identity/get",
            "Mailbox/get",
            "Email/set",
            "EmailSubmission/set"
        ]
    );
    // A selected identity is read by id, never through a full listing.
    let identities = transport.calls("Identity/get");
    assert_eq!(
        identities[0]["ids"],
        serde_json::json!(["identity-selected"])
    );
    let emails = transport.calls("Email/set");
    let email_create = emails[0]["create"]
        .as_object()
        .and_then(|creates| creates.values().next())
        .expect("Email/create entry");
    assert_eq!(email_create["from"][0]["email"], "selected@example.test");
    let submissions = transport.calls("EmailSubmission/set");
    let create = &submissions[0]["create"][SUBMISSION_CREATE_ID];
    assert_eq!(
        create["envelope"]["mailFrom"]["email"],
        "selected@example.test"
    );
    assert!(create["envelope"]["mailFrom"]["parameters"]["holduntil"].is_string());
    assert_eq!(create["identityId"], "identity-selected");
}

#[tokio::test]
async fn send_writes_the_origination_date_as_sent_at_and_leaves_it_to_the_server_otherwise() {
    for (origination, expected) in [
        (
            Some(
                std::time::UNIX_EPOCH
                    + std::time::Duration::from_secs(1_000_000_000)
                    + std::time::Duration::from_millis(750),
            ),
            Some("2001-09-09T01:46:40Z"),
        ),
        (None, None),
    ] {
        let transport = SendTransport::new(false, false, false, false);
        let mut request = basic_send_request();
        request.origination_date = origination;
        send_message(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            3600,
            None,
            request,
        )
        .await
        .expect("send");
        let emails = transport.calls("Email/set");
        let email_create = emails[0]["create"]
            .as_object()
            .and_then(|creates| creates.values().next())
            .expect("Email/create entry");
        assert_eq!(email_create["sentAt"].as_str(), expected);
    }
}

#[tokio::test]
async fn send_writes_a_caller_message_id_bare_and_refuses_a_bad_one_before_the_wire() {
    for (given, expected) in [
        (
            Some("<journal.7@client.test>"),
            Some("journal.7@client.test"),
        ),
        (None, None),
    ] {
        let transport = SendTransport::new(false, false, false, false);
        let mut request = basic_send_request();
        request.message_id = given.map(str::to_owned);
        send_message(
            (crate::sync::registry::Slot::from_test(
                send_account(transport.clone()),
                send_state_map(),
            ))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
            3600,
            None,
            request,
        )
        .await
        .expect("send");
        let emails = transport.calls("Email/set");
        let email_create = emails[0]["create"]
            .as_object()
            .and_then(|creates| creates.values().next())
            .expect("Email/create entry");
        match expected {
            Some(id) => assert_eq!(email_create["messageId"], serde_json::json!([id])),
            None => assert!(email_create.get("messageId").is_none()),
        }
    }
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.message_id = Some("no-at-sign".to_owned());
    let error = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        None,
        request,
    )
    .await
    .expect_err("an id without @ is refused");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert!(transport.method_sequence().is_empty());
}

#[tokio::test]
async fn send_refuses_an_out_of_range_origination_date_before_any_wire_contact() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.origination_date =
        Some(std::time::UNIX_EPOCH - std::time::Duration::from_secs(3_000_000_000));
    let error = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        None,
        request,
    )
    .await
    .expect_err("an 1874 origination date is out of RFC 5322 range");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert!(transport.method_sequence().is_empty());
}

#[tokio::test]
async fn scheduled_send_does_not_guess_an_identity_when_none_is_selected() {
    // JMAP names no default identity. With two identities and no own
    // address to corroborate one, the send is refused before any write
    // rather than scheduled under whichever row the server listed first.
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = None;
    request.identity = None;
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));

    let error = super::submission::send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        Vec::new(),
        request,
    )
    .await
    .expect_err("no identity can be chosen");

    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::IdentitySelection)
    );
    assert_eq!(transport.method_sequence(), ["Identity/get"]);
}

#[tokio::test]
async fn scheduled_send_without_from_or_identity_uses_the_users_own_identity() {
    let transport = SendTransport::new(false, false, false, false);
    let mut request = basic_send_request();
    request.from = None;
    request.scheduled = Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800));
    send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        None,
        request,
    )
    .await
    .expect("scheduled as the user");
    let create = &transport.calls("EmailSubmission/set")[0]["create"][SUBMISSION_CREATE_ID];
    assert_eq!(create["identityId"], "identity-primary");
    assert_eq!(
        create["envelope"]["mailFrom"]["email"],
        "identity@example.test"
    );
}

#[tokio::test]
async fn reschedule_cancels_before_creating_and_preserves_the_email() {
    let transport = SendTransport::new(false, false, false, false);
    let result = reschedule_send(
        (send_account(transport.clone()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800),
    )
    .await;

    assert_eq!(
        result.expect("replacement submission was committed"),
        bifrost_types::ScheduledSendHandle(pq("new-submission"))
    );
    assert_eq!(
        transport.method_sequence(),
        // A schedule that is not held is claimed before its cancel and the
        // claim moves to dispatching after it (`filed_send`).
        vec![
            "EmailSubmission/get",
            "Email/get",
            "Email/set",
            "EmailSubmission/set",
            "Email/get",
            "Email/set",
            "EmailSubmission/query",
            "Email/get",
            "EmailSubmission/set"
        ]
    );
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 2);
    assert!(sets[0]["update"]["old-submission"].is_object());
    assert!(sets[0].get("create").is_none());
    // The replacement is guarded by the state the cancel produced.
    assert_eq!(sets[1]["ifInState"], "submission-state-after");
    assert!(
        sets[1]["create"][SUBMISSION_CREATE_ID]
            .get("undoStatus")
            .is_none()
    );
    assert!(sets[1].get("update").is_none());
}

async fn reschedule_against(
    transport: &SendTransport,
) -> Result<bifrost_types::ScheduledSendHandle, AccountError> {
    reschedule_send(
        (send_account(transport.clone()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800),
    )
    .await
}

fn unrelated_submission_row() -> serde_json::Value {
    serde_json::json!({
        "id": "other-submission",
        "identityId": "identity-other",
        "emailId": "email-other",
        "envelope": {
            "mailFrom": {"email": "other@example.test", "parameters": null},
            "rcptTo": [{"email": "stranger@example.test", "parameters": null}]
        }
    })
}

#[tokio::test]
async fn reschedule_replays_the_requested_rows_identity_and_envelope() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_get = Some((
        serde_json::json!([
            {
                "id": "old-submission",
                "identityId": "identity-old",
                "emailId": "email-old",
                "undoStatus": "pending",
                "envelope": {
                    "mailFrom": {"email": "from@example.test", "parameters": {
                        "HOLDUNTIL": "2099-01-01T00:00:00Z",
                        "ENVID": "old-submission",
                        "RET": "HDRS"
                    }},
                    "rcptTo": [
                        {"email": "to@example.test", "parameters": {"NOTIFY": "FAILURE,DELAY"}},
                        {"email": "cc@example.test", "parameters": null}
                    ]
                }
            },
            unrelated_submission_row()
        ]),
        serde_json::json!([]),
    ));
    reschedule_against(&transport)
        .await
        .expect("replacement submission was committed");

    let email_gets = transport.calls("Email/get");
    assert_eq!(email_gets[0]["ids"], serde_json::json!(["email-old"]));
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 2);
    assert_eq!(
        sets[1]["create"][SUBMISSION_CREATE_ID],
        serde_json::json!({
            "identityId": "identity-old",
            "emailId": "email-old",
            "envelope": {
                "mailFrom": {"email": "from@example.test", "parameters": {
                    "RET": "HDRS",
                    "holduntil": "2100-01-01T00:00:00Z"
                }},
                "rcptTo": [
                    {"email": "to@example.test", "parameters": {"NOTIFY": "FAILURE,DELAY"}},
                    {"email": "cc@example.test", "parameters": null}
                ]
            }
        })
    );
}

#[tokio::test]
async fn reschedule_writes_nothing_unless_the_read_answers_the_requested_submission() {
    let requested = serde_json::json!({
        "id": "old-submission",
        "identityId": "identity-old",
        "emailId": "email-old",
        "undoStatus": "pending",
        "envelope": {
            "mailFrom": {"email": "from@example.test", "parameters": null},
            "rcptTo": [{"email": "to@example.test", "parameters": null}]
        }
    });
    let mut without_identity = requested.clone();
    without_identity
        .as_object_mut()
        .unwrap()
        .remove("identityId");
    let mut empty_identity = requested.clone();
    empty_identity["identityId"] = serde_json::json!("");
    let mut without_recipients = requested.clone();
    without_recipients["envelope"]["rcptTo"] = serde_json::json!([]);
    let mut already_sent = requested.clone();
    already_sent["undoStatus"] = serde_json::json!("final");
    let mut already_canceled = requested.clone();
    already_canceled["undoStatus"] = serde_json::json!("canceled");
    let mut without_status = requested.clone();
    without_status.as_object_mut().unwrap().remove("undoStatus");
    let cases = [
        (
            "already sent",
            serde_json::json!([already_sent]),
            serde_json::json!([]),
            true,
        ),
        (
            "already canceled",
            serde_json::json!([already_canceled]),
            serde_json::json!([]),
            true,
        ),
        (
            "no undoStatus",
            serde_json::json!([without_status]),
            serde_json::json!([]),
            false,
        ),
        (
            "two rows for the id",
            serde_json::json!([requested.clone(), requested.clone()]),
            serde_json::json!([]),
            false,
        ),
        (
            "unrelated only",
            serde_json::json!([unrelated_submission_row()]),
            serde_json::json!([]),
            false,
        ),
        (
            "declared missing",
            serde_json::json!([unrelated_submission_row()]),
            serde_json::json!(["old-submission"]),
            true,
        ),
        (
            "found and notFound",
            serde_json::json!([requested.clone()]),
            serde_json::json!(["old-submission"]),
            false,
        ),
        (
            "no identityId",
            serde_json::json!([without_identity]),
            serde_json::json!([]),
            false,
        ),
        (
            "empty identityId",
            serde_json::json!([empty_identity]),
            serde_json::json!([]),
            false,
        ),
        (
            "no recipients",
            serde_json::json!([without_recipients]),
            serde_json::json!([]),
            false,
        ),
    ];
    for (name, list, not_found, declared_missing) in cases {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.submission_get = Some((list, not_found));
        let error = reschedule_against(&transport).await.expect_err(name);
        assert_eq!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
            ),
            declared_missing,
            "{name}: {error:?}"
        );
        if declared_missing {
            // The vanished object is the scheduled submission, not its Email.
            assert_eq!(
                error.scope(),
                Some(&bifrost_types::ErrorScope::Submission {
                    id: bifrost_types::ObjectId(pq("old-submission"))
                }),
                "{name}"
            );
            assert!(
                !error.permits_absence_inference(bifrost_types::ResourceKind::Message),
                "{name}: a missing submission says nothing about its Email"
            );
        }
        assert!(
            transport.calls("EmailSubmission/set").is_empty(),
            "{name}: nothing is canceled"
        );
    }
}

#[tokio::test]
async fn reschedule_does_not_create_when_cancellation_is_refused() {
    let transport = SendTransport::new(false, true, false, false);
    let result = reschedule_send(
        (send_account(transport.clone()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800),
    )
    .await;

    assert!(result.is_err());
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1, "the replacement is never created");
    assert!(sets[0].get("create").is_none());
}

#[tokio::test]
async fn a_schedule_without_its_email_is_cancel_only_not_gone() {
    let transport = SendTransport::new(false, false, false, true);
    let result = reschedule_send(
        (send_account(transport.clone()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        usize::MAX,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(4_102_444_800),
    )
    .await;

    // The message is still queued: a missing source is a schedule that
    // cannot move, never a send that is gone.
    let error = result.expect_err("the linked Email is gone");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::RescheduleSend),
        "{error:?}"
    );
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::RequestShape)
    );
    assert_eq!(
        error.scope(),
        Some(&bifrost_types::ErrorScope::Submission {
            id: bifrost_types::ObjectId(pq("old-submission"))
        }),
    );
    assert!(!error.permits_absence_inference(bifrost_types::ResourceKind::Message));
    assert_eq!(
        transport.method_sequence(),
        vec!["EmailSubmission/get", "Email/get"]
    );
    assert!(transport.calls("EmailSubmission/set").is_empty());
}

fn held_restore_patch(transport: &SendTransport) -> serde_json::Value {
    let updates = transport.calls("Email/set");
    let restore = updates.last().expect("restore");
    assert_eq!(restore["ifInState"], "email-state");
    restore["update"]["email-old"].clone()
}

async fn cancel_held_against(
    transport: &SendTransport,
) -> Option<Result<bifrost_types::DraftRestoration, bifrost_types::AccountError>> {
    cancel_pending(
        &send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        &crate::email_submission::EmailSubmissionId::new("old-submission"),
        &bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
}

/// A held cancel's transport: the held Email, its own submission the only
/// one naming it, and an implicit Email/set answered for the restore.
fn held_cancel_transport() -> SendTransport {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.held_message_id = Some("held@example.test");
    transport.submission_query_ids = vec!["old-submission"];
    transport.implicit_email_state = Some("email-restored-state");
    transport
}

/// Cancelling a held schedule withdraws it under the EmailSubmission state
/// its own read saw it pending at, and the same cancel carries the restore
/// (`onSuccessUpdateEmail`, applied by the server only if the withdrawal
/// lands): `$draft` on, both hold keywords off. No separate Email write
/// follows, so no crash between withdrawal and restore can leave it held.
#[tokio::test]
async fn cancelling_a_held_schedule_returns_its_email_to_drafts() {
    let transport = held_cancel_transport();
    cancel_scheduled_send(
        send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .expect("the schedule was cancelled");
    assert_eq!(
        transport.method_sequence(),
        vec![
            "EmailSubmission/get",
            "Email/get",
            "EmailSubmission/query",
            "EmailSubmission/set",
        ]
    );
    assert!(transport.calls("Email/set").is_empty());
    let cancel = &transport.calls("EmailSubmission/set")[0];
    assert_eq!(cancel["ifInState"], "submission-state");
    assert_eq!(cancel["update"]["old-submission"]["undoStatus"], "canceled");
    let [hold, digest] = super::held_send::hold_keywords(
        "held@example.test",
        &crate::mailbox::MailboxId::new("drafts"),
    );
    let patch = &cancel["onSuccessUpdateEmail"]["old-submission"];
    assert_eq!(patch["keywords/$draft"], true);
    for keyword in [hold, digest] {
        let path = format!("keywords/{}", keyword.as_str());
        assert!(
            patch.get(&path).is_some_and(serde_json::Value::is_null),
            "{path}: {patch}"
        );
    }
}

/// A schedule whose Email is neither held nor provably filed in Sent is
/// withdrawn under the state its read saw, and its Email keeps its place:
/// a read that cannot see the Email's mailboxes proves no Sent filing.
#[tokio::test]
async fn cancelling_a_schedule_outside_sent_leaves_its_email_in_place() {
    let transport = SendTransport::new(false, false, false, false);
    cancel_scheduled_send(
        send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .expect("the schedule was cancelled");
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0]["ifInState"], "submission-state");
    assert!(sets[0].get("onSuccessUpdateEmail").is_none());
    assert!(transport.calls("Email/set").is_empty());
}

fn filed_transport() -> SendTransport {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.filed = true;
    transport
}

fn markers_of(transport: &SendTransport) -> std::collections::HashSet<String> {
    transport
        .held_markers
        .lock()
        .unwrap()
        .get("email-old")
        .cloned()
        .unwrap_or_default()
}

fn filed_withdrawing(original: &str, minted: u64) -> String {
    format!(
        "$bifrost-withdrawing-0000000000000001-{}-{minted}",
        super::filed_send::submission_hint(&crate::email_submission::EmailSubmissionId::new(
            original
        ))
    )
}

fn assert_returned_to_drafts(update: &serde_json::Value) {
    assert_eq!(update["mailboxIds/sent"], serde_json::Value::Null);
    assert!(update.get("mailboxIds/sent").is_some(), "{update}");
    assert_eq!(update["mailboxIds/drafts"], true);
    assert_eq!(update["keywords/$draft"], true);
}

/// An Outlook user who cancels a scheduled send finds it back in Drafts,
/// whether or not it kept a Sent copy. A filed one is returned after the
/// confirmed withdrawal by an exact-state write that moves it from Sent to
/// Drafts as an editable draft, once a fresh query shows no other
/// submission naming it. A rival keeps it where it is.
#[tokio::test]
async fn cancelling_a_filed_schedule_returns_its_email_to_drafts() {
    let transport = filed_transport();
    let receipt = cancel_scheduled_send(
        send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .expect("the schedule was cancelled");
    assert_eq!(
        receipt,
        bifrost_types::CancelSendReceipt::Withdrawn(bifrost_types::DraftRestoration::Restored)
    );
    assert_eq!(
        &transport.method_sequence()[..4],
        &[
            "EmailSubmission/get",
            "Email/get",
            "Email/set",
            "EmailSubmission/set"
        ]
    );
    let cancel = &transport.calls("EmailSubmission/set")[0];
    assert_eq!(cancel["ifInState"], "submission-state");
    assert!(cancel.get("onSuccessUpdateEmail").is_none());
    let writes = transport.calls("Email/set");
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0]["ifInState"], "email-state");
    assert_returned_to_drafts(&writes[1]["update"]["email-old"]);

    let mut rival = filed_transport();
    rival.submission_query_ids = vec!["rival-submission"];
    cancel_scheduled_send(
        send_account(rival.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .expect("the schedule was cancelled");
    let writes = rival.calls("Email/set");
    assert_eq!(writes.len(), 2);
    assert!(
        writes[1]["update"]["email-old"]
            .get("keywords/$draft")
            .is_none()
    );
}

/// The cancel door that withdrew the very submission a reschedule's
/// withdrawing claim names takes the claim over: it restores the draft and
/// strips the claim in one exact-state write, which the reschedule's swap
/// to dispatching then loses. A claim naming another submission is not its
/// to take.
#[tokio::test]
async fn a_filed_cancel_takes_over_only_its_own_submissions_claim() {
    for (original, taken) in [("old-submission", true), ("another-submission", false)] {
        let transport = filed_transport();
        let withdrawing = filed_withdrawing(original, 1);
        transport.held_markers.lock().unwrap().insert(
            "email-old".into(),
            ["$bifrost-rescheduling".to_owned(), withdrawing.clone()].into(),
        );
        cancel_scheduled_send(
            send_account(transport.clone())
                .view::<crate::core::capability::Submission>()
                .unwrap(),
            bifrost_types::ScheduledSendHandle(pq("old-submission")),
        )
        .await
        .expect("the schedule was cancelled");
        let writes = transport.calls("Email/set");
        assert_eq!(writes.len(), 2 * usize::from(taken), "{original}");
        if taken {
            let update = &writes[1]["update"]["email-old"];
            assert_returned_to_drafts(update);
            assert_eq!(
                writes[0]["update"]["email-old"].get(format!("keywords/{withdrawing}")),
                Some(&serde_json::Value::Null)
            );
            assert!(update.get("keywords/$bifrost-rescheduling").is_some());
            assert!(markers_of(&transport).is_empty());
        }
    }
}

/// A filed reschedule claims its Email under the preflight's exact Email
/// state BEFORE the cancel, so no generic door can strand the message in
/// the window with no pending row; after the confirmed cancel the claim
/// moves to dispatching, and the replacement's own success clears it.
#[tokio::test]
async fn a_filed_reschedule_claims_its_email_before_cancelling() {
    let transport = filed_transport();
    assert_eq!(
        reschedule_against(&transport).await.expect("rescheduled"),
        bifrost_types::ScheduledSendHandle(pq("new-submission"))
    );
    assert_eq!(
        transport.method_sequence(),
        vec![
            "EmailSubmission/get",
            "Email/get",
            "Email/set",
            "EmailSubmission/set",
            "Email/get",
            "Email/set",
            "EmailSubmission/query",
            "Email/get",
            "EmailSubmission/set",
        ]
    );
    let writes = transport.calls("Email/set");
    assert_eq!(writes[0]["ifInState"], "email-state");
    let claim = writes[0]["update"]["email-old"].as_object().unwrap();
    assert_eq!(claim.len(), 2);
    assert_eq!(claim["keywords/$bifrost-rescheduling"], true);
    let withdrawing = claim
        .keys()
        .find(|path| path.starts_with("keywords/$bifrost-withdrawing-"))
        .expect("withdrawing marker");
    let hint = super::filed_send::submission_hint(
        &crate::email_submission::EmailSubmissionId::new("old-submission"),
    );
    assert!(withdrawing.contains(&format!("-{hint}-")), "{withdrawing}");
    let swap = writes[1]["update"]["email-old"].as_object().unwrap();
    assert!(swap[withdrawing].is_null());
    let dispatching = swap
        .iter()
        .find(|(path, value)| path.starts_with("keywords/$bifrost-dispatching-") && **value == true)
        .expect("dispatching marker")
        .0;
    let submissions = transport.calls("EmailSubmission/set");
    assert!(submissions[0].get("onSuccessUpdateEmail").is_none());
    let cleanup = submissions[1]["onSuccessUpdateEmail"]["#submit0"]
        .as_object()
        .unwrap();
    assert!(cleanup[dispatching].is_null());
    assert!(cleanup["keywords/$bifrost-rescheduling"].is_null());
    assert!(markers_of(&transport).is_empty());
}

/// A filed reschedule whose cancel was refused while the original still
/// reads pending releases its claim: the send stays queued and the doors
/// and later reschedules are free again.
#[tokio::test]
async fn a_filed_reschedule_whose_cancel_was_refused_releases_its_claim() {
    let mut transport = filed_transport();
    transport.fail_cancel = true;
    reschedule_against(&transport)
        .await
        .expect_err("the cancel was refused");
    assert_eq!(transport.calls("EmailSubmission/set").len(), 1);
    assert!(markers_of(&transport).is_empty());
}

/// A filed reschedule whose replacement was proven refused, with no rival
/// on its last attempt, returns the withdrawn Email to Drafts and drops its
/// claim. One that found a rival only releases its claim: the rival's own
/// pending row fences the doors, and the message is not offered as a draft.
#[tokio::test]
async fn a_filed_reschedule_refused_after_its_cancel_returns_the_email_to_drafts() {
    let mut transport = filed_transport();
    transport.fail_submission = true;
    reschedule_against(&transport)
        .await
        .expect_err("the replacement was refused");
    let writes = transport.calls("Email/set");
    assert_returned_to_drafts(&writes.last().unwrap()["update"]["email-old"]);
    assert!(markers_of(&transport).is_empty());

    let mut rival = filed_transport();
    rival.submission_query_ids = vec!["rival-submission"];
    reschedule_against(&rival)
        .await
        .expect_err("another submission holds the Email");
    let release = rival.calls("Email/set");
    let update = &release.last().unwrap()["update"]["email-old"];
    assert!(update.get("keywords/$draft").is_none(), "{update}");
    assert!(markers_of(&rival).is_empty());
}

/// Recovery acts on an expired withdrawing claim only once the original
/// submission, found by its hint on a complete page, is settled: final
/// releases the claim. A pending original or a fresh claim is left to its
/// worker.
#[tokio::test]
async fn filed_recovery_releases_only_a_settled_expired_claim() {
    let pending_row = |status: &str| {
        serde_json::json!([{
            "id": "old-submission",
            "emailId": "email-old",
            "undoStatus": status,
        }])
    };
    for (status, minted, released) in [
        ("final", 1, true),
        ("pending", 1, false),
        ("final", u64::MAX / 2, false),
    ] {
        let mut transport = filed_transport();
        transport.stagings = vec!["email-old".into()];
        transport.submission_query_ids = vec!["old-submission"];
        transport.submission_query_total = true;
        transport.submission_get = Some((pending_row(status), serde_json::json!([])));
        transport.held_markers.lock().unwrap().insert(
            "email-old".into(),
            [
                "$bifrost-rescheduling".to_owned(),
                filed_withdrawing("old-submission", minted),
            ]
            .into(),
        );
        let owner = send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap();
        super::filed_send::sweep(&owner, &mut 0).await;
        assert_eq!(
            markers_of(&transport).is_empty(),
            released,
            "{status} {minted}"
        );
        if released {
            let update = &transport.calls("Email/set")[0]["update"]["email-old"];
            assert!(update.get("keywords/$draft").is_none());
        }
    }
}

#[tokio::test]
async fn filed_cancel_intent_recovers_after_withdrawal_and_restart() {
    let mut transport = filed_transport();
    transport.omit_cancel = true;
    cancel_scheduled_send(
        send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .expect_err("the withdrawal answer was lost");
    assert_eq!(
        transport.calls("Email/set").len(),
        1,
        "only the intent landed"
    );
    assert!(
        markers_of(&transport)
            .iter()
            .any(|marker| marker.starts_with("$bifrost-cancelling-"))
    );

    transport.stagings = vec!["email-old".into()];
    transport.submission_query_ids = vec!["old-submission"];
    transport.submission_query_total = true;
    transport.submission_get = Some((
        serde_json::json!([{
            "id": "old-submission", "emailId": "email-old", "undoStatus": "canceled"
        }]),
        serde_json::json!([]),
    ));
    let owner = send_account(transport.clone())
        .view::<crate::core::capability::Submission>()
        .unwrap();
    // Only the original lookup should see the canceled row. The
    // pending-or-final restore query is filtered by the server.
    super::filed_send::sweep(&owner, &mut 0).await;
    let writes = transport.calls("Email/set");
    assert_eq!(writes.len(), 2);
    assert_returned_to_drafts(&writes[1]["update"]["email-old"]);
    assert!(markers_of(&transport).is_empty());
}

#[tokio::test]
async fn explicit_filed_abandonment_releases_unresolved_reschedule_claims() {
    for marker in [
        "$bifrost-dispatching-0000000000000001".to_owned(),
        filed_withdrawing("purged-submission", 1),
    ] {
        let transport = filed_transport();
        transport.held_markers.lock().unwrap().insert(
            "email-old".into(),
            ["$bifrost-rescheduling".to_owned(), marker].into(),
        );
        let mail = send_account(transport.clone());
        let id = crate::email::EmailId::new("email-old");
        assert!(super::filed_send::abandon(&mail, &id).await.unwrap());
        assert!(markers_of(&transport).is_empty());
        assert!(transport.calls("EmailSubmission/set").is_empty());
        let writes = transport.calls("Email/set");
        assert_eq!(writes[0]["ifInState"], "email-state");
        assert_eq!(
            writes[0]["update"]["email-old"].as_object().unwrap().len(),
            2
        );
    }
}

/// A held schedule moves like any other: the same Email is resubmitted at
/// the new time and stays held.
#[tokio::test]
async fn a_held_schedule_is_rescheduled_and_stays_held() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.held_message_id = Some("held@example.test");
    assert_eq!(
        reschedule_against(&transport).await.expect("rescheduled"),
        bifrost_types::ScheduledSendHandle(pq("new-submission"))
    );
    assert_eq!(
        transport.calls("EmailSubmission/set")[1]["create"][SUBMISSION_CREATE_ID]["emailId"],
        "email-old"
    );
    let submissions = transport.calls("EmailSubmission/set");
    let withdrawn = submissions[0]["onSuccessUpdateEmail"]["old-submission"]
        .as_object()
        .unwrap();
    let (withdrawn_path, value) = withdrawn.iter().next().unwrap();
    assert_eq!(value, &true);
    let suffix = withdrawn_path
        .strip_prefix("keywords/$bifrost-withdrawn-")
        .unwrap();
    let (generation, seconds) = suffix.split_once('-').unwrap();
    assert_eq!(generation.len(), 16);
    assert!(u64::from_str_radix(generation, 16).is_ok());
    assert!(seconds.parse::<u64>().is_ok());
    let dispatching_path = format!("keywords/$bifrost-dispatching-{generation}");
    let claims = transport.calls("Email/set");
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0]["ifInState"], "email-state");
    let claim = claims[0]["update"]["email-old"].as_object().unwrap();
    assert_eq!(claim.len(), 2);
    assert_eq!(claim.get(withdrawn_path), Some(&serde_json::Value::Null));
    assert_eq!(
        claim.get(&dispatching_path),
        Some(&serde_json::Value::Bool(true))
    );
    let cleanup = submissions[1]["onSuccessUpdateEmail"]["#submit0"]
        .as_object()
        .unwrap();
    assert_eq!(cleanup.len(), 1);
    assert_eq!(
        cleanup.get(&dispatching_path),
        Some(&serde_json::Value::Null)
    );
}

#[tokio::test]
async fn held_intent_preflight_keeps_the_original_schedule() {
    for marker in [
        "$bifrost-withdrawn-conflict",
        "$bifrost-dispatching-conflict",
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.held_message_id = Some("held@example.test");
        transport
            .held_markers
            .lock()
            .unwrap()
            .insert("email-old".into(), [marker.to_owned()].into());
        let error = reschedule_against(&transport)
            .await
            .expect_err("conflicting intent");
        assert!(error.partial_commit().is_none());
        assert!(transport.calls("EmailSubmission/set").is_empty());
    }
}

#[tokio::test]
async fn held_intent_claim_requires_evidence_and_reads_back_lost_answers() {
    for (withdraw, claim, replaced) in [
        ("refused", "applied", true),
        ("lost-answer", "applied", true),
        ("lost-answer", "lost-answer", true),
        ("unknown-absent", "applied", false),
        ("applied", "lost-race", false),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.held_message_id = Some("held@example.test");
        transport.withdraw_reply = withdraw;
        transport.claim_reply = claim;
        let result = reschedule_against(&transport).await;
        assert_eq!(result.is_ok(), replaced, "{withdraw}, {claim}: {result:?}");
        assert_eq!(
            transport.calls("EmailSubmission/set").len(),
            if replaced { 2 } else { 1 }
        );
        assert_eq!(
            !transport.calls("EmailSubmission/query").is_empty(),
            replaced
        );
        if let Err(error) = result {
            assert_eq!(
                error.partial_commit().unwrap().steps()[0].effect(),
                Some(StepEffect::Cancelled)
            );
        }
    }
}

#[tokio::test]
async fn held_intent_guard_loss_rechecks_for_rivals_before_restoring() {
    let mut transport = SendTransport::new(true, false, false, false);
    transport.held_message_id = Some("held@example.test");
    transport
        .restore_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    transport.cleanup_rival = true;
    reschedule_against(&transport)
        .await
        .expect_err("replacement refused");
    let writes = transport.calls("Email/set");
    assert_eq!(writes.len(), 2, "claim and one refused restore");
    assert_eq!(writes[1]["update"]["email-old"]["keywords/$draft"], true);
    assert_eq!(transport.calls("EmailSubmission/query").len(), 2);
}

/// A reschedule whose own cancel landed and whose replacement was refused
/// returns the held Email to Drafts; the error still records the withdrawn
/// schedule. One that found a rival submission restores nothing.
#[tokio::test]
async fn a_held_reschedule_refused_after_its_cancel_returns_the_email_to_drafts() {
    let mut transport = SendTransport::new(true, false, false, false);
    transport.held_message_id = Some("held@example.test");
    let error = reschedule_against(&transport)
        .await
        .expect_err("the replacement was refused");
    assert_eq!(
        error.partial_commit().unwrap().steps()[0].effect(),
        Some(StepEffect::Cancelled)
    );
    assert_eq!(held_restore_patch(&transport)["keywords/$draft"], true);

    let mut rival = SendTransport::new(false, false, false, false);
    rival.held_message_id = Some("held@example.test");
    rival.submission_query_ids = vec!["rival-submission"];
    reschedule_against(&rival)
        .await
        .expect_err("another submission holds the Email");
    assert_eq!(rival.calls("Email/set").len(), 1, "claim only");
}

/// The restore's outcome is read from the cancel's implicit Email/set, and
/// never turns the landed withdrawal into an error.
#[tokio::test]
async fn a_held_cancel_classifies_its_restore_from_the_implicit_answer() {
    use bifrost_types::DraftRestoration as Restore;
    for (answer, expected) in [
        ("applied", Restore::Restored),
        ("notfound", Restore::Gone),
        ("refused", Restore::Refused),
        ("unanswered", Restore::Unconfirmed),
    ] {
        let mut transport = held_cancel_transport();
        transport.implicit_answer = answer;
        let outcome = cancel_held_against(&transport)
            .await
            .expect("held")
            .expect("the withdrawal landed");
        assert_eq!(outcome, expected, "{answer}");
    }
    // No implicit answer at all: the withdrawal stands, restoration unknown.
    let mut silent = held_cancel_transport();
    silent.implicit_email_state = None;
    let receipt = cancel_scheduled_send(
        send_account(silent)
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
    )
    .await
    .unwrap();
    assert_eq!(
        receipt,
        bifrost_types::CancelSendReceipt::Withdrawn(Restore::Unconfirmed)
    );
}

/// The restore patch rides on the cancel only when the same submission
/// state proves no other pending or final submission names the Email. A
/// rival, or a listing that cannot prove completeness, still gets the
/// guarded cancel, with no patch: the send stops and the Email stays held.
#[tokio::test]
async fn a_held_cancel_beside_another_submission_restores_nothing() {
    for (name, ids, limit) in [
        ("rival", vec!["old-submission", "rival-submission"], None),
        ("clamped", vec!["old-submission"], Some(1)),
    ] {
        let mut transport = held_cancel_transport();
        transport.submission_query_ids = ids;
        transport.submission_query_limit = limit;
        let outcome = cancel_held_against(&transport).await.expect("held");
        assert_eq!(
            outcome.expect("withdrawn"),
            bifrost_types::DraftRestoration::NotAttempted,
            "{name}"
        );
        let cancel = &transport.calls("EmailSubmission/set")[0];
        assert_eq!(cancel["ifInState"], "submission-state", "{name}");
        assert!(cancel.get("onSuccessUpdateEmail").is_none(), "{name}");
    }
}

/// A reschedule restores its held Email only on the LAST attempt's evidence:
/// a clean `stateMismatch` before a proven refusal still restores, while a
/// terminal `stateMismatch` (the write that moved the state may be a rival
/// send) keeps the hold.
#[tokio::test]
async fn a_held_reschedule_restores_only_when_its_last_attempt_proved_no_rival() {
    let mut earlier = SendTransport::new(true, false, false, false);
    earlier.held_message_id = Some("held@example.test");
    earlier
        .create_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    reschedule_against(&earlier)
        .await
        .expect_err("the replacement was refused");
    assert_eq!(held_restore_patch(&earlier)["keywords/$draft"], true);

    let mut terminal = SendTransport::new(false, false, false, false);
    terminal.held_message_id = Some("held@example.test");
    terminal
        .create_mismatches
        .store(9, std::sync::atomic::Ordering::Relaxed);
    reschedule_against(&terminal)
        .await
        .expect_err("the replacement kept meeting a moved state");
    assert_eq!(terminal.calls("Email/set").len(), 1, "claim only");
}

/// Every draft door refuses an Email carrying the hold keyword, even one
/// some writer added `$draft` to: a scheduled send is changed by cancelling
/// or rescheduling it, never edited or sent as a draft beside its schedule.
#[tokio::test]
async fn a_held_email_is_never_sent_as_a_draft() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.draft_keywords = Some(serde_json::json!({
        "$draft": true,
        "$bifrost-held": true
    }));
    let error = draft_send_against(&transport)
        .await
        .expect_err("a held Email is not a draft");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::DraftSend)
    );
    // Refused on the hold itself, before the eligibility query.
    assert_eq!(
        transport.method_sequence(),
        ["EmailSubmission/get", "Email/query", "Email/get"]
    );
}

#[tokio::test]
async fn held_intent_cancel_leaves_an_unresolved_dispatch_held() {
    let transport = held_cancel_transport();
    transport.held_markers.lock().unwrap().insert(
        "email-old".into(),
        ["$bifrost-dispatching-0000000000000001".into()].into(),
    );
    let restore = cancel_held_against(&transport).await.unwrap().unwrap();
    assert_eq!(restore, bifrost_types::DraftRestoration::NotAttempted);
    assert!(
        transport.calls("EmailSubmission/set")[0]
            .get("onSuccessUpdateEmail")
            .is_none()
    );
}

#[tokio::test]
async fn held_intent_sweep_advances_past_an_unresolved_prefix() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.held_message_id = Some("held@example.test");
    transport.stagings = (0..64)
        .map(|i| format!("unresolved-{i}"))
        .chain(["email-old".into()])
        .collect();
    let marker = "$bifrost-withdrawn-0000000000000001-1";
    transport
        .held_markers
        .lock()
        .unwrap()
        .insert("email-old".into(), [marker.into()].into());
    let owner = send_account(transport.clone())
        .view::<crate::core::capability::Submission>()
        .unwrap();
    let mut position = 0;
    super::held_send::sweep(&owner, &mut position).await;
    assert!(transport.calls("Email/set").is_empty());
    super::held_send::sweep(&owner, &mut position).await;
    let queries = transport.calls("Email/query");
    assert_eq!(queries[0]["position"], 0);
    assert_eq!(queries[1]["position"], 64);
    let restore = held_restore_patch(&transport);
    assert_eq!(restore["keywords/$draft"], true);
    assert_eq!(
        restore.get(format!("keywords/{marker}")),
        Some(&serde_json::Value::Null)
    );
    assert_eq!(transport.calls("Email/query").len(), 2);
}

#[tokio::test]
async fn held_intent_sweep_preserves_fresh_conflicting_and_submitted_holds() {
    let old = "$bifrost-withdrawn-0000000000000001-1";
    let dispatching = "$bifrost-dispatching-0000000000000002";
    let fresh = format!("$bifrost-withdrawn-0000000000000002-{}", u64::MAX);
    for (markers, submitted) in [
        (vec![fresh.as_str()], false),
        (vec![old, dispatching], false),
        (vec![dispatching], false),
        (vec![old, "$bifrost-withdrawn-0000000000000002-1"], false),
        (vec![old], true),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.held_message_id = Some("held@example.test");
        transport.stagings = vec!["email-old".into()];
        transport.staging_sent = submitted;
        transport.held_markers.lock().unwrap().insert(
            "email-old".into(),
            markers.into_iter().map(str::to_owned).collect(),
        );
        let owner = send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap();
        super::held_send::sweep(&owner, &mut 0).await;
        assert!(transport.calls("Email/set").is_empty());
    }
}

/// The sweep removes a held Email only once a final submission names it and
/// no pending one does, under the state of the read that verified the hold;
/// a pending, canceled-only or unsubmitted held Email is left alone.
#[tokio::test]
async fn the_sweep_removes_a_held_email_only_once_its_send_went_out() {
    for (statuses, destroyed) in [
        (vec!["final"], true),
        (vec!["final", "pending"], false),
        (vec!["pending"], false),
        (vec!["canceled"], false),
        (vec![], false),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.held_message_id = Some("held@example.test");
        transport.stagings = vec!["email-old".into()];
        transport.held_statuses = statuses.clone();
        super::held_send::sweep(
            &send_account(transport.clone())
                .view::<crate::core::capability::Submission>()
                .unwrap(),
            &mut 0,
        )
        .await;
        let sets = transport.calls("Email/set");
        assert_eq!(!sets.is_empty(), destroyed, "{statuses:?}");
        if destroyed {
            assert_eq!(sets[0]["destroy"], serde_json::json!(["email-old"]));
            assert_eq!(sets[0]["ifInState"], "email-state");
            assert_eq!(
                transport.calls("Email/query")[0]["filter"],
                serde_json::json!({"hasKeyword": super::held_send::HOLD_KEYWORD})
            );
        }
    }

    // An Email carrying the hold keyword that does not verify is never
    // destroyed, whatever its submissions say.
    let mut transport = SendTransport::new(false, false, false, false);
    transport.stagings = vec!["email-old".into()];
    transport.held_statuses = vec!["final"];
    super::held_send::sweep(
        &send_account(transport.clone())
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        &mut 0,
    )
    .await;
    assert!(transport.calls("Email/set").is_empty());
}

/// A preflight read wrote nothing, so an unusable answer to it retries
/// even though the reschedule as a whole is not idempotent.
#[tokio::test]
async fn an_unusable_reschedule_preflight_read_retries() {
    let row = serde_json::json!({
        "id": "old-submission",
        "identityId": "identity-old",
        "emailId": "email-old",
        "undoStatus": "pending",
        "envelope": {
            "mailFrom": {"email": "from@example.test", "parameters": null},
            "rcptTo": [{"email": "to@example.test", "parameters": null}]
        }
    });
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_get = Some((serde_json::json!([row.clone(), row]), serde_json::json!([])));
    let error = reschedule_against(&transport)
        .await
        .expect_err("two rows answer nothing");
    assert!(
        matches!(error.recovery(), bifrost_types::RecoveryClass::Retry(_)),
        "{error:?}"
    );
    assert!(transport.calls("EmailSubmission/set").is_empty());
}

fn racing(concurrent: &'static str) -> SendTransport {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.race = Some(Arc::new(std::sync::Mutex::new(SubmissionRace {
        status: "pending",
        state: "submission-state",
        concurrent: Some(concurrent),
    })));
    transport
}

/// Two reschedules of one send read the same pending row. The other one
/// cancels first, so this one's guarded cancel answers `stateMismatch`; its
/// fresh read sees `canceled` and it refuses instead of creating a second
/// replacement that would send the message twice.
#[tokio::test]
async fn a_reschedule_that_loses_the_race_creates_no_second_replacement() {
    let transport = racing("canceled");
    let error = reschedule_against(&transport)
        .await
        .expect_err("the other reschedule owns the replacement");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
    ));
    // The old submission is canceled, the Email and its replacement live on.
    assert!(!error.permits_absence_inference(bifrost_types::ResourceKind::Message));
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1, "one guarded cancel, no create: {sets:?}");
    assert_eq!(sets[0]["ifInState"], "submission-state");
    assert!(sets[0].get("create").is_none());
    // The stateMismatch is answered by a fresh read (the claim-release
    // check of this filed Email) and the restarted preflight.
    assert_eq!(transport.calls("EmailSubmission/get").len(), 3);
    // Withdrawn by someone else: the claim is not released, it is left for
    // the canceller or recovery.
    assert_eq!(markers_of(&transport).len(), 2);
}

/// Unrelated submission traffic also moves the state. The fresh read finds
/// the schedule still pending and the second guarded cancel goes through.
#[tokio::test]
async fn a_reschedule_retries_its_cancel_after_unrelated_submission_churn() {
    let transport = racing("pending");
    assert_eq!(
        reschedule_against(&transport)
            .await
            .expect("the schedule moves"),
        bifrost_types::ScheduledSendHandle(pq("new-submission"))
    );
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 3, "mismatched cancel, cancel, create");
    assert_eq!(sets[0]["ifInState"], "submission-state");
    assert_eq!(sets[1]["ifInState"], "submission-state-moved");
    assert!(sets[2]["create"].is_object());
}

/// The replacement is only refused for a rival this read can see: the
/// cancel's error record carries the committed cancel and an unapplied
/// replacement, and nothing is submitted over the rival.
fn assert_rival_refusal(error: &AccountError) {
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Request(
            bifrost_types::RequestErrorKind::PreconditionFailed
        )
    );
    assert!(error.recovery().is_terminal());
    let record = error.partial_commit().expect("the cancel committed");
    assert_eq!(record.primary().effect, Some(StepEffect::Submitted));
    assert_eq!(record.primary().application, Application::NotApplied);
    assert_eq!(record.steps()[0].effect(), Some(StepEffect::Cancelled));
}

/// A send of the same Email that lands once the old submission is canceled
/// (a `draft_send` whose `$draft` survived) holds the message: the
/// replacement would send it a second time, so it is not created.
#[tokio::test]
async fn a_reschedule_does_not_replace_over_a_send_that_landed_after_its_cancel() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_query_ids = vec!["rival-submission"];
    let error = reschedule_against(&transport)
        .await
        .expect_err("the Email is already submitted");
    assert_rival_refusal(&error);
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 1, "the cancel only");
    assert!(sets[0]["update"].is_object());
}

/// A rival landing between the replacement's query and its create moves the
/// state; the mismatch re-runs the query, which finds it.
#[tokio::test]
async fn a_rival_send_racing_the_replacement_create_is_found_on_the_retry() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.create_mismatches = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    transport.mismatch_is_rival_send = true;
    let error = reschedule_against(&transport)
        .await
        .expect_err("the rival holds the Email");
    assert_rival_refusal(&error);
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 2, "cancel, mismatched create");
    assert_eq!(transport.calls("EmailSubmission/query").len(), 2);
}

/// A guarded create answered `stateMismatch` while `createdIds` lists the
/// submission may have queued it, so neither door retries into a second
/// submission: the result is uncertain. A reschedule replacement answered
/// with no id takes its handle from the map.
#[tokio::test]
async fn a_mismatch_beside_a_listed_submission_is_not_retried() {
    let transport = SendTransport::new(false, false, false, false);
    transport
        .create_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    let mut transport = transport;
    transport.created_ids_reply = Some(r#"{"submit0":"new-submission"}"#);
    let error = draft_send_against(&transport)
        .await
        .expect_err("a possibly queued send is not a success");
    assert_eq!(transport.calls("EmailSubmission/set").len(), 1);
    assert_eq!(
        error
            .partial_commit()
            .expect("an uncertain submission")
            .primary()
            .application,
        Application::Uncertain
    );

    let mut transport = SendTransport::new(false, false, false, false);
    transport
        .create_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    transport.created_ids_reply = Some(r#"{"submit0":"new-submission"}"#);
    let error = reschedule_against(&transport)
        .await
        .expect_err("a possibly queued replacement is not a success");
    assert_eq!(
        transport.calls("EmailSubmission/set").len(),
        2,
        "cancel and one create"
    );
    assert_eq!(
        error
            .partial_commit()
            .expect("the cancel is recorded")
            .primary()
            .application,
        Application::Uncertain
    );

    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("missing_submission_id");
    transport.created_ids_reply = Some(r#"{"submit0":"listed-submission"}"#);
    assert_eq!(
        reschedule_against(&transport)
            .await
            .expect("the schedule moves"),
        bifrost_types::ScheduledSendHandle(pq("listed-submission"))
    );
}

/// Unrelated submission traffic after the cancel moves the state too: the
/// fresh read and query find no rival, and the replacement goes through
/// under the fresh state.
#[tokio::test]
async fn a_reschedule_replacement_retries_after_unrelated_churn() {
    let transport = SendTransport::new(false, false, false, false);
    transport
        .create_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        reschedule_against(&transport)
            .await
            .expect("the schedule moves"),
        bifrost_types::ScheduledSendHandle(pq("new-submission"))
    );
    let sets = transport.calls("EmailSubmission/set");
    assert_eq!(sets.len(), 3, "cancel, mismatched create, create");
    assert_eq!(sets[1]["ifInState"], "submission-state-after");
    assert_eq!(sets[2]["ifInState"], "submission-state");
    assert!(sets[2]["create"].is_object());
}

#[derive(Clone)]
struct DeleteThreadTransport {
    calls: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    fail_set_number: Option<usize>,
    omit_new_state: bool,
    partial_set: bool,
    refuse_set_number: Option<usize>,
    held: Option<(&'static str, usize)>,
}

impl DeleteThreadTransport {
    fn new() -> Self {
        Self {
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            fail_set_number: None,
            omit_new_state: false,
            partial_set: false,
            refuse_set_number: None,
            held: None,
        }
    }

    fn failing_on_set(number: usize) -> Self {
        Self {
            fail_set_number: Some(number),
            ..Self::new()
        }
    }

    fn calls(&self) -> Vec<serde_json::Value> {
        self.calls.lock().expect("calls").clone()
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for DeleteThreadTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        self.calls.lock().expect("calls").push(call.clone());
        let method = call[0].as_str().expect("method name").to_string();
        if method == "Email/set"
            && self.fail_set_number
                == Some(
                    self.calls
                        .lock()
                        .expect("calls")
                        .iter()
                        .filter(|call| call[0] == "Email/set")
                        .count(),
                )
        {
            return Err(crate::test_wire::Refused::new(
                "second Email/set batch failed",
            ));
        }
        if method == "Email/set"
            && self.refuse_set_number
                == Some(
                    self.calls
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|c| c[0] == "Email/set")
                        .count(),
                )
        {
            return Ok(Bytes::from(serde_json::json!({"sessionState":"session-1","methodResponses":[["error",{"type":"serverUnavailable"},call[2]]]}).to_string()));
        }
        let call_id = call[2].clone();
        let account_id = call[1]["accountId"].clone();
        let arguments = match method.as_str() {
            "Mailbox/get" => serde_json::json!({
                "accountId": account_id,
                "state": "mailbox-state",
                "list": [{ "id": "trash-id", "name": "Trash", "role": "trash" }],
                "notFound": []
            }),
            "Thread/get" => serde_json::json!({
                "accountId": account_id,
                "state": "thread-state",
                "list": [{
                    "id": "thread-1",
                    "emailIds": ["trash-copy-1", "sent-copy", "trash-copy-2", "inbox-copy", "trash-copy-3"]
                }],
                "notFound": []
            }),
            "Email/get" => {
                let sets = self
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|c| c[0] == "Email/set")
                    .count();
                let list: Vec<_> = call[1]["ids"].as_array().unwrap().iter().map(|id| {
                    let native = id.as_str().unwrap();
                    let mailbox = match native {
                        "sent-copy" => "sent-id",
                        "inbox-copy" => "inbox-id",
                        _ => "trash-id",
                    };
                    let keywords = if self.held.is_some_and(|(held, after)| native == held && sets >= after) {
                        serde_json::json!({"$bifrost-held": true, "$draft": true})
                    } else {
                        serde_json::json!({})
                    };
                    serde_json::json!({"id": id, "keywords": keywords, "mailboxIds": {mailbox: true}})
                }).collect();
                serde_json::json!({
                    "accountId": account_id,
                    "state": match sets { 0 => "email-state", 1 => "email-next", _ => "email-final" },
                    "list": list,
                    "notFound": []
                })
            }
            "Email/set" => {
                let set_number = self
                    .calls
                    .lock()
                    .expect("calls")
                    .iter()
                    .filter(|call| call[0] == "Email/set")
                    .count();
                let prior = call[1]["ifInState"]
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| match set_number {
                        1 => "email-state".to_string(),
                        2 => "email-next".to_string(),
                        _ => "email-final".to_string(),
                    });
                let next = match set_number {
                    1 => "email-next".to_string(),
                    2 => "email-final".to_string(),
                    _ => format!("email-final-{set_number}"),
                };
                let mut result = serde_json::json!({
                    "accountId": account_id,
                    "oldState": prior,
                    "newState": next,
                });
                if self.omit_new_state {
                    result.as_object_mut().unwrap().remove("newState");
                }
                if let Some(destroyed) = call[1].get("destroy") {
                    result["destroyed"] = destroyed.clone();
                    result["notDestroyed"] = serde_json::json!({});
                } else {
                    let updates = call[1]["update"]
                        .as_object()
                        .expect("Email/set update object");
                    result["updated"] = serde_json::Value::Object(
                        updates
                            .keys()
                            .map(|id| (id.clone(), serde_json::json!({})))
                            .collect(),
                    );
                    result["notUpdated"] = serde_json::json!({});
                    if self.partial_set {
                        let first = call[1]["update"]
                            .as_object()
                            .unwrap()
                            .keys()
                            .next()
                            .unwrap();
                        result["updated"].as_object_mut().unwrap().remove(first);
                        result["notUpdated"] = serde_json::json!({first:{"type":"forbidden"}});
                    }
                }
                result
            }
            other => panic!("unexpected method {other}"),
        };
        let response = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[method, arguments, call_id]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

async fn check_held_thread_door(door: &str) {
    let transport = DeleteThreadTransport {
        held: Some(("trash-copy-1", 0)),
        ..DeleteThreadTransport::new()
    };
    let mail = partial_chunk_account(transport.clone(), 50);
    let thread = ThreadId(pq("thread-1"));
    let container = ContainerId(pq("archive"));
    let result = match door {
        "add" => add_to_container(mail, MutationTarget::Thread(thread), container).await,
        "remove" => remove_from_container(mail, MutationTarget::Thread(thread), container).await,
        "move" => move_thread(mail, thread, container, Some(ContainerId(pq("inbox-id")))).await,
        "trash" => delete_thread(mail, thread, Some(ContainerId(pq("inbox-id")))).await,
        "expunge" => delete_thread(mail, thread, Some(ContainerId(pq("trash-id")))).await,
        "draft-keyword" => {
            set_keyword(mail, MutationTarget::Thread(thread), "$DRAFT".into(), true).await
        }
        _ => unreachable!(),
    };
    let error = result.expect_err(door);
    assert!(
        matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(_)
        ),
        "{door}: {error:?}"
    );
    assert_eq!(
        error.scope(),
        Some(&ErrorScope::Message {
            id: ObjectId(pq("trash-copy-1"))
        })
    );
    assert!(error.partial_commit().is_some(), "{door}");
    let sets: Vec<_> = transport
        .calls()
        .into_iter()
        .filter(|call| call[0] == "Email/set")
        .collect();
    assert_eq!(
        sets.len(),
        if matches!(door, "move" | "trash") {
            2
        } else {
            1
        },
        "{door}"
    );
    for set in sets {
        assert!(set[1]["ifInState"].is_string(), "{door}");
        if door == "expunge" {
            assert_eq!(
                set[1]["destroy"],
                serde_json::json!(["trash-copy-2", "trash-copy-3"])
            );
        } else {
            assert!(set[1]["update"].get("trash-copy-1").is_none(), "{door}");
            assert!(set[1]["update"].get("trash-copy-2").is_some(), "{door}");
        }
    }
}

macro_rules! held_thread_cases {
    ($($test:ident => $door:literal),+ $(,)?) => {
        $(
            #[tokio::test]
            async fn $test() {
                check_held_thread_door($door).await;
            }
        )+
    };
}

held_thread_cases! {
    held_generic_add_to_container => "add",
    held_generic_remove_from_container => "remove",
    held_generic_move_thread => "move",
    held_generic_trash_thread => "trash",
    held_generic_expunge_thread => "expunge",
    held_generic_add_draft_keyword => "draft-keyword",
}

#[tokio::test]
async fn held_thread_member_between_legs_retains_destination_progress() {
    let transport = DeleteThreadTransport {
        held: Some(("trash-copy-1", 1)),
        ..DeleteThreadTransport::new()
    };
    let mail = partial_chunk_account(transport.clone(), 50);
    let error = move_thread(
        mail,
        ThreadId(pq("thread-1")),
        ContainerId(pq("archive")),
        Some(ContainerId(pq("inbox-id"))),
    )
    .await
    .expect_err("the source removal cannot act on the newly held member");
    assert!(error.partial_commit().is_some());
    let sets: Vec<_> = transport
        .calls()
        .into_iter()
        .filter(|call| call[0] == "Email/set")
        .collect();
    assert_eq!(sets.len(), 2);
    assert!(sets[0][1]["update"]["trash-copy-1"].is_object());
    assert!(sets[1][1]["update"].get("trash-copy-1").is_none());
    assert!(sets[1][1]["update"]["trash-copy-2"].is_object());
}

#[tokio::test]
async fn deleting_a_thread_from_a_case_distinct_folder_moves_instead_of_destroying() {
    let transport = DeleteThreadTransport::new();
    let client = crate::client::Client::with_transport(
        transport.clone(),
        search_session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());
    delete_thread(
        crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        ThreadId(pq("thread-1")),
        Some(ContainerId(pq("TRASH-ID"))),
    )
    .await
    .expect("case-distinct folder moves to Trash");
    let calls = transport.calls();
    let sets = calls
        .iter()
        .filter(|call| call[0] == "Email/set")
        .collect::<Vec<_>>();
    assert!(!sets.is_empty());
    for set in sets {
        assert!(set[1].get("destroy").is_none());
        assert!(set[1]["update"].is_object());
    }
}

#[tokio::test]
async fn deleting_a_thread_from_trash_destroys_only_members_in_trash() {
    let transport = DeleteThreadTransport::new();
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInGet"] = serde_json::json!(2);
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInSet"] = serde_json::json!(2);
    let client = crate::client::Client::with_transport(
        transport.clone(),
        serde_json::from_value(session).expect("session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());

    delete_thread(
        crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        ThreadId(pq("thread-1")),
        Some(ContainerId(pq("trash-id"))),
    )
    .await
    .expect("only the Trash copy is destroyed");

    let calls = transport.calls();
    let gets: Vec<_> = calls.iter().filter(|call| call[0] == "Email/get").collect();
    assert_eq!(
        gets.iter()
            .map(|get| get[1]["ids"].as_array().unwrap().len())
            .collect::<Vec<_>>(),
        [2, 2, 1]
    );
    for get in gets {
        assert_eq!(
            get[1]["properties"],
            serde_json::json!(["id", "keywords", "mailboxIds"])
        );
    }
    let sets: Vec<_> = calls.iter().filter(|call| call[0] == "Email/set").collect();
    assert_eq!(sets.len(), 3);
    for (set, (id, state)) in sets.into_iter().zip([
        ("trash-copy-1", "email-state"),
        ("trash-copy-2", "email-next"),
        ("trash-copy-3", "email-final"),
    ]) {
        assert_eq!(set[1]["destroy"], serde_json::json!([id]));
        assert_eq!(set[1]["ifInState"], state);
        assert!(set[1].get("update").is_none());
    }
}

#[tokio::test]
async fn thread_membership_patch_batches_at_the_advertised_set_limit() {
    let transport = DeleteThreadTransport::new();
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInSet"] = serde_json::json!(2);
    let client = crate::client::Client::with_transport(
        transport.clone(),
        serde_json::from_value(session).expect("session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());
    let ids = ["M1", "M2", "M3", "M4", "M5"]
        .into_iter()
        .map(crate::email::EmailId::new)
        .collect::<Vec<_>>();

    let progress = patch_mailbox_membership_of(
        &crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        &ids,
        ContainerId(pq("target-mailbox")),
        true,
        AccountOperation::AddToContainer,
    )
    .await;
    assert!(!progress.is_failed());

    let calls: Vec<_> = transport
        .calls()
        .into_iter()
        .filter(|call| call[0] == "Email/set")
        .collect();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0][1]["update"].as_object().unwrap().len(), 2);
    assert_eq!(calls[1][1]["update"].as_object().unwrap().len(), 2);
    assert_eq!(calls[2][1]["update"].as_object().unwrap().len(), 1);
    assert_eq!(
        calls[0][1]["update"]["M1"]["mailboxIds/target-mailbox"],
        true
    );
}

#[tokio::test]
async fn a_later_thread_destroy_batch_failure_reports_partial_completion() {
    let transport = DeleteThreadTransport::failing_on_set(2);
    let mut session = serde_json::to_value(search_session()).expect("session serializes");
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInGet"] = serde_json::json!(2);
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInSet"] = serde_json::json!(2);
    let client = crate::client::Client::with_transport(
        transport.clone(),
        serde_json::from_value(session).expect("session parses"),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    let mail = crate::sync::registry::Slot::new(client, "primary");
    let states: StateMap = crate::sync::state_cache::seeded(std::collections::HashMap::new());

    let error = delete_thread(
        crate::sync::registry::Slot::from_test(mail.clone(), Arc::clone(&states)),
        ThreadId(pq("thread-1")),
        Some(ContainerId(pq("trash-id"))),
    )
    .await
    .expect_err("a failed later batch follows an acknowledged destroy");

    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Transport(_)
    ));
    assert!(error.recovery().is_retryable());
    assert!(!error.partial_commit().unwrap().steps().is_empty());
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|call| call[0] == "Email/set")
            .count(),
        2
    );
}
async fn partial_send(
    reply: &'static str,
    cleanup: Option<&'static str>,
) -> (AccountError, SendTransport) {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some(reply);
    transport.cleanup_reply = cleanup;
    let error = send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .unwrap_err();
    (error, transport)
}
#[tokio::test]
async fn partial_commit_server_partial_fail_submission_retains_the_email() {
    let (error, transport) = partial_send("partial", None).await;
    let record = error.partial_commit().unwrap();
    assert_eq!(record.primary().application, Application::Uncertain);
    assert_eq!(record.steps()[0].effect(), Some(StepEffect::Created));
    assert!(record.compensations().is_empty());
    assert_eq!(transport.calls("Email/set").len(), 1);
}
#[tokio::test]
async fn partial_commit_unreadable_send_envelope_requires_a_check() {
    let (error, _) = partial_send("envelope", None).await;
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::ParseFailed)
    ));
    assert!(
        matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget,bifrost_types::ReconcileAction::ObserveOnly])
    );
}
#[tokio::test]
async fn partial_commit_dropped_send_is_in_flight() {
    let (error, _) = partial_send("transport", None).await;
    assert!(error.partial_commit().is_none());
    assert_eq!(Application::from_leaf(&error), Application::Uncertain);
    assert!(error.recovery().requires_reconciliation());
}
#[tokio::test]
async fn partial_commit_missing_submission_result_records_the_created_email() {
    let (error, _) = partial_send("missing", None).await;
    assert_eq!(
        error.partial_commit().unwrap().steps()[0].targets(),
        &email_targets(Some(&EmailId::new(pq("email-created"))))
    );
}
#[tokio::test]
async fn partial_commit_refused_submission_cleanup_failure_is_surfaced() {
    let (error, _) = partial_send("method", Some("refused")).await;
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::NoPermission { .. }
    ));
    assert!(matches!(
        error.partial_commit().unwrap().compensations()[0].outcome(),
        CompensationOutcome::Failed(_)
    ));
}
#[tokio::test]
async fn partial_commit_refused_submission_cleanup_unconfirmed_keeps_refusal() {
    let (error, _) = partial_send("method", Some("missing")).await;
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::NoPermission { .. }
    ));
    assert!(matches!(
        error.partial_commit().unwrap().compensations()[0].outcome(),
        CompensationOutcome::Unconfirmed(_)
    ));
}
/// A send whose submission is refused (`notCreated`) after its Email was
/// created with an id, the one case the cleanup runs.
async fn refused_send(transport: &SendTransport) -> AccountError {
    send_message(
        (crate::sync::registry::Slot::from_test(send_account(transport.clone()), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        0,
        None,
        basic_send_request(),
    )
    .await
    .unwrap_err()
}
fn cleanup_destroys(transport: &SendTransport) -> Vec<serde_json::Value> {
    transport
        .calls("Email/set")
        .into_iter()
        .filter(|call| call.get("destroy").is_some())
        .collect()
}
#[tokio::test]
async fn a_refused_sends_cleanup_is_guarded_by_its_own_create_state() {
    let transport = SendTransport::new(true, false, false, false);
    let error = refused_send(&transport).await;
    let destroys = cleanup_destroys(&transport);
    assert_eq!(destroys.len(), 1);
    assert_eq!(destroys[0]["ifInState"], "email-created-state");
    assert!(matches!(
        error.partial_commit().unwrap().compensations()[0].outcome(),
        CompensationOutcome::Succeeded
    ));
    // The submission check ran before the destroy.
    let sequence = transport.method_sequence();
    let query = sequence
        .iter()
        .position(|method| method == "EmailSubmission/query")
        .expect("submission check");
    assert!(query < sequence.len() - 1);
}
#[tokio::test]
async fn a_refused_sends_cleanup_keeps_an_email_another_client_changed() {
    // Paged: the target is named only on the walk's second page.
    for (touched, paged) in [("updated", false), ("destroyed", false), ("updated", true)] {
        let mut transport = SendTransport::new(true, false, false, false);
        transport
            .cleanup_mismatches
            .store(1, std::sync::atomic::Ordering::Relaxed);
        transport.cleanup_touched = Some(touched);
        transport.cleanup_paged = paged;
        let error = refused_send(&transport).await;
        assert_eq!(cleanup_destroys(&transport).len(), 1, "{touched} {paged}");
        let record = error.partial_commit().unwrap();
        assert!(record.compensations().is_empty(), "{touched}");
        assert_eq!(record.steps()[0].effect(), Some(StepEffect::Created));
        assert_eq!(record.steps()[0].replay(), StepReplay::Repeatable);
    }
}
#[tokio::test]
async fn a_rival_send_after_the_first_check_still_blocks_replay() {
    // The rival lands between the first submission check and the guarded
    // destroy, either filing the Email (a change the walk names) or
    // without moving Email state the walk can attribute to it.
    for touched in [Some("updated"), None] {
        let mut transport = SendTransport::new(true, false, false, false);
        transport
            .cleanup_mismatches
            .store(1, std::sync::atomic::Ordering::Relaxed);
        transport.cleanup_touched = touched;
        transport.cleanup_rival = true;
        let error = refused_send(&transport).await;
        assert_eq!(cleanup_destroys(&transport).len(), 1, "{touched:?}");
        let record = error.partial_commit().unwrap();
        assert!(record.compensations().is_empty(), "{touched:?}");
        assert_eq!(
            record.steps()[0].replay(),
            StepReplay::Blocking,
            "{touched:?}"
        );
    }
}
#[tokio::test]
async fn a_refused_sends_cleanup_retries_past_unrelated_changes() {
    let transport = SendTransport::new(true, false, false, false);
    transport
        .cleanup_mismatches
        .store(1, std::sync::atomic::Ordering::Relaxed);
    let error = refused_send(&transport).await;
    let destroys = cleanup_destroys(&transport);
    assert_eq!(destroys.len(), 2);
    assert_eq!(destroys[1]["ifInState"], "email-changed-state");
    assert_eq!(
        transport.calls("Email/changes")[0]["sinceState"],
        "email-created-state"
    );
    assert!(matches!(
        error.partial_commit().unwrap().compensations()[0].outcome(),
        CompensationOutcome::Succeeded
    ));
}
#[tokio::test]
async fn a_refused_sends_cleanup_keeps_an_email_another_submission_names() {
    let mut transport = SendTransport::new(true, false, false, false);
    transport.submission_query_ids = vec!["rival-submission"];
    let error = refused_send(&transport).await;
    assert!(cleanup_destroys(&transport).is_empty());
    let record = error.partial_commit().unwrap();
    assert!(record.compensations().is_empty());
    // That submission may be sending this message: no automatic replay.
    assert_eq!(record.steps()[0].replay(), StepReplay::Blocking);
}
#[tokio::test]
async fn a_refused_sends_cleanup_keeps_the_email_when_the_check_proves_nothing() {
    // A zero-row page cannot show that no submission names the Email.
    let mut transport = SendTransport::new(true, false, false, false);
    transport.submission_query_limit = Some(0);
    let error = refused_send(&transport).await;
    assert!(cleanup_destroys(&transport).is_empty());
    assert!(error.partial_commit().unwrap().compensations().is_empty());
}
#[tokio::test]
async fn a_refused_sends_cleanup_records_nothing_for_an_email_already_gone() {
    let mut transport = SendTransport::new(true, false, false, false);
    transport.cleanup_reply = Some("notfound");
    let error = refused_send(&transport).await;
    assert_eq!(cleanup_destroys(&transport).len(), 1);
    assert!(error.partial_commit().unwrap().compensations().is_empty());
}
#[tokio::test]
async fn partial_commit_draft_send_missing_submission_result_requires_a_check() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.submission_reply = Some("missing");
    let error = draft_send(
        (crate::sync::registry::Slot::from_test(send_account(transport), send_state_map()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        bifrost_types::DraftHandle(pq("draft")),
        None,
        None,
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.partial_commit().unwrap().primary().application,
        Application::Uncertain
    );
    assert!(error.recovery().requires_reconciliation());
    assert_eq!(error.operation(), Some(AccountOperation::DraftSend));
    assert_eq!(
        error.partial_commit().unwrap().primary().targets.refs[0].scope,
        ErrorScope::Message {
            id: ObjectId(pq("draft"))
        }
    );
}
#[tokio::test]
async fn partial_commit_reschedule_refused_replacement_reports_cancellation() {
    let transport = SendTransport::new(true, false, false, false);
    let error = reschedule_send(
        (send_account(transport))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        SystemTime::now() + std::time::Duration::from_secs(60),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.partial_commit().unwrap().steps()[0].effect(),
        Some(StepEffect::Cancelled)
    );
    assert!(error.recovery().is_terminal());
}
/// A replacement create answered by a proven HTTP refusal (501) did not
/// land, and a gateway 502 may have: one leg classifier decides, with no
/// second status rule re-raising the refusal. The confirmed cancel is
/// committed either way.
#[tokio::test]
async fn partial_commit_reschedule_http_answer_to_the_replacement() {
    for (code, expected) in [
        (501, Application::NotApplied),
        (502, Application::Uncertain),
    ] {
        let mut transport = SendTransport::new(false, false, false, false);
        transport.create_http_status = Some(code);
        let error = reschedule_send(
            (send_account(transport))
                .view::<crate::core::capability::Submission>()
                .unwrap(),
            3600,
            bifrost_types::ScheduledSendHandle(pq("old-submission")),
            SystemTime::now() + std::time::Duration::from_secs(60),
        )
        .await
        .unwrap_err();
        let record = error.partial_commit().expect("the cancel committed");
        assert_eq!(record.primary().effect, Some(StepEffect::Submitted));
        assert_eq!(record.primary().application, expected, "{code}");
        assert_eq!(record.steps()[0].effect(), Some(StepEffect::Cancelled));
    }
}
/// An unanswered reschedule cancel may have landed, and no replacement was
/// attempted. It carries its own record - a lone uncertain `Cancelled`
/// primary on the original submission - which reconciles by checking the
/// submission, never with the operation's dedupe-by-client-id advice.
#[tokio::test]
async fn partial_commit_reschedule_unanswered_cancel_checks_the_submission() {
    let mut transport = SendTransport::new(false, false, false, false);
    transport.omit_cancel = true;
    let error = reschedule_send(
        (send_account(transport.clone()))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        SystemTime::now() + std::time::Duration::from_secs(60),
    )
    .await
    .unwrap_err();
    assert_eq!(
        transport.calls("EmailSubmission/set").len(),
        1,
        "no replacement after an unanswered cancel"
    );
    let record = error.partial_commit().expect("cancel leg record");
    assert_eq!(record.primary().effect, Some(StepEffect::Cancelled));
    assert_eq!(record.primary().application, Application::Uncertain);
    assert!(record.steps().is_empty());
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Reconcile(a)
            if a.reason == bifrost_types::ReconcileReason::PartialCompletionSignal
                && a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget]
    ));
}
/// A replacement create whose connection was refused carries explicit
/// `Unsent` evidence. It must build (never panic) and must not be raised
/// to an uncertain submission: no dedupe, but the committed cancellation
/// still protects the operation.
#[tokio::test]
async fn partial_commit_reschedule_unsent_replacement_is_not_uncertain() {
    let mut transport = SendTransport::new(true, false, false, false);
    transport.submission_reply = Some("refused-connection");
    let error = reschedule_send(
        (send_account(transport))
            .view::<crate::core::capability::Submission>()
            .unwrap(),
        3600,
        bifrost_types::ScheduledSendHandle(pq("old-submission")),
        SystemTime::now() + std::time::Duration::from_secs(60),
    )
    .await
    .unwrap_err();
    let record = error.partial_commit().unwrap();
    assert_eq!(record.primary().application, Application::NotApplied);
    assert_eq!(record.steps()[0].effect(), Some(StepEffect::Cancelled));
    assert!(
        matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.reason == bifrost_types::ReconcileReason::PartialCommit && a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget, bifrost_types::ReconcileAction::ObserveOnly])
    );
}
#[test]
fn shared_set_progress_qualifies_primary_committed_and_failed_targets() {
    let mut progress = SetProgress::default().with_owner("shared");
    progress.item(
        &EmailId::new("applied"),
        Ok(()),
        AccountOperation::SetKeyword,
    );
    for id in ["missing-one", "missing-two"] {
        progress.item(
            &EmailId::new(id),
            Err::<(), _>(crate::Error::IdUnanswered {
                id: id.to_owned(),
                context: crate::core::answer::AnswerContext {
                    method: "Email/set",
                    guarded: false,
                    write: true,
                },
            }),
            AccountOperation::SetKeyword,
        );
    }
    let error = progress.finish(StepEffect::Updated).unwrap_err();
    let record = error.partial_commit().unwrap();
    let target = |id| ErrorScope::Message {
        id: ObjectId(super::super::foreign::encode_object("shared", id)),
    };
    assert_eq!(
        record.primary().targets.refs[0].scope,
        target("missing-one")
    );
    assert_eq!(record.steps().len(), 2);
    assert_eq!(record.steps()[0].targets().refs[0].scope, target("applied"));
    assert_eq!(
        record.steps()[1].targets().refs[0].scope,
        target("missing-two")
    );
}

#[test]
fn absent_keyword_target_is_skipped_without_committed_write_evidence() {
    let mut progress = SetProgress::default();
    progress.item(
        &EmailId::new("gone"),
        Err::<(), _>(crate::Error::Set(
            serde_json::from_str(r#"{"type":"notFound"}"#).unwrap(),
        )),
        AccountOperation::SetKeyword,
    );
    assert!(!progress.is_failed());
    assert!(progress.committed.is_empty());
    assert!(progress.finish(StepEffect::Updated).is_ok());
}

#[tokio::test]
async fn a_fresh_read_guards_the_next_destroy_when_new_state_is_omitted() {
    let mut transport = DeleteThreadTransport::new();
    transport.omit_new_state = true;
    let mail = partial_chunk_account(transport.clone(), 2);
    let ids = ["one", "two", "three"].map(EmailId::new);
    expunge_test_targets(&mail, &ids)
        .await
        .finish(StepEffect::Deleted)
        .unwrap();
    let calls = transport.calls();
    assert_eq!(calls[2][0], "Email/get");
    assert_eq!(calls[3][1]["ifInState"], "email-next");
}
async fn expunge_test_targets(mail: &MailAccount, ids: &[EmailId]) -> SetProgress {
    apply_eligible(
        mail,
        ids,
        AccountOperation::BulkDestroy,
        Some(&crate::mailbox::MailboxId::new("trash-id")),
        |targets| crate::email::EmailSet::new().destroy(targets.iter().map(|(id, _)| id.clone())),
    )
    .await
}
fn partial_chunk_account(transport: DeleteThreadTransport, batch_size: usize) -> MailAccount {
    let mut session = serde_json::to_value(search_session()).unwrap();
    session["capabilities"]["urn:ietf:params:jmap:core"]["maxObjectsInSet"] =
        serde_json::json!(batch_size);
    let client = crate::client::Client::with_transport(
        transport,
        serde_json::from_value(session).unwrap(),
        "https://example.test/.well-known/jmap",
    )
    .unwrap();
    crate::sync::registry::Slot::new(client, "primary")
}
#[tokio::test]
async fn partial_commit_chunk_drains_successes_after_the_first_failure() {
    let mut transport = DeleteThreadTransport::new();
    transport.partial_set = true;
    let mail = partial_chunk_account(transport, 50);
    let ids: Vec<_> = ["a", "b", "c"].into_iter().map(EmailId::new).collect();
    let progress = patch_mailbox_membership_of(
        &crate::sync::registry::Slot::from_test(mail.clone(), send_state_map()),
        &ids,
        ContainerId(pq("dest")),
        true,
        AccountOperation::BulkMove,
    )
    .await;
    let error = progress.finish(StepEffect::Updated).unwrap_err();
    assert_eq!(error.partial_commit().unwrap().steps().len(), 2);
    assert_eq!(
        error.partial_commit().unwrap().steps()[1].targets(),
        &email_targets(Some(&EmailId::new(pq("c"))))
    );
}
#[tokio::test]
async fn partial_commit_first_chunk_call_failure_is_a_plain_leaf() {
    let mail = partial_chunk_account(DeleteThreadTransport::failing_on_set(1), 2);
    let progress = expunge_test_targets(&mail, &[EmailId::new("a")]).await;
    assert!(
        progress
            .finish(StepEffect::Deleted)
            .unwrap_err()
            .partial_commit()
            .is_none()
    );
}
#[tokio::test]
async fn partial_commit_guarded_thread_destroy_later_chunk_refusal_retries() {
    let mut transport = DeleteThreadTransport::new();
    transport.refuse_set_number = Some(2);
    let mail = partial_chunk_account(transport, 2);
    let progress = expunge_test_targets(&mail, &["a", "b", "c"].map(EmailId::new)).await;
    let error = progress.finish(StepEffect::Deleted).unwrap_err();
    assert!(error.recovery().is_retryable());
    assert_eq!(error.partial_commit().unwrap().steps().len(), 2);
    assert!(
        error
            .partial_commit()
            .unwrap()
            .steps()
            .iter()
            .all(|s| s.replay() == StepReplay::Repeatable)
    );
}
#[tokio::test]
async fn partial_commit_move_thread_remove_leg_failure_keeps_add_leg() {
    let mail = partial_chunk_account(DeleteThreadTransport::failing_on_set(2), 50);
    let error = move_thread(
        crate::sync::registry::Slot::from_test(mail.clone(), send_state_map()),
        ThreadId(pq("thread-1")),
        ContainerId(pq("dest")),
        Some(ContainerId(pq("source"))),
    )
    .await
    .unwrap_err();
    assert_eq!(error.partial_commit().unwrap().steps().len(), 5);
    assert!(
        error
            .partial_commit()
            .unwrap()
            .steps()
            .iter()
            .all(|s| s.effect() == Some(StepEffect::Updated))
    );
}

#[tokio::test]
async fn a_routed_write_preserves_partial_commit_identity() {
    for owner in ["primary"] {
        for membership in [false, true] {
            let id = crate::sync::foreign::encode_object(owner, "M1");
            let client = crate::client::Client::with_transport(
                OmittingSetTransport::default(),
                search_session(),
                "https://example.test/session",
            )
            .unwrap();
            let registry = crate::sync::registry::Registry::new(crate::sync::registry::Slot::new(
                client, "primary",
            ));
            let slot = registry.object(&id).cloned().expect("routed");
            let target = MutationTarget::Message(ObjectId(id.clone()));
            let result = if membership {
                add_to_container(
                    slot,
                    target,
                    ContainerId(crate::sync::foreign::encode_object(owner, "archive")),
                )
                .await
            } else {
                set_keyword(slot, target, "$seen".into(), true).await
            };
            let error = result.unwrap_err();
            let record = error
                .partial_commit()
                .expect("unanswered write retains its target");
            assert_eq!(
                record.primary().targets.refs[0].scope,
                ErrorScope::Message { id: ObjectId(id) }
            );
        }
    }
}

/// The account-level send-as route: a `JmapAccount` built the way the
/// factory builds one, over the send double, so the delegate inputs come
/// from the session (which Submission account is personal, the username)
/// rather than from a hand-built `ForeignSubmission`.
mod delegate_route {
    use super::{SendTransport, foreign_send_request};
    use crate::sync::capabilities::{self, PimSupport};
    use crate::sync::push::{PushRouting, ReconnectPolicy, WsState};
    use crate::sync::registry::{Registry, Slot};
    use bifrost_types::Account as _;
    use std::sync::Arc;

    /// `accounts` beside `primary` (personal, mail only unless listed) and
    /// `shared` (not personal, Submission): `(id, personal, submission)`.
    /// The `primary` entry may be overridden by listing it.
    fn session(
        username: &str,
        default_submission: &str,
        accounts: &[(&str, bool, bool)],
    ) -> crate::core::session::Session {
        let mut doc = serde_json::to_value(super::search_session()).expect("session serializes");
        doc["username"] = serde_json::json!(username);
        doc["capabilities"]["urn:ietf:params:jmap:submission"] = serde_json::json!({});
        doc["accounts"]["shared"]["accountCapabilities"]["urn:ietf:params:jmap:submission"] =
            serde_json::json!({"maxDelayedSend": 0});
        for (id, personal, submission) in accounts {
            let mut caps = serde_json::json!({"urn:ietf:params:jmap:mail": {}});
            if *submission {
                caps["urn:ietf:params:jmap:submission"] = serde_json::json!({"maxDelayedSend": 0});
            }
            doc["accounts"][*id] = serde_json::json!({
                "name": id, "isPersonal": personal, "isReadOnly": false,
                "accountCapabilities": caps
            });
        }
        doc["primaryAccounts"]["urn:ietf:params:jmap:submission"] =
            serde_json::json!(default_submission);
        serde_json::from_value(doc).expect("delegate session parses")
    }

    fn jmap_account(
        transport: &SendTransport,
        session: crate::core::session::Session,
        default_submission: &str,
        self_emails: Vec<String>,
    ) -> crate::sync::account::JmapAccount {
        let client = crate::client::Client::with_transport(
            transport.clone(),
            session.clone(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        let support = PimSupport {
            attachment_upload: true,
            submission: true,
            max_delayed_send: 0,
            foreign_submission: true,
            vacation: false,
            quota: false,
            sieve: false,
            contacts: false,
            calendar: false,
            shared_contacts: false,
            shared_calendar: false,
        };
        let (caps, limits) = capabilities::build(&session, support).expect("capabilities");
        let mut registry = Registry::new(Slot::from_mail(
            crate::account::Account::new(client.clone(), "primary"),
            limits,
        ));
        let mut shared = Slot::from_mail(
            crate::account::Account::new(client.clone(), "shared"),
            limits,
        );
        shared.submission = true;
        registry.insert_shared(shared);
        registry.install_submission(
            crate::account::Account::<crate::core::capability::Submission>::new(
                client.clone(),
                default_submission,
            ),
        );
        let registry = Arc::new(registry);
        let ws = WsState::new(
            false,
            ReconnectPolicy::default(),
            Arc::new(PushRouting::from_registry(Arc::clone(&registry))),
        );
        crate::sync::account::JmapAccount::new(
            client,
            registry,
            self_emails,
            caps,
            ws,
            tokio_util::sync::CancellationToken::new(),
            crate::sync::discover::LifecycleTopology {
                position: None,
                names: std::collections::HashMap::new(),
            },
        )
    }

    fn on_behalf_of_shared() -> bifrost_types::SendRequest {
        let mut request = foreign_send_request();
        request.send_as = Some(bifrost_types::SendAs::OnBehalfOf(
            bifrost_types::PrincipalId("shared".into()),
        ));
        request
    }

    fn sent_email(transport: &SendTransport) -> serde_json::Value {
        let create = &transport.calls("Email/set")[0]["create"];
        create.as_object().unwrap().values().next().unwrap().clone()
    }

    fn identity_reads(transport: &SendTransport) -> Vec<serde_json::Value> {
        transport
            .calls("Identity/get")
            .iter()
            .map(|call| call["accountId"].clone())
            .collect()
    }

    #[tokio::test]
    async fn a_shared_default_submission_account_defers_to_the_one_personal_one() {
        // The session's default Submission account is the shared mailbox; the
        // user's own is the one personal account advertising Submission, and
        // its single identity is the delegate. The opaque username names no
        // mailbox and goes nowhere near the wire.
        let mut transport = SendTransport::new(false, false, false, false);
        transport.identity_rows_for.insert(
            "me",
            serde_json::json!([{"id": "me-1", "name": "Me", "email": "Me@example.test"}]),
        );
        let account = jmap_account(
            &transport,
            session("opaque-login", "shared", &[("me", true, true)]),
            "shared",
            Vec::new(),
        );
        account
            .send_message(on_behalf_of_shared())
            .await
            .expect("on-behalf-of send succeeds");
        let email = sent_email(&transport);
        assert_eq!(email["from"][0]["email"], "identity@example.test");
        assert_eq!(email["sender"][0]["email"], "Me@example.test");
        assert_eq!(identity_reads(&transport), ["me", "shared"]);
    }

    #[tokio::test]
    async fn the_session_username_corroborates_the_personal_delegate() {
        // A personal default Submission account with two identities: only the
        // session username, which differs from every discovered address
        // (there are none), tells them apart. A lost hint refuses the send.
        let rows = serde_json::json!([
            {"id": "p-1", "name": "Dee", "email": "dee@example.test"},
            {"id": "p-2", "name": "Other", "email": "other@example.test"}
        ]);
        let mut transport = SendTransport::new(false, false, false, false);
        transport.identity_rows_for.insert("primary", rows.clone());
        let account = jmap_account(
            &transport,
            session("Dee@Example.test", "primary", &[("primary", true, true)]),
            "primary",
            Vec::new(),
        );
        account
            .send_message(on_behalf_of_shared())
            .await
            .expect("the username names one personal identity");
        let email = sent_email(&transport);
        // Spelled as the server lists it, never as the username is typed.
        assert_eq!(email["sender"][0]["email"], "dee@example.test");
        assert_eq!(identity_reads(&transport), ["primary", "shared"]);

        let mut transport = SendTransport::new(false, false, false, false);
        transport.identity_rows_for.insert("primary", rows);
        let account = jmap_account(
            &transport,
            session("opaque-login", "primary", &[("primary", true, true)]),
            "primary",
            Vec::new(),
        );
        let error = account
            .send_message(on_behalf_of_shared())
            .await
            .expect_err("two personal identities and no corroboration");
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::IdentitySelection)
        );
        assert!(transport.calls("Email/set").is_empty());
    }

    #[tokio::test]
    async fn two_personal_submission_accounts_prove_no_delegate() {
        let transport = SendTransport::new(false, false, false, false);
        let account = jmap_account(
            &transport,
            session(
                "user@example.test",
                "shared",
                &[("me", true, true), ("me-too", true, true)],
            ),
            "shared",
            Vec::new(),
        );
        let error = account
            .send_message(on_behalf_of_shared())
            .await
            .expect_err("neither personal account is provably the user's");
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::IdentitySelection)
        );
        // No personal account is read, and nothing is written.
        assert!(transport.method_sequence().is_empty());
    }

    #[tokio::test]
    async fn a_discovered_own_address_is_the_delegate_without_a_personal_read() {
        let transport = SendTransport::new(false, false, false, false);
        let account = jmap_account(
            &transport,
            session("opaque-login", "shared", &[("me", true, true)]),
            "shared",
            vec!["Found@example.test".to_string()],
        );
        account
            .send_message(on_behalf_of_shared())
            .await
            .expect("on-behalf-of send succeeds");
        assert_eq!(
            sent_email(&transport)["sender"][0]["email"],
            "Found@example.test"
        );
        assert_eq!(identity_reads(&transport), ["shared"]);
    }

    #[tokio::test]
    async fn send_as_one_shared_identity_replaces_an_uncovered_caller_from() {
        // As makes the mailbox the author: the caller's own From is not
        // covered by the mailbox's one identity, so that identity's address
        // is written as From and is the envelope sender.
        let mut transport = SendTransport::new(false, false, false, false);
        transport.identity_rows_for.insert(
            "shared",
            serde_json::json!([{"id": "team-1", "name": "Team", "email": "team@example.test"}]),
        );
        let account = jmap_account(
            &transport,
            session("user@example.test", "primary", &[("primary", true, true)]),
            "primary",
            vec!["user@example.test".to_string()],
        );
        let mut request = foreign_send_request();
        request.from = Some(bifrost_types::Address::bare("user@example.test"));
        request.send_as = Some(bifrost_types::SendAs::As(bifrost_types::PrincipalId(
            "shared".into(),
        )));
        account
            .send_message(request)
            .await
            .expect("send-as succeeds");
        let email = sent_email(&transport);
        assert_eq!(email["from"][0]["email"], "team@example.test");
        assert!(email.get("sender").is_none_or(serde_json::Value::is_null));
        let submit = &transport.calls("EmailSubmission/set")[0]["create"]["submit0"];
        assert_eq!(submit["identityId"], "team-1");
        assert_eq!(submit["envelope"]["mailFrom"]["email"], "team@example.test");
        assert_eq!(identity_reads(&transport), ["shared"]);
    }
}
