//! The mode-agnostic `push_subscribe` contract: which refusals are per scope
//! and which are per request, in both push modes.

use bifrost_types::{
    AccountErrorKind, AccountOperation, CursorScope, ErrorScope, FolderId, InternalErrorKind,
    ObjectType,
};

use crate::account::push::common::{PushEndpoint, new_handle_token};
use crate::account::push::dispatch::{push_item_ids, push_subscribe, subscribe_eligible};
use crate::account::{GraphAccount, PushMode};
use crate::client::{GraphClient, ScriptedRestResponse};

use super::fixtures::{email_scope, ledger};

/// A scope that cannot resolve to a Graph resource must never be
/// silently dropped from an otherwise-successful subscription: the
/// caller would believe it has push coverage it does not have. It lands
/// in the failed lane, correlated to the scope, and the handle covers
/// only what actually subscribed.
#[tokio::test]
async fn an_unresolvable_scope_is_reported_and_not_covered_by_the_handle() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::CREATED,
        serde_json::json!({"id":"first","expirationDateTime":"2099-01-01T00:00:00Z"}),
    )]);
    let mut account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
    account.push_config = crate::account::PushConfig::Webhook(PushEndpoint {
        webhook_url: "https://example.test/webhook".to_string(),
        client_state: "secret".to_string(),
    });
    let inbox = CursorScope::FolderType {
        folder: FolderId("inbox".to_string()),
        ty: ObjectType::Email,
    };
    // `CursorScope::Account` is not a `FolderType`, so it maps to no
    // Graph subscription resource.
    let result = push_subscribe(account, vec![CursorScope::Account, inbox.clone()])
        .await
        .expect("an unresolvable scope does not sink its resolvable sibling");

    assert!(result.handle().is_some(), "the inbox scope did subscribe");
    assert_eq!(
        result
            .outcomes()
            .succeeded()
            .iter()
            .map(|success| success.output.clone())
            .collect::<Vec<_>>(),
        vec![inbox]
    );
    let failed = result.outcomes().failed();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::CursorScope)
    );
    assert!(matches!(
        failed[0].error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::PushSubscribe)
    ));
    assert!(matches!(
        failed[0].error.scope(),
        Some(ErrorScope::Cursor(CursorScope::Account))
    ));
}

fn webhook_account(client: GraphClient) -> GraphAccount {
    let mut account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
    account.push_config = crate::account::PushConfig::Webhook(PushEndpoint {
        webhook_url: "https://example.test/webhook".to_string(),
        client_state: "secret".to_string(),
    });
    account
}

/// The handle-less answer: nothing subscribed, every scope on the failed lane.
fn assert_all_refused(result: &bifrost_types::PushSubscription, scopes: usize) {
    assert!(result.handle().is_none(), "nothing subscribed, no handle");
    assert!(result.outcomes().succeeded().is_empty());
    assert_eq!(result.outcomes().failed().len(), scopes);
}

/// Every scope in the request refused for its own standing reason is a
/// per-scope answer, not a fault: `Ok` with no handle, so the engine keeps
/// the request as push intent and a reopen carrying it does not abort.
#[tokio::test]
async fn an_all_poll_only_request_is_a_handle_less_answer() {
    let result = push_subscribe(
        webhook_account(GraphClient::new("token")),
        vec![CursorScope::Folder(
            crate::account::foreign::public_folder_id("public"),
        )],
    )
    .await
    .expect("a request of only poll-only scopes is refused per scope");
    assert_all_refused(&result, 1);
    assert!(matches!(
        result.outcomes().failed()[0].error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::PushSubscribe)
    ));
}

/// An account with no push configured says so for the whole request, before
/// any scope is judged: the answer must not depend on which shapes the
/// caller happened to ask for.
#[tokio::test]
async fn unconfigured_push_is_a_request_fault_whatever_the_scopes() {
    for scopes in [
        vec![CursorScope::Folder(
            crate::account::foreign::public_folder_id("public"),
        )],
        vec![email_scope("inbox")],
    ] {
        let account =
            GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::GraphSubscriptions);
        let error = push_subscribe(account, scopes)
            .await
            .expect_err("push is not configured on this account");
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::ConfigurationUnavailable)
        );
    }
}

/// The poll-only public-folder refusal is per scope, not per request.
/// One stale public folder in a mixed list used to disable push for
/// every valid sibling, which is precisely the symptom the per-scope
/// outcome contract exists to eliminate.
#[tokio::test]
async fn a_poll_only_public_folder_does_not_sink_its_valid_siblings() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::CREATED,
        serde_json::json!({"id":"first","expirationDateTime":"2099-01-01T00:00:00Z"}),
    )]);
    let mut account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
    account.push_config = crate::account::PushConfig::Webhook(PushEndpoint {
        webhook_url: "https://example.test/webhook".to_string(),
        client_state: "secret".to_string(),
    });
    let public = CursorScope::Folder(crate::account::foreign::public_folder_id("public"));
    let inbox = CursorScope::FolderType {
        folder: FolderId("inbox".to_string()),
        ty: ObjectType::Email,
    };
    let result = push_subscribe(account, vec![public.clone(), inbox.clone()])
        .await
        .expect("a poll-only scope is a per-scope refusal");

    assert!(result.handle().is_some());
    assert_eq!(result.outcomes().succeeded().len(), 1);
    assert_eq!(result.outcomes().succeeded()[0].output, inbox);
    assert_eq!(result.outcomes().failed().len(), 1);
    assert!(matches!(
        result.outcomes().failed()[0].error.scope(),
        Some(ErrorScope::Cursor(scope)) if *scope == public
    ));
}

#[tokio::test]
async fn a_public_folder_scope_is_rejected_in_both_push_modes() {
    // Refused before mode dispatch, so neither mode can start a worker
    // for a folder it can never observe. A request made only of such
    // scopes has no subscribable remainder: no handle, every lane failed.
    for account in [
        webhook_account(GraphClient::new("token")),
        GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming),
    ] {
        let result = push_subscribe(
            account.clone(),
            vec![CursorScope::Folder(
                crate::account::foreign::public_folder_id("AAMkPF="),
            )],
        )
        .await
        .expect("public-folder push is refused per scope");
        assert_all_refused(&result, 1);
        assert!(matches!(
            result.outcomes().failed()[0].error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::PushSubscribe)
        ));
        assert!(account.webhooks.store().rows_for_tests().is_empty());
        assert!(
            account
                .ews
                .registrations_for_tests()
                .read()
                .await
                .is_empty()
        );
    }
}

/// The EWS half of the per-scope contract. A foreign (shared-mailbox)
/// folder cannot be routed by this Subscribe, and used to refuse the
/// whole request; it must now fail alone while its primary-mailbox
/// sibling gets a live EWS subscription.
#[tokio::test]
async fn an_unsubscribable_ews_scope_does_not_sink_its_valid_siblings() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"value":[{"sourceId":"rest-inbox","targetId":"ews-inbox"}]}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let inbox = email_scope("rest-inbox");
    // `CursorScope::Account` contributes no folder id at all.
    let result = push_subscribe(account.clone(), vec![CursorScope::Account, inbox.clone()])
        .await
        .expect("an unsubscribable scope is a per-scope refusal");

    let handle = result
        .handle()
        .cloned()
        .expect("the primary folder did subscribe");
    assert_eq!(
        result.outcomes().succeeded().len(),
        1,
        "only the inbox scope is covered"
    );
    assert_eq!(result.outcomes().succeeded()[0].output, inbox);
    assert_eq!(result.outcomes().failed().len(), 1);
    assert!(matches!(
        result.outcomes().failed()[0].error.scope(),
        Some(ErrorScope::Cursor(CursorScope::Account))
    ));
    let registered = account.ews.registrations_for_tests().read().await;
    let state = registered.get(&handle).expect("the group is registered");
    assert_eq!(state.scopes.len(), 1);
    assert_eq!(state.scopes[0].ews_folder_id, "ews-inbox");
}

#[test]
fn subscription_handles_are_distinct_hex_tokens() {
    let first = new_handle_token().expect("rng");
    let second = new_handle_token().expect("rng");
    // 16 random bytes, lowercase hex: 32 digits, parseable as a u128.
    assert_eq!(first.len(), 32);
    assert!(u128::from_str_radix(&first, 16).is_ok(), "{first}");
    assert_ne!(first, second);
}

/// An empty scope list is not a subscription. Registering one minted a
/// handle over an empty group: teardown had no server id to walk, so the
/// group was never retired and kept the renewal lane believing it had a
/// registration. Both modes refuse it before any state is installed.
#[tokio::test]
async fn subscribing_to_no_scopes_is_rejected_in_both_modes() {
    for mode in [PushMode::GraphSubscriptions, PushMode::EwsStreaming] {
        let account = GraphAccount::new_for_tests(GraphClient::new("token"), mode);
        let error = push_subscribe(account.clone(), Vec::new())
            .await
            .expect_err("an empty scope list covers nothing");
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(account.webhooks.store().rows_for_tests().is_empty());
        assert!(
            account
                .ews
                .registrations_for_tests()
                .read()
                .await
                .is_empty()
        );
    }
}

/// Scopes that die INSIDE an arm for their own standing reasons answer the
/// same way as the pre-dispatch filter: no handle, each scope on its lane
/// with its own diagnosis, even though they arose at different stages.
#[tokio::test]
async fn a_webhook_request_whose_every_scope_is_refused_in_the_arm_is_a_handle_less_answer() {
    let client = GraphClient::new("token");
    // An empty script: a subscription create here would panic in the
    // dispatcher, which is the assertion that no resource was resolved.
    client.script_rest([]);
    let account = webhook_account(client);
    // Scope admission refuses the unsupported object type before dispatch.
    // The shared mail shape is admitted, then resource construction refuses
    // its unconfigured owner.
    let shapeless = CursorScope::FolderType {
        folder: FolderId("inbox".to_string()),
        ty: ObjectType::Mailbox,
    };
    let stale_foreign = CursorScope::FolderType {
        folder: crate::account::foreign::encode_foreign("other@contoso.com", "AAMk"),
        ty: ObjectType::Email,
    };
    let result = push_subscribe(
        account.clone(),
        vec![shapeless.clone(), stale_foreign.clone()],
    )
    .await
    .expect("every scope was refused for its own reason");
    assert_all_refused(&result, 2);
    let failed = result.outcomes().failed();
    let scope_of = |index: usize| {
        failed
            .iter()
            .find(|failure| failure.item == bifrost_types::SubmissionIndex(index))
            .and_then(|failure| failure.error.scope().cloned())
    };
    assert_eq!(scope_of(0), Some(ErrorScope::Cursor(shapeless)));
    assert_eq!(scope_of(1), Some(ErrorScope::Cursor(stale_foreign)));
    assert!(account.webhooks.store().rows_for_tests().is_empty());
}

/// A ledger the arm cannot close must fail the request BEFORE anything is
/// live. `finalize` used to run in the dispatcher after the arm had
/// registered its handle and started its worker, so the `Err` - which
/// carries no handle - left a registration the worker kept renewing (or
/// streaming) and that no caller could ever unsubscribe.
///
/// No real request can produce an unclosable ledger, so the test hands the
/// arm an `expected` list with one lane id it never files.
#[tokio::test]
async fn a_ledger_that_cannot_close_leaves_nothing_registered_in_either_mode() {
    // Webhook: the create has already happened when the ledger is closed,
    // so the failure path must roll it back instead of registering it.
    let client = GraphClient::new("token");
    client.script_rest([
        ScriptedRestResponse::json(
            reqwest::StatusCode::CREATED,
            serde_json::json!({"id":"first","expirationDateTime":"2099-01-01T00:00:00Z"}),
        ),
        ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
    ]);
    let mut account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
    account.push_config = crate::account::PushConfig::Webhook(PushEndpoint {
        webhook_url: "https://example.test/webhook".to_string(),
        client_state: "secret".to_string(),
    });
    let expected = push_item_ids(2);
    let error = subscribe_eligible(
        account.clone(),
        vec![(
            expected[0],
            email_scope("inbox"),
            crate::account::scope::GraphScope::parse(&email_scope("inbox")).expect("mail scope"),
        )],
        ledger(),
        &expected,
    )
    .await
    .expect_err("an unfiled lane id cannot close");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated)
    );
    assert!(
        account.webhooks.store().rows_for_tests().is_empty(),
        "no group may be registered behind an Err that carries no handle"
    );
    let requests = client.take_rest_requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.method.as_str())
            .collect::<Vec<_>>(),
        ["POST", "DELETE"],
        "the created subscription is rolled back on the server"
    );
    assert!(requests[1].url.ends_with("/subscriptions/first"));

    // EWS: nothing server-side exists before registration, so the failure
    // must simply never install the scopes, bump the topology, or spawn.
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"value":[{"sourceId":"rest-inbox","targetId":"ews-inbox"}]}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let error = subscribe_eligible(
        account.clone(),
        vec![(
            expected[0],
            email_scope("rest-inbox"),
            crate::account::scope::GraphScope::parse(&email_scope("rest-inbox"))
                .expect("mail scope"),
        )],
        ledger(),
        &expected,
    )
    .await
    .expect_err("an unfiled lane id cannot close");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Internal(InternalErrorKind::InvariantViolated)
    );
    assert!(
        account
            .ews
            .registrations_for_tests()
            .read()
            .await
            .is_empty()
    );
    assert_eq!(*account.ews.topology_for_tests().borrow(), 0);
}

/// The same rule on the EWS arm, where every scope is refused by
/// `translateExchangeIds` rather than by local resource construction.
#[tokio::test]
async fn an_ews_request_whose_every_translation_is_refused_is_a_handle_less_answer() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"value":[{
            "sourceId":"inbox",
            "errorDetails":{"code":"ErrorInvalidIdMalformed","message":"Id is malformed."}
        }]}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let result = push_subscribe(account.clone(), vec![email_scope("inbox")])
        .await
        .expect("a refused id is the folder's verdict, not a request fault");
    assert_all_refused(&result, 1);
    let error = &result.outcomes().failed()[0].error;
    assert!(matches!(
        error.kind(),
        AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    assert_eq!(
        error.scope(),
        Some(&ErrorScope::Cursor(email_scope("inbox")))
    );
    assert!(
        account
            .ews
            .registrations_for_tests()
            .read()
            .await
            .is_empty(),
        "no registration exists for a request that subscribed nothing"
    );
}

/// An OUTAGE that left nothing translated is not a refusal: the request is
/// the caller's `Err`, carrying the fault's own retryable classification, so
/// a reopen retries rather than committing with push silently gone. A
/// refused sibling does not turn it into a refusal, and does not get
/// promoted over it.
#[tokio::test]
async fn an_ews_request_whose_translation_post_fails_is_a_whole_request_error() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::INTERNAL_SERVER_ERROR,
        serde_json::json!({"error":{"code":"InternalServerError","message":"no"}}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let error = push_subscribe(
        account.clone(),
        vec![CursorScope::Account, email_scope("inbox")],
    )
    .await
    .expect_err("a failed translation POST subscribed nothing and refused nothing");
    assert!(
        error.recovery().is_retryable(),
        "the outage keeps its retry: {:?}",
        error.recovery()
    );
    assert_eq!(
        error.scope(),
        Some(&ErrorScope::Cursor(email_scope("inbox")))
    );
    assert!(
        account
            .ews
            .registrations_for_tests()
            .read()
            .await
            .is_empty(),
        "no registration survives a request that subscribed nothing"
    );
}

/// An operational fault fails the request even when a sibling translated:
/// returned as `Ok` it sat on the failed lane, where a reopen's recreate ask
/// (which reads only the handle) committed with push silently degraded.
#[tokio::test]
async fn an_ews_request_with_one_translation_and_one_operational_fault_is_an_error() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"value":[{"sourceId":"inbox","targetId":"ews-inbox"}]}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let error = push_subscribe(
        account.clone(),
        vec![email_scope("inbox"), email_scope("archive")],
    )
    .await
    .expect_err("an omitted answer is Graph's fault, not the folder's refusal");
    assert!(matches!(
        error.kind(),
        AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::ContractViolation)
    ));
    assert!(
        account
            .ews
            .registrations_for_tests()
            .read()
            .await
            .is_empty(),
        "the translated sibling is not registered under an Err"
    );
    assert_eq!(*account.ews.topology_for_tests().borrow(), 0);
}

/// The partial answer the rule above leaves in place: a standing refusal
/// beside a translation subscribes the translation.
#[tokio::test]
async fn an_ews_request_with_one_translation_and_one_refusal_subscribes_the_translation() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"value":[
            {"sourceId":"inbox","targetId":"ews-inbox"},
            {"sourceId":"archive","errorDetails":{"code":"ErrorInvalidIdMalformed","message":"no"}}
        ]}),
    )]);
    let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
    let result = push_subscribe(
        account.clone(),
        vec![email_scope("inbox"), email_scope("archive")],
    )
    .await
    .expect("a refusal fails only its own scope");
    assert!(result.handle().is_some());
    assert_eq!(result.outcomes().succeeded().len(), 1);
    assert_eq!(result.outcomes().failed().len(), 1);
    assert_eq!(account.ews.registrations_for_tests().read().await.len(), 1);
}

#[tokio::test]
async fn shared_non_mail_scopes_are_refused_before_either_push_transport() {
    for mode in [PushMode::GraphSubscriptions, PushMode::EwsStreaming] {
        for ty in [ObjectType::CalendarEvent, ObjectType::Contact] {
            let client = GraphClient::new("token");
            client.script_rest([]);
            let mut account = GraphAccount::new_for_tests_with_shared(
                client.clone(),
                mode,
                &["shared@example.com".to_string()],
            );
            if matches!(mode, PushMode::GraphSubscriptions) {
                account.push_config = webhook_account(GraphClient::new("token")).push_config;
            }
            let scope = CursorScope::FolderType {
                folder: crate::account::foreign::encode_foreign("shared@example.com", "collection"),
                ty,
            };
            let result = push_subscribe(account.clone(), vec![scope.clone()])
                .await
                .expect("push cannot cover a collection typed reads cannot address");
            assert_all_refused(&result, 1);
            let error = &result.outcomes().failed()[0].error;
            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::PushSubscribe)
            ));
            assert_eq!(error.scope(), Some(&ErrorScope::Cursor(scope)));
            assert!(client.take_rest_requests().is_empty());
            assert!(account.webhooks.store().rows_for_tests().is_empty());
            assert!(
                account
                    .ews
                    .registrations_for_tests()
                    .read()
                    .await
                    .is_empty()
            );
        }
    }
}
