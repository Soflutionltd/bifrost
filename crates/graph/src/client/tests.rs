use bifrost_types::TransmissionState;

use super::*;

/// The `Json` diagnostic label is format-neutral because Autodiscover
/// XML and OneDrive upload failures share the variant, so a Graph REST
/// body that does not decode must say so itself. It used to carry only
/// serde's bare message, naming neither Graph nor JSON.
#[test]
fn a_graph_rest_parse_failure_names_graph_json() {
    let response = RestResponse {
        status: reqwest::StatusCode::OK,
        headers: reqwest::header::HeaderMap::new(),
        body: Bytes::from_static(b"{not json"),
        retry_after: None,
    };
    match parse_json_response::<serde_json::Value>(response) {
        Err(GraphError::Json { message, body }) => {
            assert!(message.starts_with("Graph REST JSON body: "), "{message}");
            assert_eq!(body.as_deref(), Some(&b"{not json"[..]));
        }
        other => panic!("expected Json, got {other:?}"),
    }
}

#[tokio::test]
async fn trims_api_base() {
    let client = GraphClient::with_api_base("https://example.test/v1.0/", "token");
    assert_eq!(client.api_base(), "https://example.test/v1.0");
    assert_eq!(client.access_token().await, "token");
}

#[test]
fn harness_api_base_redirects_autodiscover_and_ews() {
    // A harness pointing the Graph api-base at its mock must get the
    // Autodiscover + EWS surfaces redirected too: in production they
    // live on `outlook.office365.com`, a different host from Graph, so
    // an api-base-only override left them hitting the real service.
    let harness = GraphClient::with_api_base("http://127.0.0.1:8181/v1.0", "token");
    assert_eq!(harness.outlook_base(), "http://127.0.0.1:8181");
    assert_eq!(
        crate::ews::ews_url(harness.outlook_base()),
        "http://127.0.0.1:8181/EWS/Exchange.asmx"
    );
    assert_eq!(
        crate::account::autodiscover_soap_url(harness.outlook_base()),
        "http://127.0.0.1:8181/autodiscover/autodiscover.svc"
    );
    assert_eq!(
        crate::account::autodiscover_xml_url(harness.outlook_base()),
        "http://127.0.0.1:8181/autodiscover/autodiscover.xml"
    );

    // The production Graph base keeps the production Outlook origin -
    // Autodiscover/EWS are NOT on the Graph host.
    let production = GraphClient::new("token");
    assert_eq!(production.outlook_base(), OUTLOOK_BASE);
    assert_eq!(
        crate::ews::ews_url(production.outlook_base()),
        "https://outlook.office365.com/EWS/Exchange.asmx"
    );

    // A shared-mailbox client inherits the override.
    assert_eq!(
        harness
            .for_shared_mailbox("shared@contoso.com")
            .outlook_base(),
        "http://127.0.0.1:8181"
    );

    // An explicit override wins over the derivation.
    assert_eq!(
        production
            .with_outlook_base("https://ews.test/")
            .outlook_base(),
        "https://ews.test"
    );
}

#[tokio::test]
async fn rotated_token_source_is_read() {
    use bifrost_net::AccessToken;

    let source = StaticTokenSource::new("old-token", None);
    let client = GraphClient::with_source(GRAPH_API_BASE, Arc::new(source.clone()));
    assert_eq!(client.access_token().await, "old-token");
    source.set(AccessToken::new("new-token", None));
    assert_eq!(client.access_token().await, "new-token");
}

#[tokio::test]
async fn outlook_credentials_survive_derivation_without_replacing_graph_credentials() {
    let source = StaticTokenSource::new("exchange-token", None);
    let client = GraphClient::new("graph-token").with_outlook_source(Arc::new(source.clone()));
    let derived = client
        .for_shared_mailbox("shared@example.com")
        .with_outlook_base(OUTLOOK_BASE)
        .metered()
        .0;
    let url = reqwest::Url::parse("https://outlook.office365.com/EWS/Exchange.asmx")
        .expect("fixture URL");
    let policy = derived.outlook_auth();
    let bifrost_net::HopCredential::Bearer(selected) =
        policy.admit(None, &url).expect("configured Outlook source")
    else {
        panic!("Outlook must select a bearer source");
    };
    assert_eq!(
        selected.current().await.expect("token").as_str(),
        "exchange-token"
    );
    source.set(bifrost_net::AccessToken::new(
        "rotated-exchange-token",
        None,
    ));
    assert_eq!(
        selected.current().await.expect("rotated token").as_str(),
        "rotated-exchange-token"
    );
    assert_eq!(client.access_token().await, "graph-token");
    let foreign = reqwest::Url::parse("https://graph.microsoft.com/v1.0/me").expect("fixture URL");
    assert!(policy.admit(Some(&url), &foreign).is_err());
}

#[tokio::test]
async fn autodiscover_wire_uses_outlook_source() {
    let client = GraphClient::new("graph-token")
        .with_outlook_source(Arc::new(StaticTokenSource::new("exchange-token", None)));
    client.script_aux([ScriptedRestResponse::text(
        reqwest::StatusCode::OK,
        "<root/>",
    )]);
    let url = client
        .admit_outlook_target("https://outlook.office365.com/autodiscover/autodiscover.xml")
        .expect("configured origin");
    client
        .execute_aux(
            reqwest::Method::POST,
            AuxTarget::Bearer(&url),
            &[],
            Bytes::new(),
            None,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .expect("scripted response");
    let requests = client.rest_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]
            .headers
            .get(reqwest::header::AUTHORIZATION)
            .expect("bearer"),
        "Bearer exchange-token"
    );
}

#[test]
fn separate_outlook_origin_requires_its_own_source() {
    let client = GraphClient::new("graph-token");
    let url = reqwest::Url::parse("https://outlook.office365.com/EWS/Exchange.asmx")
        .expect("fixture URL");
    assert!(matches!(
        client.outlook_auth().admit(None, &url),
        Err(bifrost_net::Error::HopPolicy(error))
            if matches!(error.kind(), bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::OperatorOverrideNeeded
            ))
    ));
}

#[test]
fn invalid_outlook_origin_requires_operator_configuration() {
    let policy = OutlookAuth {
        base: Base::parse("not a URL"),
        source: None,
    };
    let url = reqwest::Url::parse("https://outlook.office365.com/EWS/Exchange.asmx")
        .expect("fixture URL");
    assert!(matches!(
        bifrost_net::HopPolicy::admit(&policy, None, &url),
        Err(bifrost_net::Error::HopPolicy(error))
            if matches!(error.kind(), bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::OperatorOverrideNeeded
            ))
    ));
}

#[tokio::test]
async fn same_origin_exchange_retains_single_service_source() {
    let client = GraphClient::with_api_base("https://mail.example.com/v1.0", "single-token");
    let url =
        reqwest::Url::parse("https://mail.example.com/EWS/Exchange.asmx").expect("fixture URL");
    let bifrost_net::HopCredential::Bearer(source) = client
        .outlook_auth()
        .admit(None, &url)
        .expect("same service origin")
    else {
        panic!("same service must select a bearer source");
    };
    assert_eq!(
        source.current().await.expect("token").as_str(),
        "single-token"
    );
}

#[test]
fn api_path_prefix_returns_me_for_primary_mailbox() {
    let client = GraphClient::new("token");
    assert_eq!(client.api_path_prefix(), "/me");
    assert!(!client.is_shared_mailbox());
}

#[test]
fn for_shared_mailbox_creates_scoped_client() {
    let client = GraphClient::new("token");
    let scoped = client.for_shared_mailbox("shared@example.com");
    assert_eq!(scoped.api_path_prefix(), "/users/shared%40example.com");
    assert_eq!(scoped.mailbox_id(), Some("shared@example.com"));
    assert!(scoped.is_shared_mailbox());
}

#[test]
fn non_versioned_api_base_keeps_its_path() {
    let client = GraphClient::with_api_base("http://127.0.0.1:8181/graph", "token");
    assert_eq!(client.api_base(), "http://127.0.0.1:8181/graph");
    // The Outlook origin, by contrast, correctly follows the redirect.
    assert_eq!(client.outlook_base(), "http://127.0.0.1:8181");
}

/// A client with no attached transport is the client's own invariant
/// failing, on every send path: it used to be minted as a
/// `Network(Unsent)` error, which the engine retried as a network fault
/// forever, though a retry of the same request never attaches anything.
#[tokio::test]
async fn an_unattached_client_is_an_internal_failure_on_every_send_path() {
    let client = GraphClient::new("token");
    let url = client.api_url("/me").expect("api url");
    let is_internal = |error: GraphError| matches!(error, GraphError::Internal { .. });

    assert!(is_internal(
        client
            .get::<serde_json::Value>(Resource::Outlook, &url)
            .await
            .expect_err("rest")
    ));
    assert!(is_internal(
        client
            .execute_aux(
                reqwest::Method::POST,
                AuxTarget::Bearer(&url),
                &[],
                Bytes::new(),
                None,
                bifrost_net::ReplayPolicy::Idempotent
            )
            .await
            .err()
            .expect("aux")
    ));
    assert!(is_internal(
        client
            .download_stream(Resource::Outlook, &url, None)
            .await
            .err()
            .expect("download")
    ));
}

#[test]
fn api_url_joins_paths_and_admits_only_the_api_origin() {
    // The `@odata.nextLink` / `@odata.deltaLink` walk feeds absolute
    // URLs back in; rewriting them onto the api-base would break
    // pagination, so a same-origin absolute URL passes through. One on
    // any other origin is refused: the request would carry the bearer.
    let client = GraphClient::with_api_base("https://x/v1.0", "token");
    assert_eq!(
        client.api_url("/me/messages").expect("path").as_str(),
        "https://x/v1.0/me/messages"
    );
    assert_eq!(
        client.api_url("me/messages").expect("bare path").as_str(),
        "https://x/v1.0/me/messages"
    );
    assert_eq!(
        client
            .api_url("https://x/v1.0/next?$skiptoken=a")
            .expect("same origin")
            .as_str(),
        "https://x/v1.0/next?$skiptoken=a"
    );
    assert!(matches!(
        client.api_url("https://graph.example/next?$skiptoken=a"),
        Err(GraphError::Configuration { .. })
    ));
    assert!(matches!(
        client.admit_link(&ProviderLink::for_tests("http://x/v1.0/next")),
        Err(GraphError::ProviderLinkRefused { .. })
    ));
}

#[test]
fn rate_limit_host_tracks_the_api_base_host() {
    // The per-host token bucket must follow a redirected base, or a
    // harness run would meter against `graph.microsoft.com`.
    let host = |base: &str| host_from_api_base(&Base::parse(base));
    assert_eq!(host("https://graph.microsoft.com/v1.0"), GRAPH_HOST);
    assert_eq!(host("http://127.0.0.1:8181/v1.0"), "127.0.0.1");
    // An unparseable base falls back to production rather than panicking.
    assert_eq!(host("not a url"), GRAPH_HOST);
}

/// nc-9's shape: `with_account_net` was the one constructor that
/// hardcoded `rate_limit_host` to the production Graph host, so an
/// injected net against a redirected base metered under the wrong
/// bucket. It must derive from the supplied base like the others.
#[test]
fn with_account_net_derives_the_rate_limit_host_from_its_base() {
    let donor = GraphClient::new("token");
    donor.attach_account(AccountId("with-account-net-host-probe".to_string()));
    let net = donor.account_net().expect("account net attached");
    let client = GraphClient::with_account_net(
        net,
        "http://127.0.0.1:8181/v1.0",
        Arc::new(StaticTokenSource::new("token", None)),
    );
    assert_eq!(client.inner.rate_limit_host, "127.0.0.1");
}

#[test]
fn outlook_base_keeps_the_scheme_and_port_of_a_redirected_api_base() {
    let derive = |base: &str| derive_outlook_base(&Base::parse(base));
    assert_eq!(
        derive("https://graph.contoso-cloud.test/v1.0").as_str(),
        "https://graph.contoso-cloud.test"
    );
    assert_eq!(
        derive("http://127.0.0.1:8181/v1.0").as_str(),
        "http://127.0.0.1:8181"
    );
    // An unusable Graph base derives an unusable Outlook origin rather
    // than falling back to production: the fallback would have left
    // Autodiscover and EWS sending the bearer to the real service.
    assert!(derive("nonsense").url().is_none());
    assert!(
        GraphClient::with_api_base("nonsense", "token")
            .ews_url()
            .is_err()
    );
    // An explicit Outlook origin still repairs it.
    assert!(
        GraphClient::with_api_base("nonsense", "token")
            .with_outlook_base("https://ews.test")
            .ews_url()
            .is_ok()
    );
}

#[test]
fn shared_mailbox_prefix_percent_encodes_the_routing_key() {
    // The routing key is an SMTP address; `@` and any `+` tag must not
    // leak into the path unencoded.
    let client = GraphClient::new("token").for_shared_mailbox("a+tag@contoso.com");
    let prefix = client.api_path_prefix();
    assert!(!prefix.contains('@'), "{prefix}");
    assert!(!prefix.contains('+'), "{prefix}");
    assert!(prefix.starts_with("/users/"), "{prefix}");
    // The stored key uses the same ASCII canonical form as routing maps.
    assert_eq!(client.mailbox_id(), Some("a+tag@contoso.com"));
    assert!(!client.uses_default_mailbox());
}

#[test]
fn routed_error_context_leaves_throttle_decisions_to_classification() {
    let client = GraphClient::new("token").for_shared_mailbox("Shared@Contoso.com");
    let budget = client.mailbox_budget();
    for (status, body, throttled) in [
        (503, "", false),
        (429, "", true),
        (507, "", true),
        (400, r#"{"error":{"code":"TooManyRequests"}}"#, true),
        (503, r#"{"error":{"code":"TooManyRequests"}}"#, true),
    ] {
        let source = GraphError::Response(crate::error::GraphResponseError::from_response(
            reqwest::StatusCode::from_u16(status).unwrap(),
            reqwest::header::HeaderMap::new(),
            Bytes::from(body),
            None,
        ));
        let error = crate::account::graph_error::into_account_error(
            client.with_mailbox_context(&Resource::Outlook, None, source),
            crate::account::graph_error::GraphErrorContext::graph(
                bifrost_types::AccountOperation::SyncChanges,
            ),
        );
        assert_eq!(
            !error.throttle_budgets().is_empty(),
            throttled,
            "{status}: {body}"
        );
        if throttled {
            assert_eq!(error.throttle_budgets(), std::slice::from_ref(&budget));
        } else {
            assert!(matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Server(
                    bifrost_types::ServerErrorKind::Unavailable
                )
            ));
        }
    }
}

/// A throttle is tagged with the budget of the mailbox the request was
/// routed to, and only when the request was routed to one.
///
/// The shared client's 429 under `/users/{key}` carries that mailbox's
/// budget, distinct from the primary's. A 429 on `/subscriptions` (an
/// app-and-tenant budget, not a mailbox one) and on `$batch` (which can
/// mix mailboxes) is left as the transport shaped it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_throttle_is_tagged_with_the_mailbox_it_was_routed_to() {
    use reqwest::StatusCode;
    let primary = GraphClient::new("token");
    primary
        .observe_primary("ME-OID", &[Some("Me@Contoso.com")])
        .expect("first observation");
    let shared = primary.for_shared_mailbox("Shared@Contoso.com");
    let throttle =
        || {
            [ScriptedRestResponse::empty(StatusCode::TOO_MANY_REQUESTS)
                .with_header("Retry-After", "5")]
        };

    shared.script_rest(throttle());
    let url = shared
        .api_url(&format!("{}/messages", shared.api_path_prefix()))
        .expect("api url");
    match shared
        .execute_wire(
            Resource::Outlook,
            &url,
            reqwest::Method::GET,
            None,
            RequestOptions::default(),
            None,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
    {
        Err(GraphError::MailboxContext { budget, .. }) => {
            assert_eq!(budget, shared.mailbox_budget());
            assert!(
                budget.as_str().ends_with("mailbox:shared@contoso.com"),
                "{budget:?}"
            );
            assert_ne!(budget, primary.mailbox_budget());
        }
        other => panic!("a shared-mailbox 429 carries its budget: {:?}", other.err()),
    }
    assert!(primary.mailbox_budget().as_str().ends_with("object:me-oid"));

    // Another spelling of the same origin names the same budget, and
    // still attributes its own requests.
    let shouted = GraphClient::with_api_base("HTTPS://GRAPH.Microsoft.com:443/v1.0", "token")
        .for_shared_mailbox("shared@contoso.com");
    assert_eq!(shouted.mailbox_budget(), shared.mailbox_budget());
    // And another API version against the same mailbox is the same
    // provider budget.
    let beta = GraphClient::with_api_base("https://graph.microsoft.com/beta", "token")
        .for_shared_mailbox("shared@contoso.com");
    assert_eq!(beta.mailbox_budget(), shared.mailbox_budget());
    shouted.script_rest(throttle());
    let url = shouted
        .api_url(&format!("{}/messages", shouted.api_path_prefix()))
        .expect("api url");
    assert!(matches!(
        shouted
            .execute_wire(
                Resource::Outlook,
                &url,
                reqwest::Method::GET,
                None,
                RequestOptions::default(),
                None,
                bifrost_net::ReplayPolicy::Idempotent
            )
            .await,
        Err(GraphError::MailboxContext { .. })
    ));

    for path in ["/subscriptions", "/$batch"] {
        primary.script_rest(throttle());
        let url = primary.api_url(path).expect("api url");
        assert!(
            matches!(
                primary
                    .execute_wire(
                        Resource::Unmetered,
                        &url,
                        reqwest::Method::GET,
                        None,
                        RequestOptions::default(),
                        None,
                        bifrost_net::ReplayPolicy::Idempotent
                    )
                    .await,
                Err(GraphError::Net(_))
            ),
            "{path} is not charged to one mailbox and must stay untagged"
        );
    }
}

// A reserved concurrency claim is not yet a recorded wire request:
// admission, rate and token futures precede polling ScriptedDispatch.
// Drive those stages with a bounded poll/yield loop before inspecting
// counts. The operation must stay pending on a claim or canned response.
async fn drive_pending<F: std::future::Future>(mut request: std::pin::Pin<&mut F>) {
    for _ in 0..64 {
        assert!(futures::FutureExt::now_or_never(request.as_mut()).is_none());
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn outlook_admission_is_per_mailbox_and_unmetered_work_bypasses_it() {
    let primary = GraphClient::new("token");
    primary.script_aux_pending(7);
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    let net = primary.attached_net().expect("scripted net");
    let limit = net.shared_concurrency_limit(primary.concurrency_key(&net), 4);
    let other = net.shared_concurrency_limit(shared.concurrency_key(&net), 4);
    let url = primary.api_url("/me/messages").expect("url");
    let shared_path = format!("{}/messages", shared.api_path_prefix());
    let shared_url = shared.api_url(&shared_path).expect("shared url");
    let mut active = Vec::new();
    for _ in 0..4 {
        let mut request = Box::pin(primary.get::<serde_json::Value>(Resource::Outlook, &url));
        drive_pending(request.as_mut()).await;
        active.push(request);
    }
    assert_eq!(limit.in_flight(), 4);
    assert_eq!(primary.wire_attempts(), 4);
    let mut fifth = Box::pin(primary.get::<serde_json::Value>(Resource::Outlook, &url));
    drive_pending(fifth.as_mut()).await;
    assert_eq!(primary.wire_attempts(), 4);
    let mut foreign = Box::pin(shared.get::<serde_json::Value>(Resource::Outlook, &shared_url));
    drive_pending(foreign.as_mut()).await;
    assert_eq!(other.in_flight(), 1);
    let requests = primary.take_rest_requests();
    // The request log includes the fifth primary call while its claim waits.
    assert_eq!(requests.len(), 6);
    assert!(
        requests[..5]
            .iter()
            .all(|request| request.url.ends_with("/me/messages"))
    );
    assert!(
        requests[5]
            .url
            .ends_with("/users/shared%40contoso.com/messages")
    );
    let mut unmetered = Box::pin(primary.get::<serde_json::Value>(Resource::Unmetered, &url));
    drive_pending(unmetered.as_mut()).await;
    assert_eq!(primary.wire_attempts(), 6);
    assert_eq!(limit.in_flight(), 4);
    drop(active.pop());
    drive_pending(fifth.as_mut()).await;
    assert_eq!(primary.wire_attempts(), 7);
    assert_eq!(limit.in_flight(), 4);
    drop((active, fifth, foreign, unmetered));
    assert_eq!(limit.in_flight(), 0);
    assert_eq!(other.in_flight(), 0);
}

#[tokio::test]
async fn a_primary_address_alias_shares_the_fixed_primary_limit() {
    let primary = GraphClient::new("token");
    primary.script_aux_pending(5);
    let alias = primary.for_shared_mailbox("ME@contoso.com");
    let net = primary.attached_net().expect("scripted net");
    let key = primary.concurrency_key(&net);
    primary.set_primary_address(Some("me@Contoso.com".into()));
    assert_eq!(primary.concurrency_key(&net), key);
    assert_eq!(alias.concurrency_key(&net), key);
    let limit = net.shared_concurrency_limit(key, 4);
    let url = primary.api_url("/me/messages").expect("url");
    let mut active = Vec::new();
    for _ in 0..4 {
        let mut request = Box::pin(primary.get::<serde_json::Value>(Resource::Outlook, &url));
        drive_pending(request.as_mut()).await;
        active.push(request);
    }
    let mut fifth = std::pin::pin!(alias.get::<serde_json::Value>(Resource::Outlook, &url));
    drive_pending(fifth.as_mut()).await;
    assert_eq!(primary.wire_attempts(), 4);
    assert_eq!(limit.in_flight(), 4);
    drop(active);
    drive_pending(fifth.as_mut()).await;
    assert_eq!(primary.wire_attempts(), 5);
    assert_eq!(limit.in_flight(), 1);
}

#[tokio::test]
async fn directory_queries_bypass_a_saturated_mailbox_without_throttle_tags() {
    use bifrost_types::Account;
    let client = GraphClient::new("token");
    client.script_aux_pending(4);
    let net = client.attached_net().expect("net");
    let limit = net.shared_concurrency_limit(client.concurrency_key(&net), 4);
    let url = client.api_url("/me/messages").expect("url");
    let mut active = Vec::new();
    for _ in 0..4 {
        let mut request = Box::pin(client.get::<serde_json::Value>(Resource::Outlook, &url));
        drive_pending(request.as_mut()).await;
        active.push(request);
    }
    client.script_rest([ScriptedRestResponse::empty(
        reqwest::StatusCode::TOO_MANY_REQUESTS,
    )]);
    let account = crate::account::GraphAccount::new_for_tests(
        client.clone(),
        crate::account::PushMode::GraphSubscriptions,
    );
    let mut query = Account::directory_search(&account, "ada".into(), None, None);
    let mut result = None;
    for _ in 0..64 {
        if let Some(value) = futures::FutureExt::now_or_never(query.as_mut()) {
            result = Some(value);
            break;
        }
        tokio::task::yield_now().await;
    }
    let error = result
        .expect("directory query must bypass mailbox admission")
        .expect_err("429");
    assert!(error.throttle_budgets().is_empty());
    assert_eq!(limit.in_flight(), 4);
    assert!(
        client
            .take_rest_requests()
            .last()
            .expect("query")
            .url
            .contains("/users?")
    );
}

#[tokio::test]
async fn opening_a_derived_factory_preserves_primary_identity() {
    use bifrost_types::AccountFactory;
    let primary = GraphClient::new("token");
    primary
        .observe_primary("a-id", &[Some("a@contoso.com")])
        .expect("first observation");
    primary.script_rest([
        ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "b-id", "mail": "b@contoso.com"}),
        ),
        // The bearer subject page cursors bind: the profile above names the
        // shared mailbox, not who authenticates.
        ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({"id": "a-id"})),
        ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({"value": []})),
    ]);
    let shared = primary
        .for_shared_mailbox("b@contoso.com")
        .with_outlook_base("https://outlook.office365.com");
    let alias = primary.for_shared_mailbox("A@CONTOSO.COM");
    let budget = primary.mailbox_budget();
    crate::account::GraphAccountFactory::new(shared.clone())
        .open(AccountId("primary".into()))
        .await
        .expect("open shared factory");
    let requests = primary.take_rest_requests();
    assert!(
        requests[0].url.contains("/users/") && requests[0].url.contains("?$select=id,"),
        "{}",
        requests[0].url
    );
    assert!(
        requests[1].url.ends_with("/me?$select=id"),
        "{}",
        requests[1].url
    );
    let net = primary.attached_net().expect("net");
    assert_eq!(primary.mailbox_budget(), budget);
    assert_eq!(alias.concurrency_key(&net), primary.concurrency_key(&net));
    assert_ne!(shared.concurrency_key(&net), primary.concurrency_key(&net));
}

/// The primary's throttle budget is its owner's object id, so a reopen that
/// reads a renamed address keeps the hold recorded before the rename; and a
/// route spelling the primary address keeps its routing-key budget whatever
/// the profile address says, so it never moves under a hold it published.
#[tokio::test]
async fn a_primary_rename_keeps_every_route_on_its_budget() {
    use bifrost_types::AccountFactory;
    let profile = |mail: &str| {
        ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "Owner-OID", "mail": mail}),
        )
    };
    // Open's capability probe after the profile read.
    let empty_page =
        || ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({"value": []}));
    let primary = GraphClient::new("token");
    let route = primary.for_shared_mailbox("old@contoso.com");
    let factory = crate::account::GraphAccountFactory::new(primary.clone());
    primary.script_rest([profile("old@contoso.com"), empty_page()]);
    let _first = factory
        .open(AccountId("primary".into()))
        .await
        .expect("first open");
    let budget = primary.mailbox_budget();
    let route_budget = route.mailbox_budget();
    assert!(budget.as_str().ends_with("object:owner-oid"), "{budget:?}");
    assert!(
        route_budget.as_str().ends_with("mailbox:old@contoso.com"),
        "{route_budget:?}"
    );

    let net = primary.attached_net().expect("net");
    let primary_key = primary.concurrency_key(&net);
    assert_eq!(route.concurrency_key(&net), primary_key);

    primary.script_rest([profile("new@contoso.com"), empty_page()]);
    let _second = factory
        .open(AccountId("primary".into()))
        .await
        .expect("reopen after rename");
    assert_eq!(primary.mailbox_budget(), budget);
    assert_eq!(route.mailbox_budget(), route_budget);
    // The old spelling stays a primary alias, so a route naming it keeps
    // claiming the primary's four permits; the new spelling joins it.
    assert_eq!(route.concurrency_key(&net), primary_key);
    let renamed = primary.for_shared_mailbox("NEW@contoso.com");
    assert_eq!(renamed.concurrency_key(&net), primary_key);
    let by_id = primary.for_shared_mailbox("owner-oid");
    assert_eq!(by_id.concurrency_key(&net), primary_key);
}

/// A token source serves one principal for its lifetime. An open that reads
/// another owner refuses before publishing anything, so the family keeps
/// the identity its open handles were prepared for.
#[tokio::test]
async fn a_reopen_that_reads_another_owner_is_refused() {
    use bifrost_types::AccountFactory;
    let primary = GraphClient::new("token");
    let factory = crate::account::GraphAccountFactory::new(primary.clone());
    primary.script_rest([
        ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "alice-oid", "mail": "alice@contoso.com"}),
        ),
        ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({"value": []})),
    ]);
    let _first = factory
        .open(AccountId("primary".into()))
        .await
        .expect("first open");
    let budget = primary.mailbox_budget();
    primary.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"id": "bob-oid", "mail": "bob@contoso.com"}),
    )]);
    assert!(
        factory.open(AccountId("primary".into())).await.is_err(),
        "a different owner must refuse the open"
    );
    assert_eq!(primary.mailbox_budget(), budget);
    let net = primary.attached_net().expect("net");
    let bob = primary.for_shared_mailbox("bob@contoso.com");
    assert_ne!(bob.concurrency_key(&net), primary.concurrency_key(&net));

    // A routed open reads the bearer from `/me`, and refuses the same way.
    let shared = primary.for_shared_mailbox("team@contoso.com");
    primary.script_rest([
        ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "team-oid", "mail": "team@contoso.com"}),
        ),
        ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "bob-oid"}),
        ),
    ]);
    assert!(
        crate::account::GraphAccountFactory::new(shared)
            .open(AccountId("primary".into()))
            .await
            .is_err(),
        "a routed open whose bearer is another owner must refuse"
    );
}

#[tokio::test]
async fn mixed_owner_hydration_claims_both_mailbox_limits() {
    use bifrost_types::{Account, ObjectId, Projection};
    use futures::StreamExt;
    let primary = GraphClient::new("token");
    primary.script_aux_pending(2);
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    let net = primary.attached_net().expect("net");
    let limit = net.shared_concurrency_limit(primary.concurrency_key(&net), 4);
    let other = net.shared_concurrency_limit(shared.concurrency_key(&net), 4);
    let account = crate::account::GraphAccount::new_for_tests_with_shared(
        primary.clone(),
        crate::account::PushMode::GraphSubscriptions,
        &["shared@contoso.com".into()],
    );
    let ids = vec![
        ObjectId("p1".into()),
        ObjectId("p2".into()),
        ObjectId("shared@contoso.com\u{1f}s1".into()),
    ];
    let mut stream = Account::get_stream(
        &account,
        Box::pin(futures::stream::iter(ids)),
        Projection::Metadata,
    );
    let mut next = Box::pin(stream.next());
    drive_pending(next.as_mut()).await;
    assert_eq!((limit.in_flight(), other.in_flight()), (2, 1));
    // One envelope per mailbox.
    let requests = primary.take_rest_requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests
            .iter()
            .all(|request| request.method == "POST" && request.url.ends_with("/$batch"))
    );
    let urls: Vec<_> = requests
        .iter()
        .flat_map(|request| {
            request.body.as_ref().expect("batch body")["requests"]
                .as_array()
                .expect("items")
                .iter()
                .map(|item| {
                    item["url"]
                        .as_str()
                        .expect("url")
                        .split('?')
                        .next()
                        .expect("path")
                        .to_owned()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        urls,
        vec![
            "/me/messages/p1",
            "/me/messages/p2",
            "/users/shared%40contoso.com/messages/s1"
        ]
    );
    drop(next);
    drop(stream);
    assert_eq!((limit.in_flight(), other.in_flight()), (0, 0));
}

#[tokio::test]
async fn shared_mailbox_hydration_uses_its_limit_while_pending() {
    use bifrost_types::{Account, HydrationProjection, ObjectId};

    let primary = GraphClient::new("token");
    primary.set_primary_address(Some("me@contoso.com".into()));
    primary.script_aux_pending(1);
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    let net = primary.attached_net().expect("scripted net");
    let primary_limit = net.shared_concurrency_limit(primary.concurrency_key(&net), 4);
    let shared_limit = net.shared_concurrency_limit(shared.concurrency_key(&net), 4);
    let account = crate::account::GraphAccount::new_for_tests_with_shared(
        primary.clone(),
        crate::account::PushMode::GraphSubscriptions,
        &["shared@contoso.com".into()],
    );
    let id = ObjectId("shared@contoso.com\u{1f}AAMkshared".into());

    let mut request = Box::pin(Account::message_hydrate(
        &account,
        id,
        HydrationProjection::Headers,
    ));
    drive_pending(request.as_mut()).await;

    assert_eq!(
        (shared_limit.in_flight(), primary_limit.in_flight()),
        (1, 0)
    );
    let requests = primary.take_rest_requests();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]
            .url
            .contains("/users/shared%40contoso.com/messages/AAMkshared")
    );

    drop(request);
    assert_eq!(
        (shared_limit.in_flight(), primary_limit.in_flight()),
        (0, 0)
    );
}

#[tokio::test]
async fn batches_claim_capped_weights_per_mailbox_budget() {
    let primary = GraphClient::new("token");
    primary.script_aux_pending(4);
    primary.set_primary_address(Some("me@contoso.com".into()));
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    let alias = primary.for_shared_mailbox("ME@CONTOSO.COM");
    let net = primary.attached_net().expect("scripted net");
    let limit = net.shared_concurrency_limit(primary.concurrency_key(&net), 4);
    let other = net.shared_concurrency_limit(shared.concurrency_key(&net), 4);
    for (clients, expected, expected_urls) in [
        (
            vec![
                primary.clone(),
                primary.clone(),
                primary.clone(),
                shared.clone(),
                shared.clone(),
            ],
            (3, 2),
            vec![
                "/me/messages",
                "/me/messages",
                "/me/messages",
                "/users/shared%40contoso.com/messages",
                "/users/shared%40contoso.com/messages",
            ],
        ),
        (vec![primary.clone(); 6], (4, 0), vec!["/me/messages"; 6]),
        (
            vec![
                primary.clone(),
                primary.clone(),
                primary.clone(),
                alias.clone(),
                alias.clone(),
                alias,
            ],
            // A route spelling the primary address is its own budget, so
            // its legs form a second envelope; it still claims the primary's
            // concurrency limit, so it waits behind the first envelope's 3.
            (3, 0),
            vec![
                "/me/messages",
                "/me/messages",
                "/me/messages",
                "/users/me%40contoso.com/messages",
                "/users/me%40contoso.com/messages",
                "/users/me%40contoso.com/messages",
            ],
        ),
    ] {
        let batch = crate::types::BatchRequest {
            requests: clients
                .iter()
                .enumerate()
                .map(|(index, client)| crate::types::BatchRequestItem {
                    id: index.to_string(),
                    method: "GET".into(),
                    url: format!("{}/messages", client.api_path_prefix()),
                    body: None,
                    headers: None,
                })
                .collect(),
        };
        let mut request = Box::pin(crate::account::batch::submit_all(
            &primary, &clients, &batch,
        ));
        drive_pending(request.as_mut()).await;
        assert_eq!((limit.in_flight(), other.in_flight()), expected);
        // One envelope per mailbox, its legs keeping their submitted ids.
        let urls: Vec<String> = primary
            .take_rest_requests()
            .iter()
            .flat_map(|recorded| {
                recorded.body.as_ref().expect("batch body")["requests"]
                    .as_array()
                    .expect("batch items")
                    .iter()
                    .map(|item| item["url"].as_str().expect("subrequest url").to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(urls, expected_urls);
        drop(request);
        assert_eq!((limit.in_flight(), other.in_flight()), (0, 0));
    }
    assert_eq!(primary.wire_attempts(), 4);
}

#[tokio::test]
async fn continuation_spelling_keeps_the_walk_mailbox_on_a_throttle() {
    let primary = GraphClient::new("token");
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    shared.script_rest([
        ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({
            "value": [],
            "@odata.nextLink": "https://graph.microsoft.com/v1.0/users('shared@contoso.com')/mailFolders?$skiptoken=next",
        })),
        ScriptedRestResponse::empty(reqwest::StatusCode::TOO_MANY_REQUESTS),
    ]);
    match shared.list_mail_folders().await {
        Err(GraphError::MailboxContext { budget, .. }) => {
            assert_eq!(budget, shared.mailbox_budget());
            assert_ne!(budget, primary.mailbox_budget());
        }
        other => panic!("the walk retains its owning mailbox: {other:?}"),
    }
    assert_eq!(shared.wire_attempts(), 2);
}

#[test]
fn attach_account_uses_engine_account_id() {
    let client = GraphClient::new("token");
    client.attach_account(AccountId("engine-account".to_string()));
    let account_net = client.account_net().expect("account net attached");
    assert_eq!(
        account_net.account(),
        &AccountId("engine-account".to_string())
    );
}

/// The attachment restricts the account bearer to the Graph origin in the
/// transport too, so a request that skipped `Base::admit` cannot carry it
/// to another host.
#[tokio::test]
async fn attached_account_bearer_reaches_only_the_graph_origin() {
    let wire =
        bifrost_net::test_support::ScriptedDispatch::new([bifrost_net::test_support::canned(
            reqwest::StatusCode::OK,
            b"{}",
        )]);
    let mut client = GraphClient::with_api_base("https://graph.test/v1.0", "token");
    Arc::get_mut(&mut client.inner)
        .expect("new client is exclusive")
        .net = Some(bifrost_net::test_support::scripted_net(
        &wire,
        bifrost_net::NetConfig::default(),
    ));
    client.attach_account(AccountId("graph-origins".to_string()));
    let account_net = client.account_net().expect("account net attached");

    let refused = account_net
        .get("https://elsewhere.test/v1.0/me")
        .send()
        .await;
    assert!(
        matches!(
            &refused,
            Err(bifrost_net::Error::InvalidRequest { field: "url", .. })
        ),
        "an off-origin bearer request is refused before sending"
    );
    assert!(wire.requests().is_empty());

    account_net
        .get("https://graph.test/v1.0/me")
        .send()
        .await
        .expect("the Graph origin carries the bearer");
    assert_eq!(wire.requests().len(), 1);
}

fn opened_shape_account(client: &GraphClient) -> crate::account::GraphAccount {
    crate::account::GraphAccount::new_for_tests(
        client.clone(),
        crate::account::PushMode::GraphSubscriptions,
    )
}

#[test]
fn opened_account_forwards_bandwidth_cap() {
    use bifrost_types::Account;

    let client = GraphClient::new("token");
    client.attach_account(AccountId("graph-cap-forward".to_string()));
    let account = opened_shape_account(&client);
    account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(1234));
    assert_eq!(client.account_net().unwrap().bandwidth_cap(), Some(1234));
    account.set_bandwidth_cap(None);
    assert_eq!(client.account_net().unwrap().bandwidth_cap(), None);
}

#[test]
fn same_id_reattach_preserves_forwarded_bandwidth_cap() {
    use bifrost_types::Account;

    let client = GraphClient::new("token");
    let id = AccountId("graph-cap-reattach".to_string());
    client.attach_account(id.clone());
    let account = opened_shape_account(&client);
    account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(2345));
    assert_eq!(client.account_net().unwrap().bandwidth_cap(), Some(2345));
    // Keep no AccountNet clone alive across replacement: only the slot
    // may hold the registry's weakly retained budget alive.
    client.attach_account(id);
    assert_eq!(client.account_net().unwrap().bandwidth_cap(), Some(2345));
    account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(3456));
    assert_eq!(client.account_net().unwrap().bandwidth_cap(), Some(3456));
}

#[test]
fn injected_client_retag_uses_destination_bandwidth_budget() {
    use bifrost_types::Account;

    let wire = bifrost_net::test_support::ScriptedDispatch::new([]);
    let net = bifrost_net::test_support::scripted_net(&wire, bifrost_net::NetConfig::default());
    let source = net.attach_account(
        AccountId("graph-cap-source".to_string()),
        AccountSpec::new(None),
    );
    source.set_bandwidth_cap(bifrost_types::BandwidthCap::new(1111));
    let destination_id = AccountId("graph-cap-destination".to_string());
    let destination = net.attach_account(destination_id.clone(), AccountSpec::new(None));
    destination.set_bandwidth_cap(bifrost_types::BandwidthCap::new(2222));
    let client = GraphClient::with_account_net(
        source.clone(),
        "https://graph.microsoft.com/v1.0",
        Arc::new(StaticTokenSource::new("token", None)),
    );
    let budget = client.mailbox_budget();
    let key = client.concurrency_key(&source);
    let client = client.open_transport(destination_id.clone()).unwrap();
    // Retagging changes accounting, not which mailbox this client names.
    assert_eq!(client.mailbox_budget(), budget);
    assert_eq!(client.concurrency_key(&source), key);
    let attached = client.account_net().unwrap();
    assert_eq!(attached.account(), &destination_id);
    assert_eq!(attached.bandwidth_cap(), Some(2222));
    let account = opened_shape_account(&client);
    account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(3333));
    assert_eq!(attached.bandwidth_cap(), Some(3333));
    assert_eq!(destination.bandwidth_cap(), Some(3333));
    assert_eq!(source.bandwidth_cap(), Some(1111));
}

#[tokio::test]
async fn injected_graph_transport_refuses_a_second_engine_id() {
    use bifrost_types::AccountFactory;

    let seed_id = AccountId("seed".into());
    let wire =
        bifrost_net::test_support::ScriptedDispatch::new([bifrost_net::test_support::canned(
            reqwest::StatusCode::BAD_REQUEST,
            b"{}",
        )]);
    let net = bifrost_net::test_support::scripted_net(&wire, bifrost_net::NetConfig::default());
    let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
    let seed = net.attach_account(seed_id, AccountSpec::new(Some(Arc::clone(&token))));
    let template = GraphClient::with_account_net(
        seed.clone(),
        "https://graph.microsoft.com/v1.0",
        Arc::clone(&token),
    );
    let sibling = GraphClient::with_account_net(seed, "https://graph.microsoft.com/v1.0", token);
    let derived = template.for_shared_mailbox("shared");
    let first = AccountId("first".into());
    let second = AccountId("second".into());
    let first_factory = crate::account::GraphAccountFactory::new(template.clone());
    assert!(first_factory.open(first.clone()).await.is_err());
    let before_refusal = wire.requests().len();

    let opened = template.open_transport(first.clone()).unwrap();
    let running = opened.account_net().unwrap();
    running.set_priority(bifrost_types::Priority::Background);
    let factory = crate::account::GraphAccountFactory::new(sibling);
    let Err(error) = factory.open(second).await else {
        panic!("the second engine id opened");
    };
    assert_eq!(
        error.user_safe_text().next(),
        Some("This injected Graph transport is already bound to another account.")
    );
    assert_eq!(wire.requests().len(), before_refusal);
    let reopened = derived.open_transport(first.clone()).unwrap();
    let inherited = reopened.account_net().unwrap();
    assert_eq!(inherited.account(), &first);
    assert_eq!(inherited.priority(), bifrost_types::Priority::Background);
}

/// Every reopen calls `attach_account` again with the same engine
/// id. `Net` mints a fresh registration token per attach and no
/// longer unregisters a previous one, so the displaced handle has
/// to be detached explicitly or the host bucket leaks an attach
/// count per cycle and is never reclaimed.
/// `GraphClient::new` rides the process-wide `Net`, so this keys
/// on a meter entry for an id no other test touches rather than on
/// the shared `GRAPH_HOST` bucket.
#[test]
fn reattaching_the_same_engine_id_does_not_leak_registrations() {
    let client = GraphClient::new("token");
    let id = AccountId("graph-reattach-leak-probe".to_string());
    let net = client.inner.net.clone().expect("default client owns a Net");

    for _ in 0..3 {
        client.attach_account(id.clone());
    }
    bifrost_net::MeterSink::record_bytes_in(net.meter().as_ref(), &id, 5);
    assert_eq!(net.meter().account(id.clone()).bytes_in(), 5);

    client.account_net().expect("account net attached").detach();

    assert_eq!(
        net.meter().account(id).bytes_in(),
        0,
        "three attaches must leave exactly one live registration to detach"
    );
}

/// A reopen's transport is its own: building, failing and dropping the
/// replacement leaves the running account's handle, priority and
/// registration exactly as they were, and the template slot unwritten.
#[test]
fn a_discarded_reopen_leaves_the_running_transport_untouched() {
    let template = GraphClient::new("token");
    let id = AccountId("graph-discarded-reopen-probe".to_string());
    let net = template
        .inner
        .net
        .clone()
        .expect("default client owns a Net");

    let running = template.open_transport(id.clone()).unwrap();
    let running_net = running.account_net().expect("running account attached");
    running_net.set_priority(bifrost_types::Priority::Background);

    let replacement = template.open_transport(id.clone()).unwrap();
    let replacement_net = replacement.account_net().expect("replacement attached");
    assert_eq!(replacement_net.priority(), bifrost_types::Priority::Normal);
    drop(replacement_net);
    drop(replacement);

    assert!(
        template.account_net().is_none(),
        "the template slot is unwritten"
    );
    let still = running.account_net().expect("running account attached");
    assert_eq!(still.priority(), bifrost_types::Priority::Background);
    bifrost_net::MeterSink::record_bytes_in(net.meter().as_ref(), &id, 5);
    assert_eq!(
        net.meter().account(id.clone()).bytes_in(),
        5,
        "the running account's registration must survive the discarded reopen"
    );
    drop(still);
    drop(running_net);
    drop(running);
    assert_eq!(
        net.meter().account(id).bytes_in(),
        0,
        "the last clone of the running handle releases its registration"
    );
}

#[tokio::test]
async fn scripted_rest_records_the_graph_owned_request_and_returns_its_response() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({"id":"ada-id","displayName":"Ada"}),
    )]);

    let profile = client.get_profile().await.expect("scripted profile");
    assert_eq!(profile.display_name.as_deref(), Some("Ada"));
    let requests = client.take_rest_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert!(
        requests[0]
            .url
            .ends_with("/me?$select=id,displayName,mail,userPrincipalName")
    );
    assert_eq!(requests[0].if_match, None);
    assert_eq!(requests[0].prefer, None);
    assert_eq!(requests[0].body, None);

    let response = ScriptedRestResponse::empty(reqwest::StatusCode::TOO_MANY_REQUESTS)
        .with_header("Retry-After", "5");
    assert_eq!(response.headers["retry-after"], "5");
}

#[tokio::test]
async fn bodyless_rest_requests_omit_content_type() {
    let client = GraphClient::new("token");
    client.script_rest([
        ScriptedRestResponse::json(reqwest::StatusCode::OK, serde_json::json!({"id":"m1"})),
        ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
        ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
        ScriptedRestResponse::json(reqwest::StatusCode::CREATED, serde_json::json!({"id":"m2"})),
    ]);

    let _: serde_json::Value = client
        .get_json(Resource::Outlook, "/me/messages/m1")
        .await
        .expect("GET");
    client
        .delete(
            Resource::Outlook,
            "/me/messages/m1",
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .expect("DELETE");
    client
        .post_empty(
            Resource::Outlook,
            "/me/messages/m1/accept",
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .expect("bodyless POST");
    let _: serde_json::Value = client
        .post(
            Resource::Outlook,
            "/me/messages",
            &serde_json::json!({"subject":"created"}),
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .expect("JSON POST");

    let requests = client.rest_requests();
    assert_eq!(requests.len(), 4);
    assert!(requests[0].headers.get("content-type").is_none());
    assert!(requests[1].headers.get("content-type").is_none());
    assert!(requests[2].headers.get("content-type").is_none());
    assert_eq!(
        requests[3]
            .headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
}

/// Issue one GET against a scripted status and return what the
/// caller actually sees. Every response here travels the production
/// retry loop, so these outcomes are the transport's, not a local
/// restatement of them.
async fn outcome_for(
    responses: impl IntoIterator<Item = ScriptedRestResponse>,
) -> Result<RestResponse, GraphError> {
    let client = GraphClient::new("token");
    client.script_rest(responses);
    let url = client.api_url("/me/messages").expect("api url");
    client
        .execute_wire(
            Resource::Outlook,
            &url,
            reqwest::Method::GET,
            None,
            RequestOptions::default(),
            None,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
}

/// `bifrost-net` returns `Ok(Response)` for 2xx and a passed-through
/// 3xx ONLY; every other status leaves its retry loop as a typed
/// `Error`. This used to assert against a local reimplementation of
/// that rule, which could agree with itself while disagreeing with
/// the transport. It now drives the transport.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_scripted_status_takes_the_shape_bifrost_net_produces() {
    use reqwest::StatusCode;

    assert!(
        outcome_for([ScriptedRestResponse::empty(StatusCode::OK)])
            .await
            .is_ok()
    );
    // A 304 on a conditional read is passed through as a response.
    assert!(
        outcome_for([ScriptedRestResponse::empty(StatusCode::NOT_MODIFIED)])
            .await
            .is_ok()
    );

    match outcome_for([ScriptedRestResponse::empty(StatusCode::NOT_FOUND)])
        .await
        .as_ref()
        .map_err(GraphError::terminal)
    {
        Err(GraphError::Net(bifrost_net::Error::Status { code, .. })) => {
            assert_eq!(*code, StatusCode::NOT_FOUND);
        }
        _ => panic!("a terminal 4xx is Error::Status"),
    }

    // The funnel tags an Outlook throttle with the client's mailbox
    // budget; the transport's shape
    // survives underneath it unchanged.
    match outcome_for([
        ScriptedRestResponse::empty(StatusCode::TOO_MANY_REQUESTS).with_header("Retry-After", "5")
    ])
    .await
    {
        Err(GraphError::MailboxContext { source, .. }) => match *source {
            GraphError::Net(bifrost_net::Error::RateLimited { final_response }) => {
                // The delta was resolved against the response's arrival,
                // so the hint is an instant the server's 5 seconds end at.
                let retry_after = final_response.retry_after;
                let Some(hint @ bifrost_types::RetryHint::Until(_)) = retry_after else {
                    panic!("a delta Retry-After resolves to Until, got {retry_after:?}");
                };
                let remaining = hint.min_delay(std::time::SystemTime::now());
                assert!(
                    remaining > std::time::Duration::ZERO
                        && remaining <= std::time::Duration::from_secs(5),
                    "{remaining:?}"
                );
                assert_eq!(final_response.status, StatusCode::TOO_MANY_REQUESTS);
            }
            _ => panic!("429 past the budget is Error::RateLimited"),
        },
        _ => panic!("an Outlook 429 carries the mailbox budget"),
    }

    match outcome_for([ScriptedRestResponse::empty(
        StatusCode::INTERNAL_SERVER_ERROR,
    )])
    .await
    .as_ref()
    .map_err(GraphError::terminal)
    {
        Err(GraphError::Net(bifrost_net::Error::RetryBudgetExhausted {
            final_response: Some(final_response),
            ..
        })) => assert_eq!(final_response.status, StatusCode::INTERNAL_SERVER_ERROR),
        _ => panic!("5xx past the budget is Error::RetryBudgetExhausted"),
    }
}

/// A fact the local simulation could not have told anyone, because it
/// answered every request from a single scripted entry: a 401 does not
/// become `AuthLost` on its own. bifrost-net forces a token refresh and
/// reissues the request on a budget SEPARATE from `max_attempts`, so
/// the caller sees `AuthLost` only when the second attempt is also
/// rejected - and a Graph path that meets a transient 401 recovers
/// without ever surfacing an error.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_401_is_retried_after_a_forced_refresh_before_it_becomes_auth_lost() {
    use reqwest::StatusCode;

    let recovered = outcome_for([
        ScriptedRestResponse::empty(StatusCode::UNAUTHORIZED),
        ScriptedRestResponse::json(StatusCode::OK, serde_json::json!({"ok": true})),
    ])
    .await
    .expect("the refreshed retry succeeds");
    assert_eq!(recovered.status, StatusCode::OK);

    match outcome_for([
        ScriptedRestResponse::empty(StatusCode::UNAUTHORIZED),
        ScriptedRestResponse::empty(StatusCode::UNAUTHORIZED),
    ])
    .await
    .as_ref()
    .map_err(GraphError::terminal)
    {
        Err(GraphError::Net(error)) => {
            let bifrost_net::Error::AuthLost {
                transmission_state,
                final_response: Some(_),
                ..
            } = error.terminal()
            else {
                panic!("a 401 surviving forced refresh retains AuthLost: {error:?}");
            };
            assert_eq!(*transmission_state, Some(TransmissionState::Acknowledged));
        }
        _ => panic!("a 401 surviving the forced refresh is Error::AuthLost"),
    }
}

/// What no Graph-local seam could reach, and what graph-T1 was filed
/// for: the retry loop runs BELOW this crate's funnel, so a seam that
/// answered at the funnel could pin which outcome a status produced
/// but never how many attempts it cost. Scripting at the wire makes
/// the attempt count observable - one funnel call, two wire requests,
/// and a transient 503 the caller never sees.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_transient_5xx_is_retried_below_the_graph_funnel() {
    use reqwest::StatusCode;

    let client = GraphClient::new("token");
    client.script_rest_with_retries([
        ScriptedRestResponse::empty(StatusCode::SERVICE_UNAVAILABLE)
            .with_header("Retry-After", "0"),
        ScriptedRestResponse::json(StatusCode::OK, serde_json::json!({"ok": true})),
    ]);

    let url = client.api_url("/me").expect("api url");
    let response = client
        .execute_wire(
            Resource::Outlook,
            &url,
            reqwest::Method::GET,
            None,
            RequestOptions::default(),
            None,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .expect("the retried 503 succeeds on the second attempt");

    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        client.wire_attempts(),
        2,
        "the transport made two wire attempts"
    );
    assert_eq!(
        client.take_rest_requests().len(),
        1,
        "the retry is invisible at the Graph funnel - it issued one request"
    );
}

/// A script that runs out must fail the test at the request that
/// exceeded it. Falling through would put a real socket behind an
/// unexpected request and leave it out of the recorded list, so a test
/// asserting "exactly N requests" could not see the N+1th.
///
/// The panic now comes from bifrost-net's dispatcher rather than a
/// Graph-local queue, which is the point of the consolidation: the
/// guarantee is enforced once, for every crate riding the transport.
#[tokio::test]
#[should_panic(expected = "scripted dispatch exhausted")]
async fn an_exhausted_script_fails_loudly_instead_of_reaching_the_network() {
    let client = GraphClient::new("token");
    client.script_rest([ScriptedRestResponse::json(
        reqwest::StatusCode::OK,
        serde_json::json!({}),
    )]);
    let _ = client.get_profile().await;
    let _ = client.get_profile().await;
}

/// A mailbox 429 holds the next request to that mailbox for the server's
/// stated wait: a short one is slept (the caller sees a delay, not an
/// error), and nothing reaches the wire before it ends.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_mailbox_429_holds_a_sibling_request_through_a_short_wait() {
    use reqwest::StatusCode;
    let client = GraphClient::new("token");
    client.script_rest([
        ScriptedRestResponse::empty(StatusCode::TOO_MANY_REQUESTS).with_header("Retry-After", "3"),
        ScriptedRestResponse::json(StatusCode::OK, serde_json::json!({"ok": true})),
    ]);
    let url = client.api_url("/me/messages").expect("url");
    let throttled = client
        .get::<serde_json::Value>(Resource::Outlook, &url)
        .await;
    assert!(
        throttled.is_err(),
        "a disabled retry policy returns the 429"
    );
    let start = tokio::time::Instant::now();
    let mut sibling = Box::pin(client.get::<serde_json::Value>(Resource::Outlook, &url));
    drive_pending(sibling.as_mut()).await;
    assert_eq!(client.wire_attempts(), 1, "held inside the server's wait");
    sibling.await.expect("dispatched once the hold ended");
    assert!(start.elapsed() >= std::time::Duration::from_secs(3));
    assert_eq!(client.wire_attempts(), 2);
}

/// A long hold refuses the sibling locally, with no wire attempt, stamped
/// with the mailbox that holds it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_long_mailbox_hold_refuses_a_sibling_without_dispatch() {
    use reqwest::StatusCode;
    let client = GraphClient::new("token");
    client
        .script_rest([ScriptedRestResponse::empty(StatusCode::TOO_MANY_REQUESTS)
            .with_header("Retry-After", "60")]);
    let url = client.api_url("/me/messages").expect("url");
    let _ = client
        .get::<serde_json::Value>(Resource::Outlook, &url)
        .await;
    match client
        .get::<serde_json::Value>(Resource::Outlook, &url)
        .await
    {
        Err(GraphError::MailboxContext { budget, source }) => {
            assert_eq!(budget, client.mailbox_budget());
            assert!(matches!(
                *source,
                GraphError::Net(bifrost_net::Error::LocalHold { .. })
            ));
        }
        other => panic!("a held sibling is refused locally: {:?}", other.err()),
    }
    assert_eq!(client.wire_attempts(), 1);
}

/// A 429 answering one leg of a `$batch` holds that leg's mailbox, and only
/// that mailbox: the batch transport publishes it, not the lane that later
/// classifies the item.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_batch_item_429_holds_only_its_own_mailbox() {
    use reqwest::StatusCode;
    let primary = GraphClient::new("token");
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    // One envelope per mailbox; each answers its own leg, and the primary's
    // envelope also claims the shared leg's id, which must be ignored.
    primary.script_rest([
        ScriptedRestResponse::json(
            StatusCode::OK,
            serde_json::json!({"responses": [
                {"id": "1", "status": 429, "headers": {"Retry-After": "60"}},
                {"id": "0", "status": 200, "body": {}},
            ]}),
        ),
        ScriptedRestResponse::json(
            StatusCode::OK,
            serde_json::json!({"responses": [
                {"id": "1", "status": 429, "headers": {"Retry-After": "60"}},
            ]}),
        ),
    ]);
    let request = crate::types::BatchRequest {
        requests: ["/me/messages/a", "/users/shared%40contoso.com/messages/b"]
            .into_iter()
            .enumerate()
            .map(|(index, url)| crate::types::BatchRequestItem {
                id: index.to_string(),
                method: "GET".into(),
                url: url.into(),
                body: None,
                headers: None,
            })
            .collect(),
    };
    let partitions =
        crate::account::batch::submit_all(&primary, &[primary.clone(), shared.clone()], &request)
            .await;
    assert_eq!(partitions.len(), 2, "one envelope per mailbox");
    assert!(partitions.iter().all(|partition| partition.result.is_ok()));
    let held = |client: &GraphClient| {
        primary
            .mailbox_hold(&client.mailbox_budget())
            .expect("attached")
            .current()
    };
    assert!(
        held(&shared).is_some(),
        "the throttled leg's mailbox is held"
    );
    assert!(held(&primary).is_none(), "the healthy leg's mailbox is not");
}

/// Background work narrows a `$batch` envelope to one under the mailbox's
/// concurrency, so its claim fits under net's Interactive reserve; a
/// request a user is waiting for keeps the full envelope.
#[tokio::test]
async fn background_batches_leave_the_interactive_slot_free() {
    use crate::account::batch::{BACKGROUND_WIDTH, LIMIT, width};
    use bifrost_types::WorkClass;
    assert_eq!(width(LIMIT), LIMIT);
    assert_eq!(width(2), 2);
    for class in [WorkClass::Live, WorkClass::Backfill] {
        let narrowed = class.scope(async { width(LIMIT) }).await;
        assert_eq!(narrowed, BACKGROUND_WIDTH);
        assert!(narrowed < MAILBOX_CONCURRENCY);
    }
}

/// Record a long hold on `client`'s mailbox.
fn hold_mailbox(client: &GraphClient, seconds: u64) {
    let now = tokio::time::Instant::now();
    client
        .mailbox_hold(&client.mailbox_budget())
        .expect("attached")
        .record(
            bifrost_net::HoldDeadline::from_instant(
                now + std::time::Duration::from_secs(seconds),
                std::time::SystemTime::now(),
                now,
            ),
            bifrost_net::HoldKind::RateLimited,
        );
}

/// A chunk mixing mailboxes, one of them under a long hold, sends the
/// healthy mailbox's legs and refuses only the held mailbox's partition,
/// locally and proven unsent.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_held_mailbox_withholds_only_its_own_partition() {
    use reqwest::StatusCode;
    let primary = GraphClient::new("token");
    let shared = primary.for_shared_mailbox("shared@contoso.com");
    primary.script_rest([ScriptedRestResponse::json(
        StatusCode::OK,
        serde_json::json!({"responses": [{"id": "0", "status": 200, "body": {}}]}),
    )]);
    hold_mailbox(&shared, 60);
    let request = crate::types::BatchRequest {
        requests: ["/me/messages/a", "/users/shared%40contoso.com/messages/b"]
            .into_iter()
            .enumerate()
            .map(|(index, url)| crate::types::BatchRequestItem {
                id: index.to_string(),
                method: "GET".into(),
                url: url.into(),
                body: None,
                headers: None,
            })
            .collect(),
    };
    let partitions =
        crate::account::batch::submit_all(&primary, &[primary.clone(), shared.clone()], &request)
            .await;
    assert_eq!(
        primary.wire_attempts(),
        1,
        "only the healthy mailbox dispatched"
    );
    let [healthy, held] = partitions.as_slice() else {
        panic!("one partition per mailbox");
    };
    assert_eq!(healthy.legs, [0]);
    assert_eq!(healthy.result.as_ref().expect("answered").len(), 1);
    assert_eq!(held.legs, [1]);
    assert_eq!(held.budget, shared.mailbox_budget());
    let error = held.result.as_ref().expect_err("refused");
    assert!(crate::account::batch::is_local_hold(error), "{error:?}");
}

/// A download 429 holds its mailbox for the server's wait, and a later
/// download to that mailbox is refused locally with no wire attempt.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_download_publishes_and_honours_the_mailbox_hold() {
    let client = GraphClient::new("token");
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("Retry-After", "60".parse().expect("header"));
    client.script_wire(
        [bifrost_net::test_support::Canned::Response {
            status: reqwest::StatusCode::TOO_MANY_REQUESTS,
            headers,
            body: Bytes::new(),
        }],
        bifrost_net::RetryPolicy::disabled(),
    );
    let url = client.api_url("/me/messages/m/$value").expect("url");
    assert!(
        client
            .download_stream(Resource::Outlook, &url, None)
            .await
            .is_err()
    );
    assert!(
        client
            .mailbox_hold(&client.mailbox_budget())
            .expect("attached")
            .current()
            .is_some(),
        "the download 429 published the hold"
    );
    match client.download_stream(Resource::Outlook, &url, None).await {
        Err(GraphError::MailboxContext { budget, source }) => {
            assert_eq!(budget, client.mailbox_budget());
            assert!(matches!(
                *source,
                GraphError::Net(bifrost_net::Error::LocalHold { .. })
            ));
        }
        Err(other) => panic!("a held download is refused locally: {other:?}"),
        Ok(_) => panic!("a held download is refused locally"),
    }
    assert_eq!(client.wire_attempts(), 1);
}
