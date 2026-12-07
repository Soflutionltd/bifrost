use super::*;
use bifrost_net::test_support::{Canned, ScriptedDispatch, canned};
fn fixture() -> (EwsClient, std::sync::Arc<ScriptedDispatch>) {
    let script = ScriptedDispatch::new([
        Canned::Error(bifrost_net::Error::Network {
            message: "lost".into(),
            transmission_state: bifrost_types::TransmissionState::InFlight,
            source: None,
        }),
        canned(reqwest::StatusCode::OK, b"<root/>"),
    ]);
    let mut policy = bifrost_net::RetryPolicy::default();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::ZERO;
    policy.max_backoff = Duration::ZERO;
    let net = bifrost_net::test_support::scripted_account(
        &script,
        bifrost_net::NetConfig::default(),
        vec![],
        std::sync::Arc::new(bifrost_net::StaticTokenSource::new("token", None)),
        policy,
    );
    let client = crate::client::GraphClient::new("graph-token").with_outlook_source(
        std::sync::Arc::new(bifrost_net::StaticTokenSource::new("token", None)),
    );
    (
        EwsClient::new(net, client.ews_url(), client.outlook_auth()),
        script,
    )
}
#[tokio::test]
async fn ews_subscribe_is_not_replayed_and_reads_are() {
    let (client, script) = fixture();
    assert!(subscribe(&client, &[]).await.is_err());
    assert_eq!(script.requests().len(), 1);
    assert_eq!(
        script.requests()[0]
            .headers
            .get(reqwest::header::AUTHORIZATION)
            .expect("Exchange bearer"),
        "Bearer token",
    );
    let (client, script) = fixture();
    // The minimal XML can be rejected by the parser; the two wire attempts
    // pin the policy before parsing the response.
    let _ = client.find_folder("inbox", &EwsHeaders::default()).await;
    assert_eq!(script.requests().len(), 2);
}
fn answering(bodies: Vec<Vec<u8>>) -> (EwsClient, std::sync::Arc<ScriptedDispatch>) {
    let script = ScriptedDispatch::new(bodies.into_iter().map(|body| Canned::Response {
        status: reqwest::StatusCode::OK,
        headers: reqwest::header::HeaderMap::new(),
        body: bytes::Bytes::from(body),
    }));
    let net = bifrost_net::test_support::scripted_account(
        &script,
        bifrost_net::NetConfig::default(),
        vec![],
        std::sync::Arc::new(bifrost_net::StaticTokenSource::new("token", None)),
        bifrost_net::RetryPolicy::disabled(),
    );
    let client = crate::client::GraphClient::new("graph-token").with_outlook_source(
        std::sync::Arc::new(bifrost_net::StaticTokenSource::new("token", None)),
    );
    (
        EwsClient::new(net, client.ews_url(), client.outlook_auth()),
        script,
    )
}

/// Through the production client: an answer the executor's general scans
/// would have refused whole (an error result beside the success that names
/// the subscription; a valid answer followed by a byte that is not UTF-8)
/// still hands back the id for release.
#[tokio::test]
async fn a_rejected_subscribe_answer_still_names_its_subscription() {
    let mixed = br#"<s:Envelope xmlns:s="s" xmlns:m="m"><s:Body><m:SubscribeResponse><m:ResponseMessages><m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:SubscriptionId>live</m:SubscriptionId></m:SubscribeResponseMessage><m:SubscribeResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorServerBusy</m:ResponseCode></m:SubscribeResponseMessage></m:ResponseMessages></m:SubscribeResponse></s:Body></s:Envelope>"#.to_vec();
    let mut corrupt = br#"<s:Envelope xmlns:s="s" xmlns:m="m"><s:Body><m:SubscribeResponse><m:ResponseMessages><m:SubscribeResponseMessage ResponseClass="Success"><m:SubscriptionId>kept</m:SubscriptionId></m:SubscribeResponseMessage></m:ResponseMessages></m:SubscribeResponse></s:Body>"#.to_vec();
    corrupt.push(0xFF);
    corrupt.extend_from_slice(b"</s:Envelope>");
    for (body, id) in [(mixed, "live"), (corrupt, "kept")] {
        let (client, script) = answering(vec![body]);
        let Err(failure) = subscribe(&client, &[]).await else {
            panic!("the answer is refused");
        };
        assert_eq!(failure.ids, [id]);
        assert_eq!(script.requests().len(), 1);
    }
}

#[tokio::test]
async fn ews_streaming_request_is_not_replayed_by_net() {
    let (client, script) = fixture();
    assert!(
        client
            .execute_streaming("<GetStreamingEvents/>", &EwsHeaders::default())
            .await
            .is_err()
    );
    assert_eq!(script.requests().len(), 1);
    assert_eq!(
        script.requests()[0]
            .headers
            .get(reqwest::header::AUTHORIZATION)
            .expect("Exchange bearer"),
        "Bearer token",
    );
}
