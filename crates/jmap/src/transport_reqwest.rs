use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use bifrost_net::{
    AccountId, AccountNet, AccountSpec, ConcurrencyLimit, FollowRedirects, Net, Priority,
    RedirectPolicy,
};
use bytes::Bytes;
use reqwest::header;

use crate::client::Authorization;
use crate::core::transport::TransportError;
use futures::Stream;

// The transport only issues these two verbs; unsupported verbs cannot enter
// the request pipeline as runtime invariant errors.
#[derive(Clone, Copy)]
enum HttpMethod {
    Get,
    Post,
}

/// Default HTTP transport implementation using `bifrost-net`.
///
/// Routes through the shared HTTP pipeline for retry, metering, and
/// token handling.
pub(crate) struct ReqwestTransport {
    net: AccountNet,
    headers: header::HeaderMap,
    authorization: Authorization,
    timeout: Duration,
    /// The session's `maxConcurrentRequests`, applied to API requests
    /// only. `None` until the first session is installed; the session GET
    /// that precedes it is not an API request.
    api_limit: std::sync::Mutex<Option<ConcurrencyLimit>>,
    /// The session's `maxConcurrentUpload`, applied to upload requests
    /// only. `None` until the first session is installed.
    upload_limit: std::sync::Mutex<Option<ConcurrencyLimit>>,
    /// The scripted server beneath a test transport, so a test holding only
    /// the client can read what reached the wire.
    #[cfg(test)]
    pub(crate) script: Option<Arc<bifrost_net::test_support::ScriptedDispatch>>,
}

impl ReqwestTransport {
    #[cfg(feature = "websockets")]
    pub(crate) fn ws_authorization(&self) -> &Authorization {
        // The transport is the credential owner for HTTP, SSE and WebSocket.
        // Custom client construction must never fabricate a second credential.
        &self.authorization
    }

    async fn authorize(
        &self,
        mut request: bifrost_net::RequestBuilder,
    ) -> Result<bifrost_net::RequestBuilder, TransportError> {
        for (name, value) in &self.headers {
            let value = value.to_str().map_err(|e| {
                TransportError::invariant_with_source(
                    format!("Invalid default header value for {name}"),
                    e,
                )
            })?;
            request = request.header(name.as_str(), value);
        }
        if self.authorization.uses_bearer_pipeline() {
            // AccountNet injects the bearer token from the shared
            // token source on every request attempt.
        } else {
            let value = self
                .authorization
                .header_value()
                .await
                .map_err(TransportError::from_net)?;
            request = request
                .without_bearer_auth()
                .header(header::AUTHORIZATION.as_str(), &value);
        }
        Ok(request)
    }

    // Production builds the transport through `new_with_net_and_retry` from
    // `Client`; these two shorter doors exist for the transport's own tests.
    #[cfg(test)]
    pub(crate) fn new(
        headers: header::HeaderMap,
        authorization: Authorization,
        account_id: AccountId,
        timeout: Duration,
        accept_invalid_certs: bool,
        trusted_hosts: Arc<HashSet<String>>,
    ) -> Result<Self, TransportError> {
        Self::new_with_net(
            headers,
            authorization,
            account_id,
            timeout,
            accept_invalid_certs,
            trusted_hosts,
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn new_with_net(
        headers: header::HeaderMap,
        authorization: Authorization,
        account_id: AccountId,
        timeout: Duration,
        accept_invalid_certs: bool,
        trusted_hosts: Arc<HashSet<String>>,
        injected_net: Option<Net>,
    ) -> Result<Self, TransportError> {
        Self::new_with_net_and_retry(
            headers,
            authorization,
            account_id,
            timeout,
            accept_invalid_certs,
            trusted_hosts,
            injected_net,
            None,
        )
    }

    /// The transport over the injected `Net` (or the process net when
    /// `None`), overriding the account's default retry policy when `default_retry` is set. Only tests set it, so a scripted
    /// failure surfaces once instead of being retried with backoff.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_net_and_retry(
        headers: header::HeaderMap,
        authorization: Authorization,
        account_id: AccountId,
        timeout: Duration,
        accept_invalid_certs: bool,
        trusted_hosts: Arc<HashSet<String>>,
        injected_net: Option<Net>,
        default_retry: Option<bifrost_net::RetryPolicy>,
    ) -> Result<Self, TransportError> {
        let redirect_policy = redirect_policy_from_trusted_hosts(&trusted_hosts);
        // No `trusted_origins`, deliberately and permanently, unlike Graph and
        // Google. Every door here is handed either a discovery URL derived from
        // the configured factory URL or a URL built from the SessionState
        // snapshot its caller holds; that provenance is the admission rule.
        // An account-wide origin set was refused in every form: templates may
        // put a variable in the host, so no finite set describes them, and a
        // set replaced per session would refuse outstanding requests built on
        // an earlier snapshot. A destination newtype was declined too, as it
        // would only guard prospective callers. reference/jmap.md "Which URLs
        // may carry the credential" carries the full reasoning; revisit only
        // if a feature fetches an arbitrary resource URL with the credential.
        let mut spec = AccountSpec::new(authorization.optional_account_token_source());
        if let Some(policy) = default_retry {
            spec.default_retry = policy;
        }
        spec.execution_timeout = Some(timeout);
        spec.user_agent = concat!("bifrost-jmap/", env!("CARGO_PKG_VERSION")).to_string();
        spec.follow_redirects = FollowRedirects::Enabled(redirect_policy);
        // TLS trust belongs to the Net's reqwest client, not AccountSpec.
        // Without an injected Net, choose the process-shared client matching
        // the factory's TLS setting. With one, the supplied Net owns HTTP
        // trust and process coordination, including WebSocket routing and TLS.
        let net = injected_net
            .unwrap_or_else(|| Net::shared_for_tls(accept_invalid_certs))
            .attach_account(account_id, spec);

        Ok(Self {
            net,
            headers,
            authorization,
            timeout,
            api_limit: std::sync::Mutex::new(None),
            upload_limit: std::sync::Mutex::new(None),
            #[cfg(test)]
            script: None,
        })
    }

    #[cfg(feature = "websockets")]
    pub(crate) fn websocket_net(&self) -> &AccountNet {
        &self.net
    }

    fn api_limit(&self) -> Option<ConcurrencyLimit> {
        self.api_limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn upload_limit(&self) -> Option<ConcurrencyLimit> {
        self.upload_limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_priority(&self, priority: Priority) {
        self.net.set_priority(priority);
    }

    #[cfg(feature = "websockets")]
    pub(crate) fn bandwidth_budget(&self) -> bifrost_net::BandwidthBudget {
        self.net.bandwidth_budget().clone()
    }

    #[cfg(feature = "websockets")]
    pub(crate) fn websocket_meter(&self) -> bifrost_net::MeterSinkHandle {
        self.net.meter().sink_handle()
    }

    // `bifrost-types` is an optional dependency pulled in by `sync`, the only
    // caller of this method.
    #[cfg(feature = "sync")]
    pub(crate) fn set_bandwidth_cap(&self, bps: Option<bifrost_types::BandwidthCap>) {
        self.net.set_bandwidth_cap(bps);
    }

    async fn send(
        &self,
        method: HttpMethod,
        url: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
        total_timeout: Option<Duration>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<Bytes, TransportError> {
        Ok(self
            .send_measured(method, url, body, content_type, total_timeout, None, replay)
            .await?
            .0)
    }

    /// `send`, also reporting bifrost-net's request-local inbound byte
    /// count. That count is the real inbound total for the whole
    /// request - retry drains, 401 recovery bodies and followed
    /// redirects included - which the decoded body length cannot see.
    #[allow(clippy::too_many_arguments)]
    async fn send_measured(
        &self,
        method: HttpMethod,
        url: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
        total_timeout: Option<Duration>,
        limit: Option<ConcurrencyLimit>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<(Bytes, u64), TransportError> {
        let response = self
            .send_once(
                method,
                url,
                body,
                content_type,
                total_timeout,
                limit,
                replay,
            )
            .await?;
        let bytes_in = response.bytes_in();
        Ok((
            Self::handle_response(response.status, response.body)?,
            bytes_in,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_request(
        &self,
        method: HttpMethod,
        url: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
        total_timeout: Option<Duration>,
        limit: Option<ConcurrencyLimit>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<bifrost_net::RequestBuilder, TransportError> {
        // The bytes are opaque here, so the caller supplies the replay policy:
        // `Client::send_request` derives it from the typed batch before
        // serialization (`Idempotent` only when every call is a read), uploads
        // pass `Never`, and GETs pass `Idempotent`.
        let mut request = match method {
            HttpMethod::Get => self.net.get(url),
            HttpMethod::Post => self.net.post(url),
        };
        // Bulk blob doors pass `None`: they may be deliberately paced by a
        // bandwidth cap, so net's response-header and body-inactivity bounds
        // are the useful limits while an absolute transfer deadline is not.
        request = match total_timeout {
            Some(timeout) => request.timeout(timeout),
            None => request.without_timeout(),
        };
        request = self.authorize(request).await?;
        if let Some(ct) = content_type {
            request = request.header(header::CONTENT_TYPE.as_str(), ct);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        if let Some(limit) = limit {
            request = request.concurrency_limit(limit);
        }
        Ok(request.replay(replay))
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_once(
        &self,
        method: HttpMethod,
        url: &str,
        body: Option<Bytes>,
        content_type: Option<&str>,
        total_timeout: Option<Duration>,
        limit: Option<ConcurrencyLimit>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<bifrost_net::Response, TransportError> {
        self.build_request(
            method,
            url,
            body,
            content_type,
            total_timeout,
            limit,
            replay,
        )
        .await?
        .send()
        .await
        .map_err(transport_error_from_net)
    }

    fn handle_response(
        status: reqwest::StatusCode,
        body: bytes::Bytes,
    ) -> Result<bytes::Bytes, TransportError> {
        if status.is_success() {
            Ok(body)
        } else {
            // Only a passed-through 3xx reaches here: bifrost-net turns
            // every 4xx/5xx into a typed `Error` before `send` returns,
            // so `Ok(response)` with a non-2xx status means a 304 / 305 /
            // 306 or a `Location`-less redirect. Such a body is normally
            // empty, but the redirect loop hands the real body up rather
            // than discarding it, so a `Location`-less redirect carrying
            // an explanatory document arrives here intact and is
            // preserved on the error.
            Err(TransportError::with_body(status, body))
        }
    }
}

impl ReqwestTransport {
    /// Unmeasured shorthand for tests; production reads the byte count.
    #[cfg(test)]
    pub(crate) async fn api_request(
        &self,
        url: &str,
        body: Vec<u8>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<bytes::Bytes, TransportError> {
        Ok(self.api_request_measured(url, body, replay).await?.0)
    }

    pub(crate) async fn api_request_measured(
        &self,
        url: &str,
        body: Vec<u8>,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<(bytes::Bytes, u64), TransportError> {
        self.send_measured(
            HttpMethod::Post,
            url,
            Some(Bytes::from(body)),
            Some("application/json"),
            Some(self.timeout),
            self.api_limit(),
            replay,
        )
        .await
    }

    pub(crate) fn set_api_concurrency(&self, max_concurrent_requests: usize) {
        let mut slot = self
            .api_limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match slot.as_ref() {
            // Resized in place, so requests already holding a slot keep
            // counting against the new bound.
            Some(existing) => existing.set_limit(max_concurrent_requests),
            None => *slot = Some(ConcurrencyLimit::new(max_concurrent_requests)),
        }
    }

    pub(crate) fn set_upload_concurrency(&self, max_concurrent_upload: usize) {
        let mut slot = self
            .upload_limit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match slot.as_ref() {
            // Resized in place, so uploads already holding a slot keep
            // counting against the new bound.
            Some(existing) => existing.set_limit(max_concurrent_upload),
            None => *slot = Some(ConcurrencyLimit::new(max_concurrent_upload)),
        }
    }

    pub(crate) async fn upload(
        &self,
        url: &str,
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<bytes::Bytes, TransportError> {
        Ok(self
            .send_measured(
                HttpMethod::Post,
                url,
                Some(Bytes::from(body)),
                content_type,
                None,
                self.upload_limit(),
                bifrost_net::ReplayPolicy::Never,
            )
            .await?
            .0)
    }

    /// Unmeasured shorthand for tests; production reads the byte count.
    #[cfg(test)]
    pub(crate) async fn download(&self, url: &str) -> Result<bytes::Bytes, TransportError> {
        Ok(self.download_measured(url).await?.0)
    }

    pub(crate) async fn download_measured(
        &self,
        url: &str,
    ) -> Result<(bytes::Bytes, u64), TransportError> {
        use futures::StreamExt;
        let download = self
            .download_stream(url, crate::blob::download::DEFAULT_MAX_BLOB_SIZE)
            .await?;
        let mut stream = download.body;
        let mut body = bytes::BytesMut::new();
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk?);
        }
        Ok((body.freeze(), download.bytes_in.bytes_in()))
    }

    pub(crate) async fn get_session(&self, url: &str) -> Result<bytes::Bytes, TransportError> {
        self.send(
            HttpMethod::Get,
            url,
            None,
            None,
            Some(self.timeout),
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
    }
}

impl ReqwestTransport {
    pub(crate) async fn download_stream(
        &self,
        url: &str,
        max_bytes: u64,
    ) -> Result<crate::blob::download::BlobDownload, TransportError> {
        // Use the streaming request door rather than AccountNet::download_stream:
        // blobs need the JMAP default headers, Basic auth support, and no total
        // deadline. Both doors use net's retry, metering and inactivity bounds.
        let response = self
            .build_request(
                HttpMethod::Get,
                url,
                None,
                None,
                None,
                None,
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await?
            .send_streaming()
            .await
            .map_err(transport_error_from_net)?;
        if !response.status().is_success() {
            // A blob requires a successful response, even when HTTP permits
            // passing this status through to a caller that understands it.
            let body = passthrough_excerpt(response.body).await;
            return Err(TransportError::from_net(
                bifrost_net::Error::UnexpectedResponse {
                    response: bifrost_net::error::FinalResponse {
                        status: response.status,
                        headers: response.headers,
                        body,
                        retry_after: response.retry_after,
                    },
                },
            ));
        }
        Ok(crate::blob::download::BlobDownload {
            bytes_in: response.bytes_in,
            body: crate::blob::download::bounded_stream(response.body, max_bytes),
        })
    }
}

// Collect one byte beyond the cap to distinguish exact-size EOF from truncation;
// the overflow path adds the shared truncation marker. Read failure appends its
// own marker and is not evidence that the cap was reached.
async fn passthrough_excerpt<S, E>(mut stream: S) -> Bytes
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
{
    use futures::StreamExt;
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => {
                let remaining = (bifrost_net::STATUS_BODY_CAP + 1).saturating_sub(body.len());
                body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if body.len() > bifrost_net::STATUS_BODY_CAP {
                    return bifrost_net::error::cap_status_body(Bytes::from(body));
                }
            }
            Err(_) => {
                body.extend_from_slice(b" ... (body read failed)");
                return Bytes::from(body);
            }
        }
    }
    Bytes::from(body)
}

impl ReqwestTransport {
    pub(crate) async fn open_sse(
        &self,
        url: &str,
        last_event_id: Option<&str>,
    ) -> Result<ReqwestByteStream, TransportError> {
        let mut request = self
            .net
            .get(url)
            .replay(bifrost_net::ReplayPolicy::Idempotent)
            .header(header::ACCEPT.as_str(), "text/event-stream")
            .without_timeout();
        request = self.authorize(request).await?;
        if let Some(id) = last_event_id {
            request = request.header("Last-Event-ID", id);
        }
        let response = request
            .send_streaming()
            .await
            .map_err(transport_error_from_net)?;

        if response.status().is_success() {
            return Ok(ReqwestByteStream {
                inner: response.body,
            });
        }

        // `send_streaming` already turns every 4xx/5xx into a typed
        // bifrost-net error, so the only non-2xx response it can hand
        // us is a passed-through redirect (304/305/306, or a
        // `Location`-less 3xx). Preserve its status and headers through
        // the same typed error boundary instead of discarding them
        // behind a generic network error. The redirect loop hands the
        // real body up rather than substituting an empty stream - a
        // `Location`-less 3xx can carry an explanatory document - so
        // drain a bounded prefix of it into the error the same way the
        // buffered path preserves it. The read is bounded by the
        // account's body inactivity timeout and by the cap below, so a
        // hostile or stalled body cannot hang or bloat the failure
        // path.
        let body = passthrough_excerpt(response.body).await;
        Err(TransportError::from_net(
            bifrost_net::Error::UnexpectedResponse {
                response: bifrost_net::error::FinalResponse {
                    status: response.status,
                    body,
                    headers: response.headers,
                    retry_after: response.retry_after,
                },
            },
        ))
    }
}

/// Adapter that converts reqwest's `Bytes` stream into `Vec<u8>` chunks.
///
/// Constructed only by `open_sse`, which the Account impl does not
/// currently drive: EventSource is built and tested as the RFC 8620
/// mandatory push channel ahead of being wired as the sync-layer fallback.
#[allow(dead_code)]
pub(crate) struct ReqwestByteStream {
    inner: bifrost_net::ByteStream,
}

impl Stream for ReqwestByteStream {
    type Item = Result<Vec<u8>, TransportError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx).map(|opt| {
            opt.map(|result| {
                result
                    .map(|bytes| bytes.to_vec())
                    .map_err(transport_error_from_net)
            })
        })
    }
}

impl Unpin for ReqwestByteStream {}

fn transport_error_from_net(error: bifrost_net::Error) -> TransportError {
    // Preserve the original net error so the JMAP conversion boundary
    // can classify it through bifrost_net::into_account_error_with_throttle_scope
    // with JMAP's explicit account throttle scope. `TransportError::from_net`
    // also lifts the response body out of whichever variant carries it (`Status`
    // directly, `RateLimited` / `RetryBudgetExhausted` from the
    // preserved final response) so ProblemDetails parsing still works
    // for the statuses the retry loop consumed.
    TransportError::from_net(error)
}

fn redirect_policy_from_trusted_hosts(trusted_hosts: &HashSet<String>) -> RedirectPolicy {
    // Redirect trust is not initial credential admission. Session discovery can
    // name API, upload and download origins independently of this host list.
    // Do not turn same_origin into an account-wide credential restriction:
    // enterprise servers rely on those authenticated session endpoints.
    let mut policy = RedirectPolicy::with_hops(5);
    if trusted_hosts.is_empty() {
        policy = policy.same_origin();
    } else {
        for host in trusted_hosts {
            policy = policy.trust_host(host);
        }
    }
    policy
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Credentials;
    use bifrost_net::StaticTokenSource;
    use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_net};

    #[tokio::test]
    async fn basic_auth_attaches_without_a_bearer_token_source() {
        let net = Net::new(bifrost_net::NetConfig::default()).expect("test net builds");
        let transport = ReqwestTransport::new_with_net(
            header::HeaderMap::new(),
            Authorization::from_credentials_for_test(Credentials::basic("user", "password")),
            AccountId("basic-without-token-source".to_owned()),
            Duration::from_secs(30),
            false,
            Arc::new(HashSet::new()),
            Some(net),
        )
        .expect("Basic transport builds");

        assert!(transport.net.bearer().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn blobs_bypass_json_buffer_limit_and_keep_streaming_and_buffered_doors() {
        use futures::StreamExt;
        let script = ScriptedDispatch::new((0..3).map(|_| Canned::Stream {
            status: reqwest::StatusCode::OK,
            headers: header::HeaderMap::new(),
            chunks: vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")],
        }));
        let mut transport = scripted_transport(&script);
        let mut spec = AccountSpec::new(None);
        spec.max_buffered_response = Some(1);
        transport.net = scripted_net(&script, bifrost_net::NetConfig::default())
            .attach_account(AccountId("small-json-limit".to_owned()), spec);

        let download = transport
            .download_stream("https://jmap.test/blob", 4)
            .await
            .unwrap();
        let mut stream = download.body;
        assert_eq!(stream.next().await.unwrap().unwrap(), b"ab"[..]);
        assert_eq!(stream.next().await.unwrap().unwrap(), b"cd"[..]);
        assert!(stream.next().await.is_none());
        assert_eq!(download.bytes_in.bytes_in(), 4);
        assert_eq!(
            transport.download("https://jmap.test/blob").await.unwrap(),
            b"abcd"[..]
        );
        let (body, count) = transport
            .download_measured("https://jmap.test/blob")
            .await
            .unwrap();
        assert_eq!(body, b"abcd"[..]);
        assert_eq!(count, 4);
        assert!(
            script
                .requests()
                .iter()
                .all(|request| request.timeout.is_none())
        );
    }

    #[test]
    fn independently_built_transports_share_the_process_net() {
        let first = ReqwestTransport::new(
            header::HeaderMap::new(),
            Authorization::from_credentials_for_test(Credentials::basic("one", "secret")),
            AccountId("first".to_owned()),
            Duration::from_secs(30),
            false,
            Arc::new(HashSet::new()),
        )
        .expect("first transport builds");
        let second = ReqwestTransport::new(
            header::HeaderMap::new(),
            Authorization::from_credentials_for_test(Credentials::basic("two", "secret")),
            AccountId("second".to_owned()),
            Duration::from_secs(30),
            false,
            Arc::new(HashSet::new()),
        )
        .expect("second transport builds");

        assert!(first.net.shares_transport_with(&second.net));
    }

    #[test]
    fn injected_net_is_used_for_the_jmap_account_attachment() {
        let net = Net::new(bifrost_net::NetConfig::default()).expect("custom Net builds");
        let witness = net.attach_account(
            AccountId("injected-witness".to_owned()),
            AccountSpec::new(None),
        );
        let account_id = AccountId("jmap-injected".to_owned());
        let transport = ReqwestTransport::new_with_net(
            header::HeaderMap::new(),
            Authorization::from_credentials_for_test(Credentials::basic("user", "secret")),
            account_id.clone(),
            Duration::from_secs(30),
            false,
            Arc::new(HashSet::new()),
            Some(net),
        )
        .expect("transport builds with injected Net");

        assert_eq!(transport.net.account(), &account_id);
        assert!(transport.net.shares_transport_with(&witness));
        #[cfg(feature = "websockets")]
        assert!(transport.websocket_net().shares_transport_with(&witness));
    }

    fn scripted_transport(script: &Arc<ScriptedDispatch>) -> ReqwestTransport {
        ReqwestTransport::scripted_with_retry(script, bifrost_net::RetryPolicy::default())
    }

    /// The session's `maxConcurrentRequests` bounds API requests across
    /// every caller of the transport, and only API requests: RFC 8620 gives
    /// uploads and downloads limits of their own. The dispatcher yields
    /// before answering, so an ungated burst is genuinely concurrent.
    #[tokio::test]
    async fn session_limits_gate_api_and_upload_requests_separately() {
        let ok = || bifrost_net::test_support::canned(reqwest::StatusCode::OK, b"{}");

        let api_script = ScriptedDispatch::yielding((0..4).map(|_| ok()));
        let api = scripted_transport(&api_script);
        api.set_api_concurrency(2);
        let calls = (0..4).map(|_| {
            api.api_request(
                "https://jmap.test/api",
                b"{}".to_vec(),
                bifrost_net::ReplayPolicy::Never,
            )
        });
        for result in futures::future::join_all(calls).await {
            result.expect("api request");
        }
        assert_eq!(api_script.peak_in_flight(), 2);

        let blob_script = ScriptedDispatch::yielding((0..4).map(|_| ok()));
        let blobs = scripted_transport(&blob_script);
        blobs.set_api_concurrency(2);
        let downloads = (0..4).map(|_| blobs.download("https://jmap.test/blob"));
        for result in futures::future::join_all(downloads).await {
            result.expect("download");
        }
        assert_eq!(
            blob_script.peak_in_flight(),
            4,
            "downloads are not API requests and are not gated by the API limit"
        );

        let upload_script = ScriptedDispatch::yielding((0..4).map(|_| ok()));
        let uploads = scripted_transport(&upload_script);
        uploads.set_api_concurrency(1);
        uploads.set_upload_concurrency(2);
        let calls = (0..4).map(|_| {
            uploads.upload(
                "https://jmap.test/upload",
                b"blob".to_vec(),
                Some("application/octet-stream"),
            )
        });
        for result in futures::future::join_all(calls).await {
            result.expect("upload request");
        }
        assert_eq!(
            upload_script.peak_in_flight(),
            2,
            "uploads use maxConcurrentUpload, independent of maxConcurrentRequests"
        );
    }

    #[tokio::test]
    async fn blob_requests_disable_the_total_deadline() {
        let script = ScriptedDispatch::new(
            (0..5).map(|_| bifrost_net::test_support::canned(reqwest::StatusCode::OK, b"{}")),
        );
        let transport = scripted_transport(&script);

        transport
            .api_request(
                "https://jmap.test/api",
                b"{}".to_vec(),
                bifrost_net::ReplayPolicy::Never,
            )
            .await
            .expect("API request");
        transport
            .upload(
                "https://jmap.test/upload",
                b"blob".to_vec(),
                Some("text/plain"),
            )
            .await
            .expect("blob upload");
        transport
            .download("https://jmap.test/blob")
            .await
            .expect("blob download");
        transport
            .download_measured("https://jmap.test/measured-blob")
            .await
            .expect("measured blob download");
        transport
            .get_session("https://jmap.test/session")
            .await
            .expect("session request");

        let timeouts = script
            .requests()
            .iter()
            .map(|request| request.timeout)
            .collect::<Vec<_>>();
        assert_eq!(timeouts.len(), 5);
        let is_client_deadline = |timeout: Option<Duration>| {
            timeout.is_some_and(|remaining| {
                remaining > Duration::ZERO && remaining <= Duration::from_secs(30)
            })
        };
        assert!(
            is_client_deadline(timeouts[0]),
            "API request should keep the client's 30s deadline, got {:?}",
            timeouts[0]
        );
        assert_eq!(
            &timeouts[1..4],
            &[None, None, None],
            "blob upload and download doors should disable the total deadline"
        );
        assert!(
            is_client_deadline(timeouts[4]),
            "session request should keep the client's 30s deadline, got {:?}",
            timeouts[4]
        );
    }

    #[tokio::test]
    async fn event_source_suppresses_the_ordinary_request_deadline() {
        let script = ScriptedDispatch::new([Canned::Stream {
            status: reqwest::StatusCode::OK,
            headers: header::HeaderMap::new(),
            chunks: Vec::new(),
        }]);
        let mut spec = AccountSpec::new(Some(Arc::new(StaticTokenSource::new("token", None))));
        spec.execution_timeout = Some(Duration::from_secs(30));
        let account = scripted_net(&script, bifrost_net::NetConfig::default())
            .attach_account(AccountId("sse-timeout".to_owned()), spec);
        let transport = ReqwestTransport {
            net: account,
            headers: header::HeaderMap::new(),
            authorization: Authorization::from_credentials_for_test(Credentials::basic(
                "user", "secret",
            )),
            timeout: Duration::from_secs(30),
            api_limit: std::sync::Mutex::new(None),
            upload_limit: std::sync::Mutex::new(None),
            script: None,
        };

        transport
            .open_sse("https://push.test/events", None)
            .await
            .expect("SSE headers succeed");

        assert_eq!(script.requests()[0].timeout, None);
    }

    /// The redirect loop hands a passed-through 3xx body up rather than
    /// substituting an empty stream, and `open_sse`'s error path must
    /// preserve it: a `Location`-less 3xx can carry the provider's
    /// explanation of why the stream did not open.
    #[tokio::test]
    async fn sse_open_preserves_a_passed_through_3xx_body() {
        let mut headers = header::HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/json"),
        );
        let script = ScriptedDispatch::new([Canned::Stream {
            status: reqwest::StatusCode::PERMANENT_REDIRECT,
            headers,
            chunks: vec![bytes::Bytes::from_static(b"{\"why\":\"gone\"}")],
        }]);
        let spec = AccountSpec::new(Some(Arc::new(StaticTokenSource::new("token", None))));
        let account = scripted_net(&script, bifrost_net::NetConfig::default())
            .attach_account(AccountId("sse-3xx-body".to_owned()), spec);
        let transport = ReqwestTransport {
            net: account,
            headers: header::HeaderMap::new(),
            authorization: Authorization::from_credentials_for_test(Credentials::basic(
                "user", "secret",
            )),
            timeout: Duration::from_secs(30),
            api_limit: std::sync::Mutex::new(None),
            upload_limit: std::sync::Mutex::new(None),
            script: None,
        };

        let err = match transport.open_sse("https://push.test/events", None).await {
            Err(err) => err,
            Ok(_) => panic!("a Location-less 308 cannot open a stream"),
        };
        assert!(matches!(
            err.net(),
            Some(bifrost_net::Error::UnexpectedResponse { .. })
        ));
        assert_eq!(
            err.body.as_deref(),
            Some(&b"{\"why\":\"gone\"}"[..]),
            "the passed-through body must reach the error"
        );
    }
    #[test]
    fn passed_through_problem_body_keeps_shared_classification() {
        let error = TransportError::from_net(bifrost_net::Error::UnexpectedResponse {
            response: bifrost_net::error::FinalResponse {
                status: reqwest::StatusCode::NOT_MODIFIED,
                headers: header::HeaderMap::new(),
                body: Bytes::from_static(
                    br#"{"type":"urn:ietf:params:jmap:error:limit","status":429}"#,
                ),
                retry_after: None,
            },
        });
        assert!(matches!(
            crate::Error::from(error),
            crate::Error::Transport(_)
        ));
    }

    #[tokio::test]
    async fn passthrough_excerpt_distinguishes_eof_overflow_and_read_failure() {
        let exact = Bytes::from(vec![b'x'; bifrost_net::STATUS_BODY_CAP]);
        let eof = futures::stream::iter(vec![Ok::<_, ()>(exact.clone())]);
        assert_eq!(passthrough_excerpt(eof).await, exact);
        let overflow = futures::stream::iter(vec![
            Ok::<_, ()>(exact.clone()),
            Ok(Bytes::from_static(b"y")),
        ]);
        let mut full = exact.to_vec();
        full.push(b'y');
        assert_eq!(
            passthrough_excerpt(overflow).await,
            bifrost_net::error::cap_status_body(Bytes::from(full))
        );
        let failed = futures::stream::iter(vec![Ok(exact.clone()), Err(())]);
        let mut expected = exact.to_vec();
        expected.extend_from_slice(b" ... (body read failed)");
        assert_eq!(passthrough_excerpt(failed).await, Bytes::from(expected));
    }
}

#[cfg(test)]
impl ReqwestTransport {
    /// A Basic-auth transport over a scripted net whose account default retry
    /// policy is `policy`. Fetches no session.
    pub(crate) fn scripted_with_retry(
        script: &Arc<bifrost_net::test_support::ScriptedDispatch>,
        policy: bifrost_net::RetryPolicy,
    ) -> Self {
        let mut spec = bifrost_net::AccountSpec::new(Some(Arc::new(
            bifrost_net::StaticTokenSource::new("token", None),
        )));
        spec.default_retry = policy;
        spec.execution_timeout = Some(Duration::from_secs(45));
        let account =
            bifrost_net::test_support::scripted_net(script, bifrost_net::NetConfig::default())
                .attach_account(AccountId("api-limit".to_owned()), spec);
        ReqwestTransport {
            net: account,
            headers: header::HeaderMap::new(),
            authorization: Authorization::from_credentials_for_test(
                crate::client::Credentials::basic("user", "secret"),
            ),
            timeout: Duration::from_secs(30),
            api_limit: std::sync::Mutex::new(None),
            upload_limit: std::sync::Mutex::new(None),
            script: Some(Arc::clone(script)),
        }
    }

    /// The installed API and upload gates, shared with the transport.
    pub(crate) fn concurrency_gates(&self) -> (Option<ConcurrencyLimit>, Option<ConcurrencyLimit>) {
        (self.api_limit(), self.upload_limit())
    }

    /// The installed API and upload bounds.
    pub(crate) fn concurrency_limits(&self) -> (Option<usize>, Option<usize>) {
        let (api, upload) = self.concurrency_gates();
        (
            api.as_ref().map(ConcurrencyLimit::limit),
            upload.as_ref().map(ConcurrencyLimit::limit),
        )
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    use bifrost_net::test_support::{Canned, ScriptedDispatch, canned};
    #[tokio::test]
    async fn a_read_only_api_post_replays_after_a_drop() {
        for replay in [
            bifrost_net::ReplayPolicy::Idempotent,
            bifrost_net::ReplayPolicy::Never,
        ] {
            let script = ScriptedDispatch::new([
                Canned::Error(bifrost_net::Error::Network {
                    message: "lost".into(),
                    transmission_state: bifrost_net::TransmissionState::InFlight,
                    source: None,
                }),
                canned(reqwest::StatusCode::OK, b"{}"),
            ]);
            let mut policy = bifrost_net::RetryPolicy::default();
            policy.max_attempts = 2;
            policy.initial_backoff = Duration::ZERO;
            policy.max_backoff = Duration::ZERO;
            let transport = ReqwestTransport::scripted_with_retry(&script, policy);
            let result = transport
                .api_request("https://jmap.test/api", vec![], replay)
                .await;
            assert_eq!(
                result.is_ok(),
                replay == bifrost_net::ReplayPolicy::Idempotent
            );
            assert_eq!(
                script.requests().len(),
                if replay == bifrost_net::ReplayPolicy::Idempotent {
                    2
                } else {
                    1
                }
            );
        }
    }
}
