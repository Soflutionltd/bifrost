use super::{
    EwsBodyStream, EwsClient, EwsError, EwsExecute, EwsHeaders, build_soap_envelope,
    check_response_error, check_soap_fault,
};
use bytes::Bytes;
use futures::TryStreamExt;

impl EwsExecute for EwsClient {
    async fn execute(
        &self,
        body_xml: &str,
        headers: &EwsHeaders,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<String, EwsError> {
        // Inherent methods outrank trait methods in resolution, so this
        // delegates rather than recursing.
        EwsClient::execute(self, body_xml, headers, replay).await
    }

    async fn execute_raw(
        &self,
        body_xml: &str,
        headers: &EwsHeaders,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<Bytes, EwsError> {
        self.execute_envelope(build_soap_envelope(body_xml), headers, replay)
            .await
    }

    async fn execute_streaming(
        &self,
        body_xml: &str,
        headers: &EwsHeaders,
    ) -> Result<EwsBodyStream, EwsError> {
        // EWS throttling is per calling user under its own policy; streaming
        // notifications have a separate subscription budget. The REST
        // per-mailbox four does not apply, so this path stays ungated.
        //
        // `Idempotent` because `GetStreamingEvents` is a read and `PushStream`
        // is idempotent in the operation table; `Never` would newly narrow a
        // drop to `Reconcile`. Network retries are off so the declaration does
        // not widen wire behavior: a pre-header drop of the stream must reach
        // `ews_stream.rs`'s own reconnect, backoff and health accounting rather
        // than be replayed inside net, which could double the hang on a dead
        // path. (This also hands an `Unsent` connect failure to that reconnect
        // loop instead of net's retry; the loop already handles it.) Status
        // retries are unchanged.
        let mut policy = self.net.default_retry().clone();
        policy.network_errors = false;
        let envelope = build_soap_envelope(body_xml);
        let mut req = self
            .net
            .post(self.endpoint()?)
            .hop_policy(std::sync::Arc::clone(&self.auth))
            .replay(bifrost_net::ReplayPolicy::Idempotent)
            .retry(policy)
            .header("Content-Type", "text/xml; charset=utf-8");
        for (name, value) in headers.pairs() {
            req = req.header(name, &value);
        }
        let response = req
            .body(bytes::Bytes::from(envelope))
            .send_streaming()
            .await
            .map_err(EwsError::Transport)?;
        // Do not enroll this long-lived stream in batch accounting. Its
        // counter is only complete if the caller drains it, and publishing
        // a partial count as a batch total would overstate its completeness.
        Ok(Box::pin(response.body.map_err(EwsError::Transport)))
    }
}

impl EwsClient {
    /// Build a client over the account's admitted EWS endpoint (see
    /// `GraphClient::ews_url`), or over the reason there is none, in which
    /// case every request fails closed.
    pub(crate) fn new(
        net: bifrost_net::AccountNet,
        ews_url: Result<crate::origin::AdmittedUrl, String>,
        auth: std::sync::Arc<dyn bifrost_net::HopPolicy>,
    ) -> Self {
        Self {
            net,
            auth,
            ews_url,
            tally: None,
        }
    }

    /// The endpoint every request carries the bearer to.
    fn endpoint(&self) -> Result<&str, EwsError> {
        self.ews_url
            .as_ref()
            .map(crate::origin::AdmittedUrl::as_str)
            .map_err(|reason| EwsError::Configuration(reason.clone()))
    }

    /// Enroll buffered SOAP responses in an existing batch accumulator.
    pub(crate) fn with_tally(mut self, tally: Option<crate::client::ByteTally>) -> Self {
        self.tally = tally;
        self
    }

    /// Execute a raw EWS SOAP request. Wraps `body_xml` in the SOAP
    /// envelope, sends it, checks for SOAP faults, and returns the
    /// response body as a string.
    ///
    /// Transport failures preserve the `bifrost_net::Error` so the
    /// account boundary classifies them through
    /// `bifrost_net::into_account_error_with_throttle_scope` with
    /// `Protocol::Ews` context and an explicit account throttle scope.
    /// HTTP error statuses carry the status + raw body; SOAP faults
    /// carry the structured `SoapFaultCode` plus `<faultstring>`
    /// detail.
    pub(crate) async fn execute(
        &self,
        body_xml: &str,
        headers: &EwsHeaders,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<String, EwsError> {
        let xml = self
            .execute_envelope(build_soap_envelope(body_xml), headers, replay)
            .await?;
        let xml = String::from_utf8_lossy(&xml);
        check_soap_fault(&xml)?;
        check_response_error(&xml)?;
        Ok(xml.into_owned())
    }

    /// One response message per submitted id. SOAP/HTTP/transport failures are
    /// request-level; application responses are interpreted independently.
    pub(crate) async fn get_calendar_items(
        &self,
        ids: &[String],
        headers: &EwsHeaders,
    ) -> Result<Vec<Result<super::contacts::Node, EwsError>>, EwsError> {
        let body = super::calendar::get_many_body(ids);
        let xml = self
            .execute_envelope(
                super::xml_helpers::get_items_envelope(&body),
                headers,
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await?;
        let xml = String::from_utf8_lossy(&xml);
        check_soap_fault(&xml)?;
        super::calendar::parse_get_items(&xml, ids.len())
    }

    /// The recurring master of each occurrence or exception id, one response
    /// message per id in request order, framed like `get_calendar_items`.
    pub(crate) async fn get_recurring_masters(
        &self,
        ids: &[String],
        headers: &EwsHeaders,
    ) -> Result<Vec<Result<super::contacts::Node, EwsError>>, EwsError> {
        let body = super::calendar::get_masters_body(ids);
        let xml = self
            .execute_envelope(
                super::xml_helpers::get_items_envelope(&body),
                headers,
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await?;
        let xml = String::from_utf8_lossy(&xml);
        check_soap_fault(&xml)?;
        super::calendar::parse_get_items(&xml, ids.len())
    }

    async fn execute_envelope(
        &self,
        envelope: String,
        headers: &EwsHeaders,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<bytes::Bytes, EwsError> {
        let mut req = self
            .net
            .post(self.endpoint()?)
            .hop_policy(std::sync::Arc::clone(&self.auth))
            .replay(replay)
            .header("Content-Type", "text/xml; charset=utf-8");
        for (name, value) in headers.pairs() {
            req = req.header(name, &value);
        }
        // The counter is caller-owned so the bytes survive an `Err`.
        // `AccountNet` drains non-2xx bodies, exhausted retries and
        // repeated 401s before converting them to `Error`, and the
        // hydration arm turns those errors into per-item failures while
        // still emitting a batch - so a success-path-only tally write
        // would report that batch's total as zero despite real traffic.
        let counter = bifrost_net::RequestByteCounter::new();
        let sent = crate::account::bulk_fence::guard(req)
            .body(bytes::Bytes::from(envelope))
            .count_bytes_into(counter.clone())
            .send()
            .await;
        if let Some(tally) = self.tally.as_ref() {
            tally.add(counter.bytes_in());
        }
        let resp = sent.map_err(EwsError::Transport)?;

        let status = resp.status();
        if !status.is_success() {
            return Err(EwsError::HttpStatus {
                status,
                body: resp.body,
            });
        }

        Ok(resp.body)
    }

    pub(crate) async fn execute_correlated(
        &self,
        body: &str,
        headers: &EwsHeaders,
        replay: bifrost_net::ReplayPolicy,
    ) -> Result<String, EwsError> {
        // The operation-specific parser correlates the verdict. The general
        // read scanner accepts unrelated errors.
        let response = self
            .execute_envelope(build_soap_envelope(body), headers, replay)
            .await?;
        String::from_utf8(response.to_vec()).map_err(|_| {
            EwsError::MalformedXml(bifrost_types::DiagnosticText::support_only(
                "invalid EWS response encoding",
            ))
        })
    }
}
