use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bifrost_net::{
    Error, FinalResponse, MalformedRedirectKind, NetErrorContext, RangeFailureKind,
    into_account_error_with_throttle_scope,
};
use bifrost_types::{
    AccountError, AccountErrorKind, AccountOperation, AuthErrorKind, Cause, ErrorScope, Protocol,
    ProtocolErrorKind, Provider, RecoveryClass, RequestCause, RequestErrorKind, ResourceKind,
    RetryDisposition, ServerErrorKind, ThrottleScope, TransmissionState, TransportErrorKind,
};
use bytes::Bytes;
use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue},
};

fn ctx(operation: AccountOperation) -> NetErrorContext {
    NetErrorContext {
        provider: None,
        protocol: Protocol::Jmap,
        operation,
        scope: None,
    }
}

fn graph_ctx(operation: AccountOperation) -> NetErrorContext {
    NetErrorContext {
        provider: Some(Provider::Microsoft),
        protocol: Protocol::Graph,
        operation,
        scope: None,
    }
}

fn message_ctx(operation: AccountOperation, id: &str) -> NetErrorContext {
    NetErrorContext {
        provider: None,
        protocol: Protocol::Jmap,
        operation,
        scope: Some(ErrorScope::Message {
            id: (id.to_owned()).into(),
        }),
    }
}

fn convert(error: Error, context: NetErrorContext) -> AccountError {
    convert_with_throttle_scope(error, context, None)
}

fn convert_with_throttle_scope(
    error: Error,
    context: NetErrorContext,
    throttle_scope: Option<ThrottleScope>,
) -> AccountError {
    into_account_error_with_throttle_scope(error, context, throttle_scope)
}

fn network(state: TransmissionState) -> Error {
    Error::Network {
        message: "network dropped".to_owned(),
        transmission_state: state,
        source: None,
    }
}

fn final_response(status: StatusCode, headers: HeaderMap, body: &'static [u8]) -> FinalResponse {
    FinalResponse::received(
        status,
        headers,
        Bytes::from_static(body),
        tokio::time::Instant::now(),
    )
}

fn header(name: &'static str, value: &'static str) -> (HeaderName, HeaderValue) {
    (
        HeaderName::from_static(name),
        HeaderValue::from_static(value),
    )
}

fn support_text_contains(error: &AccountError, needle: &str) -> bool {
    let support = error.support_consented();
    support
        .support_text
        .iter()
        .any(|text| text.contains(needle))
}

#[test]
fn network_unsent_retries_same_request() {
    let err = convert(
        network(TransmissionState::Unsent),
        ctx(AccountOperation::Send),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Transport(TransportErrorKind::Network)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Unsent)
    );
    assert!(err.recovery().is_retryable());
}

#[test]
fn network_inflight_non_idempotent_reconciles() {
    let err = convert(
        network(TransmissionState::InFlight),
        ctx(AccountOperation::Send),
    );

    assert!(err.recovery().requires_reconciliation());
}

#[test]
fn network_inflight_idempotent_retries() {
    let err = convert(
        network(TransmissionState::InFlight),
        ctx(AccountOperation::UpdateFlags),
    );

    assert!(err.recovery().is_retryable());
}

#[test]
fn acknowledged_body_failure_is_partial_response() {
    let err = convert(
        network(TransmissionState::Acknowledged),
        ctx(AccountOperation::Send),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
    );
    assert!(err.recovery().requires_reconciliation());
}

#[test]
fn timeout_unsent_uses_transport_timeout() {
    let err = convert(
        Error::Timeout {
            transmission_state: TransmissionState::Unsent,
        },
        ctx(AccountOperation::Hydrate),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Transport(TransportErrorKind::Timeout)
    );
    assert_eq!(err.message_key(), "transport.timeout");
}

#[test]
fn tls_acknowledged_defensive_routes_to_protocol_partial_response() {
    let err = convert(
        Error::Tls {
            message: "unexpected TLS body failure".to_owned(),
            transmission_state: TransmissionState::Acknowledged,
        },
        ctx(AccountOperation::Send),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
}

#[test]
fn rate_limited_keeps_validated_ids_without_body_text() {
    let mut headers = HeaderMap::new();
    let (name, value) = header("x-request-id", "req-123");
    headers.insert(name, value);
    let (name, value) = header("retry-after", "30");
    headers.insert(name, value);
    let (name, value) = header("x-ms-ags-diagnostic", "{\"server\":\"graph\"}");
    headers.insert(name, value);

    let err = convert_with_throttle_scope(
        Error::RateLimited {
            final_response: final_response(
                StatusCode::TOO_MANY_REQUESTS,
                headers,
                br#"{"error":{"code":"TooManyRequests"}}"#,
            ),
        },
        graph_ctx(AccountOperation::Search),
        Some(ThrottleScope::Account),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Server(ServerErrorKind::RateLimited)
    );
    let telemetry = err.telemetry_fields();
    assert_eq!(telemetry.request_id, Some("req-123"));
    assert_eq!(telemetry.trace_id, None);
    // Account, never tenant-wide: Microsoft meters Outlook per mailbox, and this
    // layer has no target to name a narrower budget with.
    assert_eq!(telemetry.throttle_scope, Some(ThrottleScope::Account));
    assert!(!support_text_contains(&err, "TooManyRequests"));
    assert!(support_text_contains(&err, "x-ms-ags-diagnostic"));
}

#[test]
fn retry_budget_exhausted_omits_body_text() {
    let mut headers = HeaderMap::new();
    let (name, value) = header("x-request-id", "req-503");
    headers.insert(name, value);

    let err = convert(
        Error::RetryBudgetExhausted {
            final_response: Some(final_response(
                StatusCode::SERVICE_UNAVAILABLE,
                headers,
                b"temporarily unavailable",
            )),
            retry_after_history: vec![bifrost_types::RetryHint::After(Duration::from_secs(10))],
            stop_reason: bifrost_net::error::RetryStopReason::AttemptBudget,
        },
        ctx(AccountOperation::SyncChanges),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Server(ServerErrorKind::Unavailable)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
    assert!(!support_text_contains(&err, "temporarily unavailable"));
}

#[test]
fn retry_budget_none_status_defensive_arm() {
    let err = convert(
        Error::RetryBudgetExhausted {
            final_response: None,
            retry_after_history: Vec::new(),
            stop_reason: bifrost_net::error::RetryStopReason::AttemptBudget,
        },
        ctx(AccountOperation::Send),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Transport(TransportErrorKind::Network)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::InFlight)
    );
}

#[test]
fn status_404_with_message_scope_maps_not_found() {
    let err = convert(
        Error::Status {
            code: StatusCode::NOT_FOUND,
            body: Bytes::new(),
            headers: HeaderMap::new(),
            retry_after: None,
        },
        message_ctx(AccountOperation::HydrateMessage, "m1"),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::NotFound(ResourceKind::Message)
    );
    assert!(matches!(
        err.chain().outermost(),
        Cause::Request(RequestCause::NotFound {
            what: ResourceKind::Message,
            id: Some(id),
            ..
        }) if id == "m1"
    ));
}

fn gone() -> Error {
    Error::Status {
        code: StatusCode::GONE,
        body: Bytes::new(),
        headers: HeaderMap::new(),
        retry_after: None,
    }
}

fn cursor_ctx() -> NetErrorContext {
    NetErrorContext {
        provider: None,
        protocol: Protocol::Jmap,
        operation: AccountOperation::SyncChanges,
        scope: Some(ErrorScope::Cursor(bifrost_types::CursorScope::Account)),
    }
}

#[test]
fn status_410_with_recovery_target_restarts_scope() {
    // The diagnostic scope names a different cursor on purpose: the restart
    // must follow the cursor the request presented, not the support label.
    let target = bifrost_types::CursorScope::Folder(bifrost_types::FolderId("f1".to_owned()));
    let err = into_account_error_with_throttle_scope(
        gone(),
        cursor_ctx(),
        bifrost_net::HttpErrorPolicy {
            status: bifrost_net::StatusPolicy {
                cursor_recovery_target: Some(target.clone()),
                ..Default::default()
            },
            ..Default::default()
        },
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::CursorInvalid)
    );
    assert_eq!(
        err.recovery(),
        &RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(target))
    );
}

#[test]
fn status_410_with_diagnostic_cursor_scope_only_keeps_sync_progress() {
    // A cursor scope filed for diagnostics does not prove the request
    // presented that cursor: only the policy's recovery target does.
    let err = convert(gone(), cursor_ctx());

    assert!(
        !matches!(err.kind(), AccountErrorKind::SyncState(_)),
        "got {:?}",
        err.kind()
    );
    assert!(!err.recovery().requires_engine_action());
}

#[test]
fn malformed_header_is_client_bug_without_attempt() {
    let err = convert(
        Error::InvalidHeader {
            message: "bad header".to_owned(),
            source: None,
        },
        ctx(AccountOperation::Search),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    assert_eq!(err.telemetry_fields().transmission_state, None);
}

#[test]
fn invalid_request_is_client_bug_without_attempt() {
    let err = convert(
        Error::InvalidRequest {
            field: "url",
            detail: "relative URL rejected".to_owned(),
        },
        ctx(AccountOperation::Search),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    assert!(matches!(
        err.chain().outermost(),
        Cause::Request(RequestCause::InvalidArgument {
            field: Some("url"),
            ..
        })
    ));
    assert_eq!(err.telemetry_fields().transmission_state, None);
}

#[test]
fn malformed_redirect_invalid_encoding_is_contract_violation() {
    assert_malformed_redirect_kind(MalformedRedirectKind::InvalidLocationEncoding);
}

#[test]
fn malformed_redirect_unresolvable_is_contract_violation() {
    assert_malformed_redirect_kind(MalformedRedirectKind::UnresolvableLocation);
}

fn assert_malformed_redirect_kind(kind: MalformedRedirectKind) {
    let err = convert(
        Error::MalformedRedirect {
            kind,
            message: "bad redirect".to_owned(),
        },
        ctx(AccountOperation::Hydrate),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
}

#[test]
fn redirect_rejected_is_malformed_request_with_acknowledged_attempt() {
    let err = convert(
        Error::RedirectRejected {
            message: "redirect rejected".to_owned(),
        },
        ctx(AccountOperation::Hydrate),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
}

#[test]
fn redirect_loop_is_contract_violation() {
    let err = convert(
        Error::RedirectLoop { hops: 11 },
        ctx(AccountOperation::Hydrate),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
}

#[test]
fn encode_body_is_client_bug_without_attempt() {
    let err = convert(
        Error::EncodeBody {
            message: "json encoding failed".to_owned(),
            source: None,
        },
        ctx(AccountOperation::Send),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    assert_eq!(err.telemetry_fields().transmission_state, None);
}

#[test]
fn auth_lost_refresh_response_keeps_validated_id_without_target_attempt() {
    let mut headers = HeaderMap::new();
    let (name, value) = header("x-request-id", "auth-401");
    headers.insert(name, value);
    let err = convert(
        Error::AuthLost {
            transmission_state: None,
            final_response: Some(final_response(
                StatusCode::UNAUTHORIZED,
                headers,
                br#"{"error":"invalid_grant"}"#,
            )),
            claims: None,
        },
        ctx(AccountOperation::SyncChanges),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
    );
    assert_eq!(err.telemetry_fields().status, Some(401));
    assert_eq!(err.telemetry_fields().request_id, Some("auth-401"));
    assert_eq!(err.telemetry_fields().transmission_state, None);
    assert!(!support_text_contains(&err, "invalid_grant"));
}

#[test]
fn cancelled_inflight_non_idempotent_reconciles() {
    let err = convert(Error::Cancelled, ctx(AccountOperation::Send));

    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::InFlight)
    );
    assert!(err.recovery().requires_reconciliation());
}

#[test]
fn refresh_failed_is_auth_refresh_transient() {
    let source: Arc<Error> = Arc::new(network(TransmissionState::Unsent));
    let err = convert(
        Error::RefreshFailed {
            retry_after: None,
            source,
        },
        ctx(AccountOperation::SyncChanges),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Authentication(AuthErrorKind::RefreshTransient)
    );
    assert!(matches!(
        err.recovery(),
        RecoveryClass::Retry(advice)
            if advice.disposition == RetryDisposition::AfterAuthRefresh
    ));
}

#[test]
fn refresh_failed_with_deadline_propagates_to_recovery() {
    let mut headers = HeaderMap::new();
    let (name, value) = header("retry-after", "30");
    headers.insert(name, value);
    let before = SystemTime::now();
    let deadline = before
        .checked_add(Duration::from_secs(30))
        .expect("test deadline in range");
    let err = convert(
        Error::RefreshFailed {
            retry_after: Some(bifrost_types::RetryHint::At(deadline)),
            source: Arc::new(Error::Status {
                code: StatusCode::TOO_MANY_REQUESTS,
                body: Bytes::new(),
                retry_after: bifrost_net::request::retry_after_hint(
                    &headers,
                    tokio::time::Instant::now(),
                ),
                headers,
            }),
        },
        ctx(AccountOperation::SyncChanges),
    );
    let after = SystemTime::now();

    let RecoveryClass::Retry(advice) = err.recovery() else {
        panic!("expected retry recovery");
    };
    let Some(hint) = advice.retry_hint else {
        panic!("expected retry hint");
    };
    let now = before;
    let not_before = hint.not_before(now);
    let lower = before
        .checked_add(Duration::from_secs(30))
        .expect("test lower bound in range");
    let upper = after
        .checked_add(Duration::from_secs(30))
        .expect("test upper bound in range");
    assert_eq!(advice.disposition, RetryDisposition::AfterAuthRefresh);
    assert!(not_before >= lower);
    assert!(not_before <= upper);
}

#[test]
fn status_400_body_text_is_not_exported() {
    let err = convert(
        Error::Status {
            code: StatusCode::BAD_REQUEST,
            body: Bytes::from_static(b"bad input"),
            headers: HeaderMap::new(),
            retry_after: None,
        },
        ctx(AccountOperation::Search),
    );

    let support = err.support_consented();
    let occurrences = support
        .support_text
        .iter()
        .filter(|text| text.contains("bad input"))
        .count();
    assert_eq!(occurrences, 0);
}

#[test]
fn range_response_mismatch_is_contract_violation() {
    let err = convert(
        Error::RangeNotHonored {
            kind: RangeFailureKind::ContentRangeMismatch,
            message: "content-range mismatch".to_owned(),
        },
        ctx(AccountOperation::OpenBlobRange),
    );

    assert_eq!(
        err.kind(),
        &AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
    );
    assert_eq!(
        err.telemetry_fields().transmission_state,
        Some(TransmissionState::Acknowledged)
    );
}

#[test]
fn traceparent_extracts_w3c_trace_id() {
    let mut headers = HeaderMap::new();
    let (name, value) = header(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    );
    headers.insert(name, value);

    let err = convert(
        Error::Status {
            code: StatusCode::SERVICE_UNAVAILABLE,
            body: Bytes::new(),
            headers,
            retry_after: None,
        },
        ctx(AccountOperation::SyncChanges),
    );

    assert_eq!(
        err.telemetry_fields().trace_id,
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
}

#[test]
fn x_ms_ags_diagnostic_is_support_only() {
    let mut headers = HeaderMap::new();
    let (name, value) = header("x-ms-ags-diagnostic", "{\"server\":\"graph\"}");
    headers.insert(name, value);

    let err = convert(
        Error::Status {
            code: StatusCode::SERVICE_UNAVAILABLE,
            body: Bytes::new(),
            headers,
            retry_after: None,
        },
        graph_ctx(AccountOperation::SyncChanges),
    );

    assert_eq!(err.telemetry_fields().trace_id, None);
    assert!(support_text_contains(&err, "x-ms-ags-diagnostic"));
}

#[test]
fn shared_http_status_precondition_and_payload_refusals() {
    for (status, expected, primary) in [
        (
            412,
            AccountErrorKind::ConcurrencyConflict,
            Cause::State(bifrost_types::StateCause::ConcurrencyConflict),
        ),
        (
            413,
            AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge),
            Cause::Request(RequestCause::PayloadTooLarge {
                detail: bifrost_types::DiagnosticText::support_only("HTTP 413 payload too large"),
            }),
        ),
    ] {
        let error = convert(
            Error::Status {
                code: StatusCode::from_u16(status).unwrap(),
                headers: HeaderMap::new(),
                body: Bytes::new(),
                retry_after: None,
            },
            ctx(AccountOperation::Hydrate),
        );
        assert_eq!(error.kind(), &expected);
        assert_eq!(error.chain().iter().next(), Some(&primary));
    }
}

#[test]
fn http_413_is_a_terminal_payload_refusal_without_throttling() {
    for operation in [AccountOperation::Send, AccountOperation::Hydrate] {
        let error = into_account_error_with_throttle_scope(
            Error::Status {
                code: StatusCode::PAYLOAD_TOO_LARGE,
                headers: HeaderMap::from_iter([header("retry-after", "120")]),
                body: Bytes::from_static(b"attachment exceeds upload limit"),
                retry_after: Some(bifrost_types::RetryHint::After(Duration::from_secs(120))),
            },
            ctx(operation),
            bifrost_net::HttpErrorPolicy {
                throttle_scope: Some(ThrottleScope::Account),
                throttle_budget: Some(bifrost_types::ThrottleBudget::new("upload-budget")),
                ..Default::default()
            },
        );
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(RequestErrorKind::PayloadTooLarge)
        );
        assert!(matches!(error.recovery(), RecoveryClass::ProviderRefused));
        assert_eq!(error.telemetry_fields().throttle_scope, None);
        assert!(error.throttle_budgets().is_empty());
        assert!(!support_text_contains(
            &error,
            "attachment exceeds upload limit"
        ));
    }
}

#[test]
fn shared_http_status_policy_survives_attempt_history() {
    let budget = bifrost_types::ThrottleBudget::new("mailbox-budget");
    let policy = bifrost_net::HttpErrorPolicy {
        status: bifrost_net::StatusPolicy {
            resource: Some(ResourceKind::Calendar),
            overrides: &[(423, bifrost_net::StatusOverride::ConcurrencyConflict)],
            cursor_recovery_target: None,
            claims_challenge_on_403: false,
        },
        throttle_scope: Some(ThrottleScope::Account),
        throttle_budget: Some(budget.clone()),
    };
    for status in [404, 423, 429, 507] {
        let mut ledger = bifrost_net::AttemptLedger::default();
        ledger.record(
            bifrost_net::AttemptOutcome::Response(StatusCode::UNAUTHORIZED),
            true,
        );
        let evidence = bifrost_net::RequestEvidence::new(vec![], ledger.verdict());
        let error = into_account_error_with_throttle_scope(
            Error::AttemptHistory {
                source: Box::new(Error::Status {
                    code: StatusCode::from_u16(status).unwrap(),
                    headers: HeaderMap::new(),
                    body: Bytes::new(),
                    retry_after: None,
                }),
                evidence,
            },
            ctx(AccountOperation::Hydrate),
            policy.clone(),
        );
        match status {
            404 => assert_eq!(
                error.kind(),
                &AccountErrorKind::NotFound(ResourceKind::Calendar)
            ),
            423 => assert_eq!(error.kind(), &AccountErrorKind::ConcurrencyConflict),
            _ => {
                assert_eq!(
                    error.telemetry_fields().throttle_scope,
                    Some(ThrottleScope::Account)
                );
                assert_eq!(error.throttle_budgets(), std::slice::from_ref(&budget));
            }
        }
        if matches!(status, 404 | 423) {
            assert!(error.throttle_budgets().is_empty());
        }
    }
}

const CLAIMS_HEADER: &str = r#"Bearer realm="", error="insufficient_claims", claims="eyJhY2Nlc3NfdG9rZW4iOnsiYWNycyI6eyJlc3NlbnRpYWwiOnRydWUsInZhbHVlIjoiYzEifX19""#;
const CLAIMS_JSON: &str = r#"{"access_token":{"acrs":{"essential":true,"value":"c1"}}}"#;

fn claims_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    let (name, value) = header("www-authenticate", CLAIMS_HEADER);
    headers.insert(name, value);
    headers
}

/// The claims the error's remediation asks the sign-in to request.
fn remediation_claims(error: &AccountError) -> Option<String> {
    match error.suggested_remediation() {
        Some(bifrost_types::RemediationAction::Reauthorize {
            challenge: Some(challenge),
        }) => challenge.claims().ok().map(str::to_owned),
        _ => None,
    }
}

#[test]
fn auth_lost_hands_the_final_401_claims_to_the_sign_in() {
    let error = convert(
        Error::AuthLost {
            transmission_state: Some(TransmissionState::Acknowledged),
            final_response: Some(final_response(
                StatusCode::UNAUTHORIZED,
                claims_headers(),
                b"",
            )),
            claims: None,
        },
        graph_ctx(AccountOperation::SyncChanges),
    );
    assert!(matches!(error.recovery(), RecoveryClass::AuthLost));
    assert_eq!(remediation_claims(&error).as_deref(), Some(CLAIMS_JSON));
    // Internal only: no export or Debug rendering carries the value.
    let exported = format!(
        "{:?} {:?} {:?}",
        error,
        error.support_internal().chain,
        error.suggested_remediation()
    );
    assert!(!exported.contains("acrs"), "{exported}");
}

#[test]
fn auth_lost_keeps_the_hop_challenge_when_the_final_401_names_none() {
    let challenge = bifrost_net::claims::claims_challenge(&claims_headers());
    let error = convert(
        Error::AuthLost {
            transmission_state: Some(TransmissionState::Acknowledged),
            final_response: Some(final_response(
                StatusCode::UNAUTHORIZED,
                HeaderMap::new(),
                b"",
            )),
            claims: challenge,
        },
        graph_ctx(AccountOperation::SyncChanges),
    );
    assert_eq!(remediation_claims(&error).as_deref(), Some(CLAIMS_JSON));
}

#[test]
fn a_403_claims_challenge_is_a_reauthorization_only_where_the_provider_opts_in() {
    for opt_in in [false, true] {
        let policy = bifrost_net::HttpErrorPolicy {
            status: bifrost_net::StatusPolicy {
                claims_challenge_on_403: opt_in,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut ledger = bifrost_net::AttemptLedger::default();
        ledger.record(
            bifrost_net::AttemptOutcome::Response(StatusCode::SERVICE_UNAVAILABLE),
            true,
        );
        // Wrapped in attempt history, the shape a 403 after a retried 503
        // reaches the account crate in.
        let error = into_account_error_with_throttle_scope(
            Error::AttemptHistory {
                source: Box::new(Error::Status {
                    code: StatusCode::FORBIDDEN,
                    headers: claims_headers(),
                    body: Bytes::new(),
                    retry_after: None,
                }),
                evidence: bifrost_net::RequestEvidence::new(vec![], ledger.verdict()),
            },
            graph_ctx(AccountOperation::Hydrate),
            policy,
        );
        if opt_in {
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Authentication(AuthErrorKind::ReauthorizationRequired)
            );
            assert_eq!(remediation_claims(&error).as_deref(), Some(CLAIMS_JSON));
        } else {
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Authorization(bifrost_types::AccessErrorKind::PermissionDenied)
            );
        }
    }
}

#[test]
fn echoed_credentials_never_enter_debug_or_diagnostic_exports() {
    let secret = "Bearer secret-password-cookie";
    let mut headers = HeaderMap::new();
    for name in [
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-request-id",
        "traceparent",
        "x-cloud-trace-context",
        "x-ms-ags-diagnostic",
    ] {
        headers.insert(
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            reqwest::header::HeaderValue::from_static("Bearer secret-password-cookie"),
        );
    }
    let response = FinalResponse {
        status: StatusCode::BAD_REQUEST,
        headers: headers.clone(),
        body: Bytes::from_static(b"Bearer secret-password-cookie"),
        retry_after: None,
    };
    let debug = format!("{response:?}");
    assert!(!debug.contains(secret));
    assert!(debug.contains("authorization"));
    assert!(debug.contains("body_bytes"));
    let error = Error::Status {
        code: response.status,
        headers,
        body: response.body,
        retry_after: None,
    };
    assert!(!format!("{error:?}").contains(secret));
    let error = convert(error, ctx(AccountOperation::Search));
    let export = format!("{:?}", error.support_internal());
    assert!(!export.contains(secret), "{export}");
    assert!(support_text_contains(
        &error,
        "captured response body bytes"
    ));
    assert!(support_text_contains(&error, "authorization"));
    assert_eq!(error.telemetry_fields().status, Some(400));
    assert_eq!(error.telemetry_fields().request_id, None);
}

#[test]
fn correlation_ids_validate_the_entire_header() {
    let overlong = "a".repeat(257);
    for name in [
        "x-request-id",
        "request-id",
        "x-ms-request-id",
        "x-goog-request-id",
        "x-guploader-uploadid",
        "x-cloud-trace-context",
    ] {
        for (value, accepted) in [
            ("abc-123_DEF.456/789;o=1", true),
            ("Bearer secret", false),
            ("Bearer-secret", false),
            ("Authorization=opaque", false),
            ("password=opaque", false),
            ("abc:123", false),
            (" abc-123", false),
            ("", false),
            (overlong.as_str(), false),
        ] {
            let mut headers = HeaderMap::new();
            let name = HeaderName::from_static(name);
            headers.insert(name.clone(), HeaderValue::from_str(value).unwrap());
            let error = convert(
                Error::Status {
                    code: StatusCode::BAD_REQUEST,
                    headers,
                    body: Bytes::new(),
                    retry_after: None,
                },
                ctx(AccountOperation::Search),
            );
            let telemetry = error.telemetry_fields();
            let id = if name == "x-cloud-trace-context" {
                telemetry.trace_id
            } else {
                telemetry.request_id
            };
            let expected = accepted.then_some(if name == "x-cloud-trace-context" {
                "abc-123_DEF.456"
            } else {
                "abc-123_DEF.456/789;o=1"
            });
            assert_eq!(id, expected, "{name}");
        }
    }
    for invalid in [
        "zz-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-ggf067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
    ] {
        let mut headers = HeaderMap::new();
        let (name, value) = header("traceparent", invalid);
        headers.insert(name, value);
        let error = convert(
            Error::Status {
                code: StatusCode::BAD_REQUEST,
                headers,
                body: Bytes::new(),
                retry_after: None,
            },
            ctx(AccountOperation::Search),
        );
        assert_eq!(error.telemetry_fields().trace_id, None);
    }
}

#[test]
fn invalid_correlation_headers_fall_back_to_valid_provider_ids() {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("x-request-id", "Bearer-secret"),
        ("x-ms-request-id", "12345678-1234-1234-1234-123456789abc"),
        ("traceparent", "Bearer-secret"),
        (
            "x-cloud-trace-context",
            "4bf92f3577b34da6a3ce929d0e0e4736/123;o=1",
        ),
    ] {
        let (name, value) = header(name, value);
        headers.insert(name, value);
    }
    let error = convert(
        Error::Status {
            code: StatusCode::BAD_REQUEST,
            headers,
            body: Bytes::new(),
            retry_after: None,
        },
        ctx(AccountOperation::Search),
    );
    assert_eq!(
        error.telemetry_fields().request_id,
        Some("12345678-1234-1234-1234-123456789abc")
    );
    assert_eq!(
        error.telemetry_fields().trace_id,
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
}

#[test]
fn refresh_transport_messages_remain_private() {
    for source in [
        Error::Network {
            message: "Bearer secret-refresh".to_owned(),
            transmission_state: TransmissionState::Unsent,
            source: None,
        },
        Error::Tls {
            message: "Bearer secret-refresh".to_owned(),
            transmission_state: TransmissionState::Unsent,
        },
    ] {
        let error = Error::RefreshFailed {
            retry_after: None,
            source: Arc::new(source),
        };
        assert!(!format!("{error:?}").contains("secret-refresh"));
        let error = convert(error, ctx(AccountOperation::Search));
        assert!(!format!("{:?}", error.support_internal()).contains("secret-refresh"));
    }
}
