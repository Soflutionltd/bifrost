use super::*;
use crate::account::batch::subrequest_replayable;

#[test]
fn retried_graph_refusal_keeps_its_signal_and_respects_commit_evidence() {
    let context = GraphErrorContext::graph(AccountOperation::PushSubscribe).idempotent();
    for verdict in [
        bifrost_net::CommitEvidence::Acknowledged,
        bifrost_net::CommitEvidence::MayHaveCommitted,
    ] {
        let error = net_to_account_error(
            bifrost_net::Error::AttemptHistory {
                source: Box::new(bifrost_net::Error::Status {
                    code: StatusCode::FORBIDDEN,
                    body: bytes::Bytes::from_static(
                        br#"{"error":{"code":"AdminConsentRequired"}}"#,
                    ),
                    headers: HeaderMap::new(),
                    retry_after: None,
                }),
                evidence: bifrost_net::RequestEvidence::new(
                    vec![bifrost_net::Error::Status {
                        code: StatusCode::SERVICE_UNAVAILABLE,
                        body: bytes::Bytes::new(),
                        headers: HeaderMap::new(),
                        retry_after: None,
                    }],
                    verdict,
                ),
            },
            &context,
        );
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            Cause::Wire(WireCause::Graph(GraphSignal::AdminConsentRequired))
        )));
        assert!(
            error
                .chain()
                .iter()
                .any(|cause| matches!(cause, Cause::Server(ServerCause::Unavailable { .. })))
        );
        if verdict == bifrost_net::CommitEvidence::MayHaveCommitted {
            assert!(matches!(
                error.recovery(),
                bifrost_types::RecoveryClass::Reconcile(_)
            ));
            assert_eq!(
                bifrost_types::Application::from_leaf(&error),
                bifrost_types::Application::Uncertain
            );
        } else {
            assert!(matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Authorization(
                    bifrost_types::AccessErrorKind::AdminConsentRequired
                )
            ));
        }
    }
}

#[test]
fn an_idempotent_context_cannot_widen_a_net_possible_commit() {
    let context = GraphErrorContext::graph(AccountOperation::PushSubscribe).idempotent();
    let net_error = || bifrost_net::Error::AttemptHistory {
        source: Box::new(bifrost_net::Error::Timeout {
            transmission_state: TransmissionState::InFlight,
        }),
        evidence: bifrost_net::RequestEvidence::new(
            Vec::new(),
            bifrost_net::CommitEvidence::MayHaveCommitted,
        ),
    };
    for error in [
        net_to_account_error(net_error(), &context),
        ews_error_to_account_error(
            EwsError::Transport(net_error()),
            GraphErrorContext::ews(AccountOperation::PushSubscribe).idempotent(),
        ),
    ] {
        assert!(matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Reconcile(_)
        ));
    }
    // A declared repeatable read still widens the operation's default when
    // net has no contrary request evidence.
    let repeatable = net_to_account_error(
        bifrost_net::Error::Timeout {
            transmission_state: TransmissionState::InFlight,
        },
        &context,
    );
    assert!(matches!(
        repeatable.recovery(),
        bifrost_types::RecoveryClass::Retry(_)
    ));
}
#[test]
fn a_missing_conditional_subresponse_reconciles() {
    for (op, safe) in [
        (AccountOperation::SetCategory, false),
        (AccountOperation::SetCategory, true),
        (AccountOperation::BulkDestroy, false),
        (AccountOperation::BulkMove, false),
    ] {
        let error = batch_response_missing(op, None, "omitted", safe);
        if safe {
            assert!(matches!(
                error.recovery(),
                bifrost_types::RecoveryClass::Retry(_)
            ));
        } else {
            let bifrost_types::RecoveryClass::Reconcile(a) = error.recovery() else {
                panic!("{error:?}")
            };
            // Neither a move nor a permanentDelete carries a client id to
            // deduplicate by: a missing subresponse is check-only for both.
            assert_eq!(
                a.guidance.actions,
                [bifrost_types::ReconcileAction::CheckTarget]
            );
        }
    }
}
#[test]
fn subrequest_replayable_follows_the_declaration_rule_and_fails_closed() {
    for (method, header, expected) in [
        ("GET", None, true),
        ("PATCH", None, false),
        ("PATCH", Some("v1"), false),
        ("POST", None, false),
        ("DELETE", None, false),
        ("bad method", None, false),
        ("PATCH", Some("bad\nvalue"), false),
    ] {
        let item = crate::types::BatchRequestItem {
            id: "0".into(),
            method: method.into(),
            url: "/me/messages/m1".into(),
            body: None,
            headers: header.map(|value| [("If-Match".into(), value.into())].into_iter().collect()),
        };
        assert_eq!(
            subrequest_replayable(&item),
            expected,
            "{method} {header:?}"
        );
    }
}
