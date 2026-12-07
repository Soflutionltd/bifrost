use super::*;
use crate::throttle::{ThrottleBucket, account_throttle_wait};
use bifrost_types::{
    AccountError, AccountErrorBuilder, AccountId, AccountOperation, AttemptCause, AuthCause, Cause,
    CursorScope, EngineDirective, PrimaryCause, RecoveryClass, RetryAdvice, RetryDisposition,
    RetryHint, RetryReason, StateCause, TransmissionState, TransportCause, TransportErrorKind,
};
use std::time::Duration;
use std::time::SystemTime;

fn build_terminal() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Auth(AuthCause::Expired))
        .operation(AccountOperation::SyncChanges)
        .try_build()
        .expect("valid")
}

fn build_engine() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::State(StateCause::SchemaIncompatible))
        .operation(AccountOperation::SyncChanges)
        .try_build()
        .expect("valid")
}

fn build_reconcile() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .expect("valid")
}

fn build_retry() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .operation(AccountOperation::SyncChanges)
    .try_build()
    .expect("valid")
}

#[test]
fn stream_dispatch_preserves_absent_provider_timing() {
    let bucket = ThrottleBucket::new();
    let account = AccountId("a".into());
    let now = SystemTime::UNIX_EPOCH;
    match dispatch_stream_failure(build_retry(), &bucket, &account) {
        RecoveryPlan::Retry(advice) => {
            assert_eq!(advice.retry_hint, None);
            assert_eq!(
                retry_delay(&advice, now, HINTLESS_RETRY_WAIT),
                HINTLESS_RETRY_WAIT
            );
        }
        other => panic!("expected retry, got {other:?}"),
    }
    match dispatch_stream_failure(build_reconcile(), &bucket, &account) {
        RecoveryPlan::Reconcile(advice) => {
            assert_eq!(advice.retry_hint, None);
            assert_eq!(
                reconcile_delay(&advice, now, HINTLESS_RETRY_WAIT),
                HINTLESS_RETRY_WAIT
            );
        }
        other => panic!("expected reconcile, got {other:?}"),
    }
    assert!(account_throttle_wait(&bucket, &account).is_none());
}

#[test]
fn stream_dispatch_preserves_engine_and_terminal_decisions() {
    let bucket = ThrottleBucket::new();
    let account = AccountId("a".into());
    assert!(matches!(
        dispatch_stream_failure(build_engine(), &bucket, &account),
        RecoveryPlan::Engine(EngineDirective::SchemaIncompatible)
    ));
    assert!(matches!(
        dispatch_stream_failure(build_terminal(), &bucket, &account),
        RecoveryPlan::Terminal(_)
    ));
}

#[test]
fn plan_recovery_retry_arm() {
    assert!(matches!(
        plan_recovery(build_retry()),
        RecoveryPlan::Retry(_)
    ));
}

#[test]
fn plan_recovery_reconcile_arm() {
    assert!(matches!(
        plan_recovery(build_reconcile()),
        RecoveryPlan::Reconcile(_)
    ));
}

#[test]
fn plan_recovery_engine_arm() {
    assert!(matches!(
        plan_recovery(build_engine()),
        RecoveryPlan::Engine(EngineDirective::SchemaIncompatible)
    ));
}

#[test]
fn plan_recovery_terminal_arm() {
    assert!(matches!(
        plan_recovery(build_terminal()),
        RecoveryPlan::Terminal(_)
    ));
}

#[test]
fn retry_delay_uses_retry_hint_when_present() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let advice = RetryAdvice::new(
        RetryDisposition::SameRequest,
        Some(RetryHint::After(Duration::from_secs(7))),
        RetryReason::Transport,
        None,
    );
    assert_eq!(
        retry_delay(&advice, now, Duration::from_secs(1)),
        Duration::from_secs(7)
    );
}

#[test]
fn retry_delay_uses_fallback_without_hint() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let advice = RetryAdvice::new(
        RetryDisposition::SameRequest,
        None,
        RetryReason::Transport,
        None,
    );
    assert_eq!(
        retry_delay(&advice, now, Duration::from_secs(3)),
        Duration::from_secs(3)
    );
}

/// A zero or elapsed hint waits the caller's floor, never less, and a longer
/// hint still wins. Ablation: return `hint.min_delay(now)` verbatim in
/// `floored` and the zero and elapsed cases read `Duration::ZERO`.
#[test]
fn a_zero_or_elapsed_hint_never_shortens_the_floor() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
    let floor = Duration::from_secs(1);
    let retry = |hint| {
        RetryAdvice::new(
            RetryDisposition::SameRequest,
            Some(hint),
            RetryReason::Transport,
            None,
        )
    };
    for hint in [
        RetryHint::After(Duration::ZERO),
        RetryHint::After(Duration::from_millis(200)),
        RetryHint::At(SystemTime::UNIX_EPOCH + Duration::from_secs(50)),
    ] {
        assert_eq!(retry_delay(&retry(hint), now, floor), floor, "{hint:?}");
    }
    assert_eq!(
        retry_delay(&retry(RetryHint::After(Duration::from_secs(9))), now, floor),
        Duration::from_secs(9)
    );
    let RecoveryClass::Reconcile(advice) = build_reconcile().recovery().clone() else {
        panic!("reconcile");
    };
    let mut advice = advice;
    advice.retry_hint = Some(RetryHint::After(Duration::ZERO));
    assert_eq!(reconcile_delay(&advice, now, floor), floor);
}

/// A failed drive paces its scope for at least the hintless floor, hint or
/// not, so the other producer cannot re-drive it hot. Ablation: return `None`
/// for a hintless failure (the old rule) and the first assertion fails.
#[tokio::test(start_paused = true)]
async fn a_failed_drive_paces_its_scope_for_at_least_the_floor() {
    let start = tokio::time::Instant::now();
    let deadline = scope_retry_deadline(&build_retry()).expect("a retryable failure paces");
    assert_eq!(deadline, start + HINTLESS_RETRY_WAIT);
    assert!(scope_retry_deadline(&build_terminal()).is_none());
}

#[test]
fn engine_directive_target_scope_reaches_sync_with_account_scope() {
    let scope = CursorScope::Account;
    assert_eq!(
        EngineDirective::RestartScope(scope.clone()).target_scope(),
        Some(scope.clone())
    );
    assert_eq!(
        EngineDirective::DowngradeCapabilityForScope(scope.clone()).target_scope(),
        Some(scope.clone())
    );
    assert_eq!(
        EngineDirective::DisableScope(scope.clone()).target_scope(),
        Some(scope)
    );
    assert_eq!(EngineDirective::RestartAccount.target_scope(), None);
    assert_eq!(EngineDirective::SchemaIncompatible.target_scope(), None);
}

#[test]
fn reconcile_delay_falls_back_when_no_hint_is_carried() {
    // A transport drop mid-send reconciles without any provider
    // timing signal; the caller's fallback is what must apply.
    let error = build_reconcile();
    let RecoveryClass::Reconcile(advice) = error.recovery() else {
        panic!("in-flight non-idempotent transport drop must reconcile");
    };
    assert_eq!(advice.retry_hint, None);

    assert_eq!(
        reconcile_delay(advice, SystemTime::now(), Duration::from_secs(1)),
        Duration::from_secs(1)
    );
}
