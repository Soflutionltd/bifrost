use super::*;
use crate::error::*;
use std::time::Duration;

fn throttle() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: Some(RetryHint::After(Duration::from_secs(37))),
    }))
    .operation(AccountOperation::EventUpdate)
    .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::ScopedResource))
    .with_throttle(|throttle| throttle.add_budget(ThrottleBudget::new("budget")))
    .try_build()
    .unwrap()
}
fn attach(leaf: AccountError, replay: StepReplay, effect: StepEffect) -> AccountError {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    record.committed(effect, StepTargets::complete(vec![]), replay);
    leaf.into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap()
}
fn actions(error: &AccountError) -> &[ReconcileAction] {
    match error.recovery() {
        RecoveryClass::Reconcile(a) => &a.guidance.actions,
        other => panic!("expected reconcile, got {other:?}"),
    }
}
#[test]
fn partial_commit_absent_keeps_leaf_recovery() {
    let error = throttle();
    assert!(error.partial_commit().is_none());
    assert_eq!(error.recovery(), error.leg_recovery());
}
#[test]
fn partial_commit_blocking_prefix_protects_a_throttled_leg() {
    let leaf = throttle();
    let expected = leaf.recovery().clone();
    let error = attach(leaf, StepReplay::Blocking, StepEffect::Moved);
    assert_eq!(error.leg_recovery(), &expected);
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
    assert_eq!(error.throttle_budgets(), [ThrottleBudget::new("budget")]);
    let RecoveryClass::Reconcile(a) = error.recovery() else {
        unreachable!()
    };
    assert_eq!(a.reason, ReconcileReason::PartialCommit);
    assert_eq!(
        a.retry_hint,
        Some(RetryHint::After(Duration::from_secs(37)))
    );
    assert_eq!(a.throttle_scope, Some(ThrottleScope::ScopedResource));
}
#[test]
fn partial_commit_repeatable_prefix_keeps_leg_retry() {
    let leaf = throttle();
    let expected = leaf.recovery().clone();
    let error = attach(leaf, StepReplay::Repeatable, StepEffect::Updated);
    assert_eq!(error.recovery(), &expected);
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Safe
    );
}
#[test]
fn partial_commit_auxiliary_uncertain_create_preserves_primary_retry() {
    let leaf = throttle();
    let uncertain = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause {
        kind: TransportErrorKind::Network,
        message: None,
    }))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    assert!(matches!(uncertain.recovery(), RecoveryClass::Reconcile(_)));

    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::NotApplied,
    ));
    let step = record.failed_sibling(
        Some(StepEffect::Created),
        StepTargets::unknown(),
        StepReplay::AuxiliaryResidual,
        Application::Uncertain,
        uncertain,
    );
    let expected = leaf.recovery().clone();
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(error.recovery(), &expected);
    let plan = error.partial_commit().unwrap().plan();
    assert_eq!(plan.residual, [step]);
    assert!(plan.gating.is_empty());
    assert_eq!(plan.replay, ReplaySafety::Safe);
}

#[test]
fn partial_commit_local_refusal_after_blocking_prefix_is_terminal() {
    let leaf = AccountError::unsupported(AccountOperation::EventUpdate, Protocol::Gmail);
    let error = attach(leaf.clone(), StepReplay::Blocking, StepEffect::Moved);
    assert_eq!(error.recovery(), leaf.recovery());
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Never
    );
}
#[test]
fn partial_commit_uncertain_blocking_leg_allows_send_after_observation() {
    let leaf = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause {
        kind: TransportErrorKind::Network,
        message: None,
    }))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::from_leaf(&leaf),
    ));
    record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::AfterObservation
    );
    assert_eq!(actions(&error), [ReconcileAction::CheckTarget]);
}
fn in_flight_send() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause {
        kind: TransportErrorKind::Network,
        message: None,
    }))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap()
}
fn permission_refusal() -> AccountError {
    AccountErrorBuilder::new(PrimaryCause::Access(AccessCause::PermissionDenied {
        resource: None,
    }))
    .operation(AccountOperation::Send)
    .try_build()
    .unwrap()
}
#[test]
fn target_local_refusal_neither_heads_nor_blocks_an_uncertain_send() {
    let refusal = permission_refusal();
    assert!(matches!(
        refusal.recovery(),
        RecoveryClass::NoPermission { .. }
    ));
    let build = |target_local: bool| {
        let leaf = in_flight_send();
        let primary = if target_local {
            PrimaryLeg::target_local(
                Some(StepEffect::Submitted),
                StepTargets::unknown(),
                StepReplay::Blocking,
                Application::Uncertain,
            )
        } else {
            PrimaryLeg::new(
                StepEffect::Submitted,
                StepTargets::unknown(),
                StepReplay::Blocking,
                Application::Uncertain,
            )
        };
        let mut record = PartialCommitBuilder::new(primary);
        if target_local {
            record.target_local_outcome(
                Some(StepEffect::Submitted),
                StepTargets::unknown(),
                StepReplay::Blocking,
                Application::NotApplied,
                refusal.clone(),
            );
        } else {
            record.failed_sibling(
                Some(StepEffect::Submitted),
                StepTargets::unknown(),
                StepReplay::Blocking,
                Application::NotApplied,
                refusal.clone(),
            );
        }
        leaf.into_builder()
            .partial_commit(record)
            .try_build()
            .unwrap()
    };
    // Operation-wide, the sibling's permission refusal heads the error and
    // hides the uncertain submission.
    let wide = build(false);
    assert!(matches!(
        wide.recovery(),
        RecoveryClass::NoPermission { .. }
    ));
    let local = build(true);
    assert_eq!(
        local.partial_commit().unwrap().plan().replay,
        ReplaySafety::AfterObservation
    );
    assert_eq!(actions(&local), [ReconcileAction::CheckTarget]);
    assert!(local.partial_commit().unwrap().steps()[0].target_local());
}
#[test]
fn target_local_record_without_a_gate_is_refused() {
    // Only refusals: no gate would leave the no-gate fallback to advise a
    // whole-operation retry from per-target evidence.
    let mut record = PartialCommitBuilder::new(PrimaryLeg::target_local(
        Some(StepEffect::Submitted),
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::NotApplied,
    ));
    record.target_local_outcome(
        Some(StepEffect::Submitted),
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::NotApplied,
        permission_refusal(),
    );
    assert_eq!(
        permission_refusal()
            .into_builder()
            .partial_commit(record)
            .try_build()
            .unwrap_err(),
        AccountErrorBuildError::PartialCommitTargetLocalUngated
    );
}
#[test]
fn partial_commit_survives_into_builder_and_refuses_a_second_record() {
    let error = attach(throttle(), StepReplay::Blocking, StepEffect::Moved);
    let rebuilt = error
        .clone()
        .into_builder()
        .text(DiagnosticText::support_only("decoration"))
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::InFlight,
        )))
        .try_build()
        .unwrap();
    assert_eq!(error.recovery(), rebuilt.recovery());
    assert!(rebuilt.partial_commit().is_some());
    assert_eq!(Application::from_leaf(&rebuilt), Application::NotApplied);
    let second = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    assert_eq!(
        rebuilt
            .into_builder()
            .partial_commit(second)
            .try_build()
            .unwrap_err(),
        AccountErrorBuildError::PartialCommitAlreadyAttached
    );
}
#[test]
fn partial_commit_succeeded_compensation_clears_only_named_steps() {
    let leaf = throttle();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::from_leaf(&leaf),
    ));
    let id = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Blocking,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![id],
        CompensationOutcome::Succeeded,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(error.recovery(), error.leg_recovery());
    assert!(error.partial_commit().unwrap().plan().gating.is_empty());
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let reversed = record.committed(
        StepEffect::Created,
        StepTargets::complete(vec![]),
        StepReplay::Blocking,
    );
    let standing = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Blocking,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![reversed],
        CompensationOutcome::Succeeded,
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        error.partial_commit().unwrap().plan().gating,
        vec![standing]
    );
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Never
    );
    assert_eq!(error.partial_commit().unwrap().steps().len(), 2);
}
#[test]
fn partial_commit_unidentified_blocking_create_gates_before_a_barrier() {
    let leaf = AccountError::unsupported(AccountOperation::Send, Protocol::Graph);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Blocking,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
}
#[test]
fn partial_commit_dedupe_follows_the_record_not_the_table() {
    for (effect, message_id, expected_dedupe) in [
        (StepEffect::Created, None, false),
        (StepEffect::Created, Some(" "), false),
        (StepEffect::Created, Some("draft@example.test"), true),
        (StepEffect::Submitted, Some("draft@example.test"), false),
        (StepEffect::Moved, Some("draft@example.test"), false),
        (StepEffect::Copied, Some("draft@example.test"), false),
        (StepEffect::Deleted, Some("draft@example.test"), false),
    ] {
        let mut targets = StepTargets::unknown();
        if let Some(id) = message_id {
            targets = targets.correlated(TargetCorrelation::MessageId(id.into()));
        }
        let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
        record.committed(effect, targets, StepReplay::Blocking);
        let error = throttle()
            .into_builder()
            .partial_commit(record)
            .try_build()
            .unwrap();
        let plan = error.partial_commit().unwrap().plan();
        assert_eq!(plan.replay, ReplaySafety::Never);
        assert_eq!(
            plan.may_duplicate,
            matches!(effect, StepEffect::Created | StepEffect::Submitted)
        );
        assert_eq!(
            actions(&error).contains(&ReconcileAction::DedupeByClientId),
            expected_dedupe,
            "{effect:?}, {message_id:?}"
        );
    }
    let leaf = classified(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::PartialResponse,
        wire: WireCause::Jmap(JmapMethod::ServerPartialFail),
    });
    assert!(
        matches!(leaf.recovery(),RecoveryClass::Reconcile(a) if a.guidance.actions.contains(&ReconcileAction::DedupeByClientId))
    );
    let error = attach(leaf, StepReplay::Blocking, StepEffect::Moved);
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
}
#[test]
fn partial_commit_uncertain_create_can_locate_a_candidate() {
    let leaf = in_flight_send();
    let record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Created,
        StepTargets::unknown()
            .correlated(TargetCorrelation::MessageId("draft@example.test".into())),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    let plan = error.partial_commit().unwrap().plan();
    assert!(plan.may_duplicate);
    assert_eq!(plan.replay, ReplaySafety::AfterObservation);
    assert_eq!(
        actions(&error),
        [
            ReconcileAction::CheckTarget,
            ReconcileAction::DedupeByClientId
        ]
    );
}
#[test]
fn partial_commit_throttle_observations_cover_every_leg() {
    let leaf = throttle();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let committed = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
        leaf.clone(),
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![committed],
        CompensationOutcome::from_error(leaf.clone()),
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(error.throttle_observations().len(), 3);
    assert_eq!(error.throttle_holds().len(), 3);
    assert_eq!(error.support_internal().partial_commit_chains.len(), 2);
}
#[test]
fn partial_commit_step_ids_past_u16_stay_unique() {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let mut ids = Vec::new();
    for _ in 0..70_000 {
        ids.push(record.committed(
            StepEffect::Updated,
            StepTargets::unknown(),
            StepReplay::Repeatable,
        ));
    }
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![*ids.last().unwrap()],
        CompensationOutcome::Succeeded,
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    let record = error.partial_commit().unwrap();
    for id in ids {
        assert_eq!(record.step(id).unwrap().id(), id);
    }
}
#[test]
fn partial_commit_telemetry_summary_has_no_targets() {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    for _ in 0..3 {
        record.committed(
            StepEffect::Moved,
            StepTargets::complete(vec![TargetRef::new(
                TargetRole::Subject,
                ErrorScope::CloudFile {
                    id: "private-id".into(),
                },
            )]),
            StepReplay::Blocking,
        );
    }
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        error.telemetry_fields().partial_commit.unwrap().committed,
        [(StepEffect::Moved, 3)]
    );
    assert!(
        !serde_json::to_string(&error.telemetry_fields())
            .unwrap()
            .contains("private-id")
    );
    assert!(
        serde_json::to_string(&error.support_consented())
            .unwrap()
            .contains("private-id")
    );
}

fn classified(cause: PrimaryCause) -> AccountError {
    AccountErrorBuilder::new(cause)
        .operation(AccountOperation::Send)
        .try_build()
        .unwrap()
}
#[test]
fn partial_commit_auth_and_permission_legs_stay_barriers() {
    for leaf in [
        classified(PrimaryCause::Auth(AuthCause::Revoked)),
        classified(PrimaryCause::Access(AccessCause::PermissionDenied {
            resource: None,
        })),
    ] {
        let error = attach(leaf.clone(), StepReplay::Blocking, StepEffect::Copied);
        assert_eq!(error.recovery(), leaf.recovery());
    }
}
#[test]
fn partial_commit_unreadable_blocking_leg_requires_a_check() {
    let leaf = AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::ParseFailed,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Jmap,
            detail: None,
        },
    })
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::Acknowledged,
    )))
    .try_build()
    .unwrap();
    // The raise is legal: an Acknowledged unreadable answer is not Unsent.
    assert_eq!(Application::from_leaf(&leaf), Application::NotApplied);
    let record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
    assert!(matches!(
        error.recovery(),
        RecoveryClass::Reconcile(a) if a.reason == ReconcileReason::PartialCompletionSignal
    ));
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Never
    );
}
#[test]
fn partial_commit_unreadable_success_answer_is_uncertain() {
    let leaf = |attempt: AttemptCause| {
        AccountErrorBuilder::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::ParseFailed,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Gmail,
                detail: None,
            },
        })
        .operation(AccountOperation::EventUpdate)
        .push_cause(Cause::Attempt(attempt))
        .try_build()
        .unwrap()
    };
    let unreadable = leaf(AttemptCause::unreadable_success());
    // A decoded answer with a contract defect (an IMAP tagged BAD code, a
    // malformed 400 body) is still a read answer: no claim either way.
    let decoded = leaf(AttemptCause::new(TransmissionState::Acknowledged));
    assert_eq!(unreadable.recovery(), decoded.recovery());
    assert_eq!(Application::from_leaf(&unreadable), Application::Uncertain);
    assert_eq!(Application::from_leaf(&decoded), Application::NotApplied);
    // Declaring the unreadable leg NotApplied is refused, primary and sibling.
    let primary = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplied,
    ));
    assert!(
        unreadable
            .clone()
            .into_builder()
            .partial_commit(primary)
            .try_build()
            .is_err()
    );
    let mut sibling = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&decoded),
    ));
    sibling.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplied,
        unreadable.clone(),
    );
    assert!(
        decoded
            .clone()
            .into_builder()
            .partial_commit(sibling)
            .try_build()
            .is_err()
    );
    assert!(matches!(
        CompensationOutcome::from_error(unreadable.clone()),
        CompensationOutcome::Unconfirmed(_)
    ));
    assert!(matches!(
        CompensationOutcome::from_error(decoded),
        CompensationOutcome::Failed(_)
    ));
    // A Repeatable unreadable primary is residual; recovery stays terminal.
    let error = attach(unreadable, StepReplay::Repeatable, StepEffect::Moved);
    let record = error.partial_commit().unwrap();
    assert_eq!(record.primary().application, Application::Uncertain);
    assert_eq!(record.plan().residual, [StepId(0)]);
    assert_eq!(error.recovery(), &RecoveryClass::ProviderContractViolation);
}
#[test]
fn partial_commit_mixed_sibling_prerequisites_keep_both_in_plan() {
    let leaf = classified(PrimaryCause::Auth(AuthCause::RefreshTransient));
    let conflict = classified(PrimaryCause::State(StateCause::ConcurrencyConflict));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&conflict),
        conflict,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    let plan = error.partial_commit().unwrap().plan();
    assert!(plan.prerequisites.auth_refresh && plan.prerequisites.state_refresh);
    assert!(
        matches!(error.recovery(), RecoveryClass::Retry(a) if a.disposition == RetryDisposition::AfterStateRefresh)
    );
}
#[test]
fn partial_commit_distinct_sibling_directives_are_all_planned() {
    let leaf = classified(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }));
    let sibling = classified(PrimaryCause::State(StateCause::SchemaIncompatible));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.failed_sibling(
        None,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplicable,
        sibling,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(error.partial_commit().unwrap().plan().directives.len(), 2);
}
#[test]
fn partial_commit_directive_does_not_lift_never() {
    let leaf = classified(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }));
    let error = attach(leaf, StepReplay::Blocking, StepEffect::Moved);
    // A committed Blocking step keeps the reconcile at the head: performing
    // the directive and replaying would repeat the move.
    assert!(actions(&error).contains(&ReconcileAction::ObserveOnly));
    assert!(matches!(error.leg_recovery(), RecoveryClass::Engine(_)));
    assert_eq!(error.partial_commit().unwrap().plan().directives.len(), 1);
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Never
    );
}
#[test]
fn partial_commit_gating_leg_keeps_directive_off_the_headline() {
    let leaf = classified(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }));
    let sibling = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause {
        kind: TransportErrorKind::Network,
        message: None,
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::Uncertain,
        sibling,
    );
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::AfterObservation
    );
    assert_eq!(actions(&error), [ReconcileAction::CheckTarget]);
    assert!(matches!(error.leg_recovery(), RecoveryClass::Engine(_)));
}
#[test]
fn partial_commit_terminal_sibling_bars_reassertion() {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    record.failed_sibling(
        None,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplicable,
        AccountError::unsupported(AccountOperation::Send, Protocol::Jmap),
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
}
#[test]
fn partial_commit_permission_barrier_outranks_gating() {
    let permission = classified(PrimaryCause::Access(AccessCause::PermissionDenied {
        resource: None,
    }));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    record.failed_sibling(
        None,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplicable,
        permission,
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert!(matches!(
        error.recovery(),
        RecoveryClass::NoPermission { .. }
    ));
    assert!(!error.partial_commit().unwrap().plan().gating.is_empty());
}
#[test]
fn a_sibling_barrier_heading_the_operation_supplies_its_remediation() {
    let challenged = classified(PrimaryCause::Auth(AuthCause::ReauthorizationRequired {
        challenge: Some(ClaimsChallenge::new(r#"{"access_token":{}}"#)),
    }));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    record.failed_sibling(
        None,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplicable,
        challenged,
    );
    // The primary leg was throttled; its own advice would be RetryLater.
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert!(matches!(error.recovery(), RecoveryClass::AuthLost));
    assert!(matches!(
        error.suggested_remediation(),
        Some(RemediationAction::Reauthorize {
            challenge: Some(challenge),
        }) if challenge.claims() == Ok(r#"{"access_token":{}}"#)
    ));
}
#[test]
fn a_reconciling_partial_response_still_asks_for_the_terminal_claims() {
    // The shape bifrost-net builds when a write may have committed on an
    // earlier attempt and the terminal attempt met a claims challenge: the
    // readback stands, and the challenge rides in the classification prefix.
    let error = AccountErrorBuilder::new(PrimaryCause::Protocol {
        kind: ProtocolErrorKind::PartialResponse,
        wire: WireCause::MalformedResponse {
            protocol: Protocol::Graph,
            detail: None,
        },
    })
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .push_cause(Cause::Auth(AuthCause::ReauthorizationRequired {
        challenge: Some(ClaimsChallenge::new("{}")),
    }))
    .try_build()
    .unwrap();
    assert!(matches!(error.recovery(), RecoveryClass::Reconcile(_)));
    assert!(matches!(
        error.suggested_remediation(),
        Some(RemediationAction::Reauthorize { challenge: Some(_) })
    ));
}
#[test]
fn partial_commit_internal_failure_after_send_is_a_barrier() {
    let leaf = AccountErrorBuilder::new(PrimaryCause::Internal(InternalCause::new(
        InternalErrorKind::Panicked,
        None,
    )))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Submitted,
        StepTargets::unknown(),
        StepReplay::Blocking,
        Application::from_leaf(&leaf),
    ));
    let error = leaf
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert!(actions(&error).contains(&ReconcileAction::ObserveOnly));
}
#[test]
fn partial_commit_projected_retry_keeps_quota_reason() {
    let leaf = classified(PrimaryCause::Server(ServerCause::QuotaExhausted {
        throttle: Default::default(),
        retry_hint: None,
    }));
    let error = attach(leaf, StepReplay::Repeatable, StepEffect::Created);
    assert!(
        matches!(error.recovery(), RecoveryClass::Retry(a) if a.reason == RetryReason::QuotaExhausted)
    );
}
#[test]
fn partial_commit_proven_refusal_survives_every_cleanup_outcome() {
    for leaf in [
        throttle(),
        AccountError::unsupported(AccountOperation::Send, Protocol::Jmap),
    ] {
        for outcome in [
            CompensationOutcome::Succeeded,
            CompensationOutcome::Failed(throttle()),
            CompensationOutcome::Unconfirmed(throttle()),
        ] {
            let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
                StepEffect::Submitted,
                StepTargets::unknown(),
                StepReplay::Blocking,
                Application::from_leaf(&leaf),
            ));
            let id = record.committed(
                StepEffect::Created,
                StepTargets::unknown(),
                StepReplay::Repeatable,
            );
            record.compensation(
                StepEffect::Deleted,
                StepTargets::unknown(),
                vec![id],
                outcome,
            );
            let error = leaf
                .clone()
                .into_builder()
                .partial_commit(record)
                .try_build()
                .unwrap();
            assert_eq!(error.recovery(), leaf.recovery());
        }
    }
}
#[test]
fn partial_commit_effectless_read_after_blocking_create_is_protected() {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.committed(
        StepEffect::Created,
        StepTargets::complete(vec![]),
        StepReplay::Blocking,
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
}

#[test]
fn partial_commit_application_from_leaf_always_validates() {
    let cases = vec![
        PrimaryCause::Transport(TransportCause::new(TransportErrorKind::Network, None)),
        PrimaryCause::Auth(AuthCause::RefreshTransient),
        PrimaryCause::Access(AccessCause::PermissionDenied { resource: None }),
        PrimaryCause::Server(ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: None,
        }),
        PrimaryCause::State(StateCause::CapabilityChanged { delta: None }),
        PrimaryCause::State(StateCause::ConcurrencyConflict),
        PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("bad request"),
        }),
        PrimaryCause::Request(RequestCause::NotFound {
            what: ResourceKind::Message,
            id: None,
            evidence: crate::AbsenceEvidence::Unqualified,
        }),
        PrimaryCause::Request(RequestCause::Unsupported {
            operation: AccountOperation::Send,
        }),
        PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::Jmap(JmapMethod::ServerPartialFail),
        },
        PrimaryCause::Internal(InternalCause::new(InternalErrorKind::Panicked, None)),
    ];
    for cause in cases {
        for attempt in [
            None,
            Some(TransmissionState::Unsent),
            Some(TransmissionState::InFlight),
            Some(TransmissionState::Acknowledged),
        ] {
            for op in [AccountOperation::Send, AccountOperation::UpdateFlags] {
                let mut builder = AccountErrorBuilder::new(cause.clone()).operation(op);
                if let Some(state) = attempt {
                    builder = builder.push_cause(Cause::Attempt(AttemptCause::new(state)));
                }
                let leaf = match builder.try_build() {
                    Ok(e) => e,
                    Err(AccountErrorBuildError::TransportAcknowledged) => continue,
                    Err(e) => panic!("{e}"),
                };
                let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
                    StepEffect::Submitted,
                    StepTargets::unknown(),
                    StepReplay::Blocking,
                    Application::from_leaf(&leaf),
                ));
                let id = record.committed(
                    StepEffect::Created,
                    StepTargets::unknown(),
                    StepReplay::Repeatable,
                );
                record.compensation(
                    StepEffect::Deleted,
                    StepTargets::unknown(),
                    vec![id],
                    CompensationOutcome::from_error(leaf.clone()),
                );
                leaf.into_builder()
                    .partial_commit(record)
                    .try_build()
                    .unwrap();
            }
        }
    }
}
#[test]
fn partial_commit_validation_rejects_inconsistent_records() {
    let build = |record| {
        throttle()
            .into_builder()
            .partial_commit(record)
            .try_build()
            .unwrap_err()
    };
    assert_eq!(
        build(PartialCommitBuilder::new(PrimaryLeg::effectless(
            StepTargets::unknown()
        ))),
        AccountErrorBuildError::PartialCommitEmpty
    );
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.primary.application = Application::NotApplied;
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitApplication { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplicable,
    ));
    record.committed(
        StepEffect::Updated,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitApplication { .. }
    ));
    let leaf = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplied,
        leaf.clone(),
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitApplication { .. }
    ));
    let unsent = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .try_build()
    .unwrap();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::Uncertain,
        unsent.clone(),
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitApplication { .. }
    ));
    for outcome in [
        CompensationOutcome::Failed(leaf),
        CompensationOutcome::Unconfirmed(unsent),
    ] {
        let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
        let id = record.committed(
            StepEffect::Created,
            StepTargets::unknown(),
            StepReplay::Repeatable,
        );
        record.compensation(
            StepEffect::Deleted,
            StepTargets::unknown(),
            vec![id],
            outcome,
        );
        assert!(matches!(
            build(record),
            AccountErrorBuildError::PartialCommitCompensation { .. }
        ));
    }
    for refs in [
        vec![],
        vec![StepId(99)],
        vec![StepId(0)],
        vec![StepId(1), StepId(1)],
    ] {
        let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
        record.committed(
            StepEffect::Created,
            StepTargets::unknown(),
            StepReplay::Repeatable,
        );
        record.compensation(
            StepEffect::Deleted,
            StepTargets::unknown(),
            refs,
            CompensationOutcome::Succeeded,
        );
        assert!(matches!(
            build(record),
            AccountErrorBuildError::PartialCommitCompensation { .. }
        ));
    }
    let nested = attach(throttle(), StepReplay::Repeatable, StepEffect::Updated);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplied,
        nested,
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitNested { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    record.steps[0].effect = None;
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitApplication { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let not_applied = record.failed_sibling(
        Some(StepEffect::Updated),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::NotApplied,
        throttle(),
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![not_applied],
        CompensationOutcome::Succeeded,
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitCompensation { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let created = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    let compensation = record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![created],
        CompensationOutcome::Succeeded,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![compensation],
        CompensationOutcome::Succeeded,
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitCompensation { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let created = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![created],
        CompensationOutcome::Succeeded,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![created],
        CompensationOutcome::Succeeded,
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitCompensation { .. }
    ));
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let created = record.committed(
        StepEffect::Created,
        StepTargets::unknown(),
        StepReplay::Repeatable,
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![created],
        CompensationOutcome::Failed(attach(
            throttle(),
            StepReplay::Repeatable,
            StepEffect::Updated,
        )),
    );
    assert!(matches!(
        build(record),
        AccountErrorBuildError::PartialCommitNested { .. }
    ));
    let record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    assert_eq!(
        throttle()
            .into_builder()
            .partial_commit(record.clone())
            .partial_commit(record)
            .try_build()
            .unwrap_err(),
        AccountErrorBuildError::PartialCommitAlreadyAttached
    );
}
#[test]
fn partial_commit_transport_drop_after_blocking_prefix_reconciles() {
    let leaf = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .operation(AccountOperation::EventUpdate)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let error = attach(leaf, StepReplay::Blocking, StepEffect::Copied);
    assert_eq!(
        error.partial_commit().unwrap().plan().replay,
        ReplaySafety::Never
    );
    assert_eq!(
        actions(&error),
        [ReconcileAction::CheckTarget, ReconcileAction::ObserveOnly]
    );
}
#[test]
fn partial_commit_unconfirmed_cleanup_of_a_gating_leg_is_not_residual() {
    let drop = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    let sibling = record.failed_sibling(
        Some(StepEffect::Created),
        StepTargets::unknown(),
        StepReplay::Repeatable,
        Application::from_leaf(&drop),
        drop.clone(),
    );
    record.compensation(
        StepEffect::Deleted,
        StepTargets::unknown(),
        vec![sibling],
        CompensationOutcome::from_error(drop),
    );
    let error = throttle()
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
    let plan = error.partial_commit().unwrap().plan();
    assert_eq!(plan.gating, vec![sibling]);
    assert!(plan.residual.is_empty());
}
#[test]
fn partial_commit_repeatable_commit_keeps_the_leg_reason() {
    let leaf = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
        TransportErrorKind::Network,
        None,
    )))
    .operation(AccountOperation::Send)
    .push_cause(Cause::Attempt(AttemptCause::new(
        TransmissionState::InFlight,
    )))
    .try_build()
    .unwrap();
    let error = attach(leaf, StepReplay::Repeatable, StepEffect::Created);
    assert!(
        matches!(error.recovery(),RecoveryClass::Reconcile(a) if a.reason==ReconcileReason::TransportDropAfterSend)
    );
}
