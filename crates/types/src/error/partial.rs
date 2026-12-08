//! Historical write effects and operation-level replay safety.
//!
//! The public operation attaches once; its leaf classification stays intact.
//! Successful compensation resolves only the effects it names. Plans describe
//! execution constraints after prerequisites and directives, not continuations.
use super::{
    AccountError, AccountErrorBuildError, AccountErrorKind, AnswerEvidence, AttemptCause,
    EngineDirective, ErrorScope, ReconcileAction, ReconcileAdvice, ReconcileGuidance,
    ReconcileReason, RecoveryClass, RetryAdvice, RetryDisposition, RetryReason, ServerErrorKind,
    TransmissionState,
};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize)]
/// Sequential record-local identity; the primary leg is zero. Serialized as u64.
pub struct StepId(usize);
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize)]
pub enum StepEffect {
    Created,
    Updated,
    Moved,
    Copied,
    MarkedDeleted,
    Deleted,
    Submitted,
    Cancelled,
}
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum StepReplay {
    /// Replay converges, or leaves only a by-product such as an orphan draft.
    Repeatable,
    /// A sibling step can leave a by-product, but its recovery never controls replay
    /// of the intended operation. Unresolved committed or uncertain effects
    /// are reported as residual work.
    AuxiliaryResidual,
    /// Replay duplicates the intended effect, addresses a changed identity, or
    /// violates a precondition this effect made false.
    Blocking,
}
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Application {
    NotApplied,
    Uncertain,
    NotApplicable,
}
impl Application {
    /// Read only the classification prefix: InFlight, an unreadable success
    /// answer, or Reconcile is uncertain.
    ///
    /// `NotApplied` is the absence of evidence that the write landed, not
    /// proof that it did not: a terminal leaf such as `Protocol(MissingField)`
    /// on a decoded answer still reads `NotApplied` here, and producers that
    /// know more raise to `Uncertain` themselves.
    pub fn from_leaf(leaf: &AccountError) -> Self {
        application(leaf.leg_recovery(), leaf.classification_attempt_cause())
    }

    /// Application of an HTTP message submission. A 5xx response can
    /// follow queueing, so users need to observe the outcome before retrying.
    /// Call only on the submission request itself, after any preparation.
    pub fn from_http_submission(leaf: &AccountError, status: Option<u16>) -> Self {
        if leaf.classification_attempt() != Some(TransmissionState::Unsent)
            && status.is_some_and(|status| (500..600).contains(&status))
        {
            Self::Uncertain
        } else {
            Self::from_leaf(leaf)
        }
    }
}
/// The first attempt cause of a classification prefix.
pub(crate) fn first_attempt<'a>(
    mut causes: impl Iterator<Item = &'a super::Cause>,
) -> Option<AttemptCause> {
    causes.find_map(|c| match c {
        super::Cause::Attempt(a) => Some(*a),
        _ => None,
    })
}
fn application(recovery: &RecoveryClass, attempt: Option<AttemptCause>) -> Application {
    let state = attempt.map(|a| a.transmission_state);
    if state == Some(TransmissionState::InFlight)
        || attempt.is_some_and(|a| a.answer == AnswerEvidence::UnreadableSuccess)
        || matches!(recovery, RecoveryClass::Reconcile(_))
    {
        Application::Uncertain
    } else {
        Application::NotApplied
    }
}
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum TargetRole {
    Subject,
    Source,
    Destination,
}
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TargetRef {
    pub role: TargetRole,
    pub scope: ErrorScope,
}
impl TargetRef {
    pub fn new(role: TargetRole, scope: ErrorScope) -> Self {
        Self { role, scope }
    }
}
/// A client-chosen value the leg's target carries, recorded where the
/// server identity of that target is unknown (an uncertain create). It is
/// positive lookup evidence only: a match locates a candidate, while a miss
/// proves nothing (the write may still land, or the server may have
/// rewritten the value), so it never authorizes replay by itself.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum TargetCorrelation {
    /// The RFC 5322 Message-ID the created message was written with, bare
    /// (no angle brackets).
    MessageId(String),
    /// The exact keyword written on a JMAP Email create or import.
    JmapKeyword(String),
}
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
/// Incomplete with no refs means an unknown identity; with refs, at least these.
pub struct StepTargets {
    pub refs: Vec<TargetRef>,
    pub complete: bool,
    /// A client value the target carries; see [`TargetCorrelation`]. Rides
    /// the consented export with the targets, never telemetry.
    pub correlation: Option<TargetCorrelation>,
}
impl StepTargets {
    pub fn complete(refs: Vec<TargetRef>) -> Self {
        Self {
            refs,
            complete: true,
            correlation: None,
        }
    }
    pub fn at_least(refs: Vec<TargetRef>) -> Self {
        Self {
            refs,
            complete: false,
            correlation: None,
        }
    }
    pub fn unknown() -> Self {
        Self::at_least(Vec::new())
    }
    /// These targets, carrying `correlation`.
    pub fn correlated(mut self, correlation: TargetCorrelation) -> Self {
        self.correlation = Some(correlation);
        self
    }
}
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrimaryLeg {
    pub effect: Option<StepEffect>,
    pub targets: StepTargets,
    pub replay: StepReplay,
    pub application: Application,
    /// The leg's error speaks for its own targets only. See
    /// [`PrimaryLeg::target_local`].
    pub target_local: bool,
}
impl PrimaryLeg {
    pub fn new(
        effect: StepEffect,
        targets: StepTargets,
        replay: StepReplay,
        application: Application,
    ) -> Self {
        Self {
            effect: Some(effect),
            targets,
            replay,
            application,
            target_local: false,
        }
    }
    /// A primary leg whose recovery is a disposition of its own targets, not
    /// advice for the operation: one recipient of a multi-recipient SMTP
    /// submission. Its recovery class feeds no directive, prerequisite,
    /// barrier or reconcile action into the plan; the leg contributes only
    /// its application (an uncertain effect still gates replay). A caller
    /// reads each target-local leg's own error to decide per target. A
    /// record holding any target-local leg must keep an unresolved gate.
    pub fn target_local(
        effect: Option<StepEffect>,
        targets: StepTargets,
        replay: StepReplay,
        application: Application,
    ) -> Self {
        Self {
            effect,
            targets,
            replay,
            application,
            target_local: true,
        }
    }
    pub fn effectless(targets: StepTargets) -> Self {
        Self {
            effect: None,
            targets,
            replay: StepReplay::Repeatable,
            application: Application::NotApplicable,
            target_local: false,
        }
    }
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct Step {
    id: StepId,
    effect: Option<StepEffect>,
    targets: StepTargets,
    replay: StepReplay,
    outcome: StepOutcome,
    target_local: bool,
}
impl Step {
    /// Whether this failed leg's error speaks for its own targets only; see
    /// [`PrimaryLeg::target_local`].
    pub fn target_local(&self) -> bool {
        self.target_local
    }
    pub fn id(&self) -> StepId {
        self.id
    }
    pub fn effect(&self) -> Option<StepEffect> {
        self.effect
    }
    pub fn targets(&self) -> &StepTargets {
        &self.targets
    }
    pub fn replay(&self) -> StepReplay {
        self.replay
    }
    pub fn outcome(&self) -> &StepOutcome {
        &self.outcome
    }
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub enum StepOutcome {
    Committed,
    Failed {
        application: Application,
        error: AccountError,
    },
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct Compensation {
    id: StepId,
    reverses: Vec<StepId>,
    effect: StepEffect,
    targets: StepTargets,
    outcome: CompensationOutcome,
}
impl Compensation {
    pub fn id(&self) -> StepId {
        self.id
    }
    pub fn reverses(&self) -> &[StepId] {
        &self.reverses
    }
    pub fn effect(&self) -> StepEffect {
        self.effect
    }
    pub fn targets(&self) -> &StepTargets {
        &self.targets
    }
    pub fn outcome(&self) -> &CompensationOutcome {
        &self.outcome
    }
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub enum CompensationOutcome {
    Succeeded,
    Failed(AccountError),
    Unconfirmed(AccountError),
}
impl CompensationOutcome {
    pub fn from_error(error: AccountError) -> Self {
        // An unreadable success answer does not prove the reversal failed.
        match error.classification_attempt_cause() {
            None => Self::Unconfirmed(error),
            Some(a)
                if a.transmission_state == TransmissionState::InFlight
                    || a.answer == AnswerEvidence::UnreadableSuccess =>
            {
                Self::Unconfirmed(error)
            }
            Some(_) => Self::Failed(error),
        }
    }
}
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum ReplaySafety {
    /// Safe after all prerequisites and directives are fulfilled.
    Safe,
    /// Every gate must conclusively permit replay first.
    AfterObservation,
    /// Neither observation nor performing a directive authorizes replay.
    Never,
}
#[non_exhaustive]
#[derive(Clone, Debug, Default)]
pub struct Prerequisites {
    pub auth_refresh: bool,
    pub state_refresh: bool,
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct PlannedDirective {
    pub directive: EngineDirective,
    pub origins: Vec<StepId>,
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct OperationPlan {
    pub gating: Vec<StepId>,
    pub residual: Vec<StepId>,
    pub replay: ReplaySafety,
    pub prerequisites: Prerequisites,
    pub directives: Vec<PlannedDirective>,
    pub barriers: Vec<(StepId, RecoveryClass)>,
    pub leg_actions: Vec<ReconcileAction>,
    pub may_duplicate: bool,
    has_duplicate_lookup: bool,
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct PartialCommit {
    primary: PrimaryLeg,
    steps: Vec<Step>,
    compensations: Vec<Compensation>,
    plan: OperationPlan,
}
impl PartialCommit {
    pub fn primary(&self) -> &PrimaryLeg {
        &self.primary
    }
    pub fn steps(&self) -> &[Step] {
        &self.steps
    }
    pub fn compensations(&self) -> &[Compensation] {
        &self.compensations
    }
    pub fn plan(&self) -> &OperationPlan {
        &self.plan
    }
    pub fn step(&self, id: StepId) -> Option<&Step> {
        self.steps
            .binary_search_by_key(&id.0, |s| s.id.0)
            .ok()
            .map(|index| &self.steps[index])
    }
    pub(crate) fn builder(&self) -> PartialCommitBuilder {
        PartialCommitBuilder {
            primary: self.primary.clone(),
            steps: self.steps.clone(),
            compensations: self.compensations.clone(),
            next: 1 + self.steps.len() + self.compensations.len(),
        }
    }
}
#[non_exhaustive]
#[derive(Clone, Debug)]
pub struct PartialCommitBuilder {
    primary: PrimaryLeg,
    steps: Vec<Step>,
    compensations: Vec<Compensation>,
    next: usize,
}
impl PartialCommitBuilder {
    pub fn new(primary: PrimaryLeg) -> Self {
        Self {
            primary,
            steps: Vec::new(),
            compensations: Vec::new(),
            next: 1,
        }
    }
    fn allocate(&mut self) -> StepId {
        let id = StepId(self.next);
        self.next += 1;
        id
    }
    pub fn committed(
        &mut self,
        effect: StepEffect,
        targets: StepTargets,
        replay: StepReplay,
    ) -> StepId {
        let id = self.allocate();
        self.steps.push(Step {
            id,
            effect: Some(effect),
            targets,
            replay,
            outcome: StepOutcome::Committed,
            target_local: false,
        });
        id
    }
    /// A failed leg whose recovery is a disposition of its own targets; see
    /// [`PrimaryLeg::target_local`].
    pub fn target_local_outcome(
        &mut self,
        effect: Option<StepEffect>,
        targets: StepTargets,
        replay: StepReplay,
        application: Application,
        error: AccountError,
    ) -> StepId {
        let id = self.failed_sibling(effect, targets, replay, application, error);
        self.steps.last_mut().expect("just pushed").target_local = true;
        id
    }
    pub fn failed_sibling(
        &mut self,
        effect: Option<StepEffect>,
        targets: StepTargets,
        replay: StepReplay,
        application: Application,
        error: AccountError,
    ) -> StepId {
        let id = self.allocate();
        self.steps.push(Step {
            id,
            effect,
            targets,
            replay,
            outcome: StepOutcome::Failed { application, error },
            target_local: false,
        });
        id
    }
    pub fn compensation(
        &mut self,
        effect: StepEffect,
        targets: StepTargets,
        reverses: Vec<StepId>,
        outcome: CompensationOutcome,
    ) -> StepId {
        let id = self.allocate();
        self.compensations.push(Compensation {
            id,
            effect,
            targets,
            reverses,
            outcome,
        });
        id
    }
    pub(crate) fn finish(
        self,
        recovery: &RecoveryClass,
        attempt: Option<AttemptCause>,
        kind: &AccountErrorKind,
    ) -> Result<(PartialCommit, RecoveryClass, Option<StepId>), AccountErrorBuildError> {
        use AccountErrorBuildError as E;
        if self.primary.replay == StepReplay::AuxiliaryResidual {
            return Err(E::PartialCommitApplication { step: StepId(0) });
        }
        validate_leg(
            StepId(0),
            self.primary.effect,
            self.primary.application,
            recovery,
            attempt,
        )?;
        if self.steps.is_empty()
            && self.compensations.is_empty()
            && self.primary.application != Application::Uncertain
        {
            return Err(E::PartialCommitEmpty);
        }
        for step in &self.steps {
            if let StepOutcome::Failed { application, error } = &step.outcome {
                if error.partial_commit().is_some() {
                    return Err(E::PartialCommitNested { step: step.id });
                }
                validate_leg(
                    step.id,
                    step.effect,
                    *application,
                    error.recovery(),
                    error.classification_attempt_cause(),
                )?;
            } else if step.effect.is_none() {
                return Err(E::PartialCommitApplication { step: step.id });
            }
        }
        let mut claimed = Vec::new();
        for c in &self.compensations {
            let invalid = || E::PartialCommitCompensation { compensation: c.id };
            if c.reverses.is_empty() {
                return Err(invalid());
            }
            for id in &c.reverses {
                let valid = if *id == StepId(0) {
                    self.primary.effect.is_some()
                        && self.primary.application == Application::Uncertain
                } else {
                    self.steps.iter().any(|s| {
                        s.id == *id
                            && s.effect.is_some()
                            && !matches!(
                                s.outcome,
                                StepOutcome::Failed {
                                    application: Application::NotApplied,
                                    ..
                                }
                            )
                    })
                };
                if !valid || claimed.contains(id) {
                    return Err(invalid());
                }
                claimed.push(*id);
            }
            if let CompensationOutcome::Failed(e) | CompensationOutcome::Unconfirmed(e) = &c.outcome
            {
                if e.partial_commit().is_some() {
                    return Err(E::PartialCommitNested { step: c.id });
                }
                if matches!(&c.outcome, CompensationOutcome::Failed(_))
                    && (e.classification_attempt() == Some(TransmissionState::InFlight)
                        || e.classification_attempt_cause()
                            .is_some_and(|a| a.answer == AnswerEvidence::UnreadableSuccess))
                    || matches!(&c.outcome, CompensationOutcome::Unconfirmed(_))
                        && e.classification_attempt() == Some(TransmissionState::Unsent)
                {
                    return Err(invalid());
                }
            }
        }
        let mut record = PartialCommit {
            primary: self.primary,
            steps: self.steps,
            compensations: self.compensations,
            plan: OperationPlan {
                gating: Vec::new(),
                residual: Vec::new(),
                replay: ReplaySafety::Safe,
                prerequisites: Prerequisites::default(),
                directives: Vec::new(),
                barriers: Vec::new(),
                leg_actions: Vec::new(),
                may_duplicate: false,
                has_duplicate_lookup: false,
            },
        };
        record.derive_plan(recovery);
        let has_target_local =
            record.primary.target_local || record.steps.iter().any(|s| s.target_local);
        if has_target_local && record.plan.gating.is_empty() {
            return Err(E::PartialCommitTargetLocalUngated);
        }
        let (projected, headline) = record.project(recovery, kind);
        Ok((record, projected, headline))
    }
}
fn validate_leg(
    id: StepId,
    effect: Option<StepEffect>,
    declared: Application,
    recovery: &RecoveryClass,
    attempt: Option<AttemptCause>,
) -> Result<(), AccountErrorBuildError> {
    let invalid = if effect.is_none() {
        declared != Application::NotApplicable
    } else {
        declared == Application::NotApplicable
            || declared == Application::NotApplied
                && application(recovery, attempt) == Application::Uncertain
            || declared == Application::Uncertain
                && application(recovery, attempt) == Application::NotApplied
                && attempt.map(|a| a.transmission_state) == Some(TransmissionState::Unsent)
    };
    if invalid {
        Err(AccountErrorBuildError::PartialCommitApplication { step: id })
    } else {
        Ok(())
    }
}
fn push_unique<T: PartialEq>(items: &mut Vec<T>, value: T) {
    if !items.contains(&value) {
        items.push(value);
    }
}
impl OperationPlan {
    fn record_duplicate_risk(&mut self, effect: Option<StepEffect>, targets: &StepTargets) {
        self.may_duplicate |= matches!(effect, Some(StepEffect::Created | StepEffect::Submitted));
        // A create correlation can locate a candidate draft. Submission acceptance
        // requires evidence of its own so the user can avoid sending twice.
        self.has_duplicate_lookup |= matches!(
            (effect, &targets.correlation),
            (Some(StepEffect::Created), Some(TargetCorrelation::MessageId(id) | TargetCorrelation::JmapKeyword(id)))
                if !id.trim().is_empty()
        );
    }
}
impl PartialCommit {
    /// Steps and legs a `Succeeded` compensation names.
    fn resolved(&self) -> Vec<StepId> {
        self.compensations
            .iter()
            .filter(|c| matches!(c.outcome, CompensationOutcome::Succeeded))
            .flat_map(|c| c.reverses.iter().copied())
            .collect()
    }
    /// Any unresolved committed `Blocking` step: the effect happened and
    /// observation cannot undo it.
    fn outstanding_blocking(&self, resolved: &[StepId]) -> bool {
        self.steps.iter().any(|s| {
            matches!(s.outcome, StepOutcome::Committed)
                && s.replay == StepReplay::Blocking
                && !resolved.contains(&s.id)
        })
    }
    fn derive_plan(&mut self, primary_recovery: &RecoveryClass) {
        let resolved = self.resolved();
        let blocking = self.outstanding_blocking(&resolved);
        let p = &mut self.plan;
        let mut legs = vec![(
            StepId(0),
            self.primary.effect,
            &self.primary.targets,
            self.primary.replay,
            self.primary.application,
            primary_recovery,
            self.primary.target_local,
        )];
        for s in &self.steps {
            if let StepOutcome::Failed { application, error } = &s.outcome {
                legs.push((
                    s.id,
                    s.effect,
                    &s.targets,
                    s.replay,
                    *application,
                    error.recovery(),
                    s.target_local,
                ));
            }
        }
        for (id, effect, targets, replay, app, r, target_local) in legs {
            if replay == StepReplay::AuxiliaryResidual {
                if effect.is_some() && app == Application::Uncertain && !resolved.contains(&id) {
                    push_unique(&mut p.residual, id);
                }
                continue;
            }
            // A target-local leg's recovery is its target's disposition (one
            // SMTP recipient refused for policy), not advice for the
            // operation. Only its application below reaches the plan.
            match r {
                _ if target_local => {}
                RecoveryClass::Engine(d) => {
                    if let Some(entry) = p.directives.iter_mut().find(|entry| entry.directive == *d)
                    {
                        entry.origins.push(id);
                    } else {
                        p.directives.push(PlannedDirective {
                            directive: d.clone(),
                            origins: vec![id],
                        });
                    }
                }
                RecoveryClass::Retry(a) => {
                    p.prerequisites.auth_refresh |=
                        a.disposition == RetryDisposition::AfterAuthRefresh;
                    p.prerequisites.state_refresh |=
                        a.disposition == RetryDisposition::AfterStateRefresh;
                }
                RecoveryClass::Reconcile(a) => {
                    if a.reason == ReconcileReason::InternalFailureAfterSend {
                        p.barriers.push((id, RecoveryClass::InternalFailure));
                    }
                    if effect.is_some() && !resolved.contains(&id) {
                        push_unique(&mut p.gating, id);
                        for action in &a.guidance.actions {
                            // Dedupe follows recorded effects, never the leaf's operation table.
                            if !matches!(
                                action,
                                ReconcileAction::CheckTarget | ReconcileAction::DedupeByClientId
                            ) {
                                push_unique(&mut p.leg_actions, *action);
                            }
                        }
                    }
                }
                _ => p.barriers.push((id, r.clone())),
            }
            if effect.is_some() && app == Application::Uncertain && !resolved.contains(&id) {
                if !p.gating.contains(&id) {
                    match replay {
                        StepReplay::Blocking => push_unique(&mut p.gating, id),
                        StepReplay::Repeatable | StepReplay::AuxiliaryResidual => {
                            push_unique(&mut p.residual, id);
                        }
                    }
                }
                if replay == StepReplay::Blocking {
                    p.record_duplicate_risk(effect, targets);
                }
            }
        }
        for s in &self.steps {
            if resolved.contains(&s.id) {
                continue;
            }
            if !matches!(s.outcome, StepOutcome::Committed) {
                continue;
            }
            if s.replay == StepReplay::AuxiliaryResidual {
                push_unique(&mut p.residual, s.id);
            }
            if s.replay == StepReplay::Blocking {
                if !s.targets.complete {
                    push_unique(&mut p.gating, s.id);
                }
                p.record_duplicate_risk(s.effect, &s.targets);
            }
        }
        for c in &self.compensations {
            if !matches!(c.outcome, CompensationOutcome::Unconfirmed(_)) {
                continue;
            }
            for id in &c.reverses {
                if resolved.contains(id) {
                    continue;
                }
                let replay = if *id == StepId(0) {
                    self.primary.replay
                } else {
                    self.steps
                        .iter()
                        .find(|s| s.id == *id)
                        .expect("validated compensation")
                        .replay
                };
                match replay {
                    StepReplay::Blocking => push_unique(&mut p.gating, *id),
                    // A leg already gating stays gating; it is never also residual.
                    StepReplay::Repeatable | StepReplay::AuxiliaryResidual
                        if !p.gating.contains(id) =>
                    {
                        push_unique(&mut p.residual, *id);
                    }
                    StepReplay::Repeatable | StepReplay::AuxiliaryResidual => {}
                }
            }
        }
        p.gating.sort_by_key(|id| id.0);
        p.residual.sort_by_key(|id| id.0);
        p.replay = if blocking || !p.barriers.is_empty() {
            ReplaySafety::Never
        } else if !p.gating.is_empty() {
            ReplaySafety::AfterObservation
        } else {
            ReplaySafety::Safe
        };
    }
    /// The failure the operation's error should be read as, and the leg whose
    /// barrier heads it when one does. Remediation follows that leg: the
    /// headline recovery is that leg's, so its advice (including a claims
    /// challenge to sign in with) must be the operation's too.
    fn project(
        &self,
        leaf: &RecoveryClass,
        kind: &AccountErrorKind,
    ) -> (RecoveryClass, Option<StepId>) {
        let p = &self.plan;
        if let Some((id, r)) = p.barriers.iter().find(|(_, r)| {
            matches!(
                r,
                RecoveryClass::AuthLost
                    | RecoveryClass::ProxyCredentialsRejected
                    | RecoveryClass::NeedsAdminConsent { .. }
                    | RecoveryClass::NeedsPolicyChange
                    | RecoveryClass::NoPermission { .. }
            )
        }) {
            return (r.clone(), Some(*id));
        }
        let blocking = self.outstanding_blocking(&self.resolved());
        // An engine directive heads the operation only while no recorded
        // effect stands in the way of the retry it implies. When a committed
        // step could duplicate on replay (an unresolved Blocking commit) or a
        // leg gates the retry, a caller that performed the directive and then
        // reissued the operation would repeat the committed effect - an IMAP
        // thread add whose live copy landed in Archive while a stale-epoch leg
        // asks for a restart of INBOX would copy the live message twice. An
        // enterprise user expects no duplicate, so the headline stays the
        // reconcile and the directive remains visible through the failed
        // leg's leg_recovery() and plan().directives.
        if let Some(d) = p.directives.first()
            && p.gating.is_empty()
            && !blocking
        {
            return (RecoveryClass::Engine(d.directive.clone()), None);
        }
        // A target-local leg's advice speaks for its target, so neither its
        // timing nor its reconcile reason heads the operation.
        let (retry_hint, throttle_scope) = match leaf {
            _ if self.primary.target_local => (None, None),
            RecoveryClass::Retry(a) => (a.retry_hint, a.throttle_scope),
            RecoveryClass::Reconcile(a) => (a.retry_hint, a.throttle_scope),
            _ => (None, None),
        };
        if !p.gating.is_empty() || p.barriers.is_empty() && p.replay == ReplaySafety::Never {
            let reason = if blocking {
                ReconcileReason::PartialCommit
            } else {
                p.gating
                    .iter()
                    .find_map(|id| {
                        let r = if *id == StepId(0) {
                            (!self.primary.target_local).then_some(leaf)
                        } else {
                            self.step(*id).and_then(|s| match &s.outcome {
                                StepOutcome::Failed { error, .. } if !s.target_local => {
                                    Some(error.recovery())
                                }
                                _ => None,
                            })
                        };
                        match r {
                            Some(RecoveryClass::Reconcile(a)) => Some(a.reason),
                            _ => None,
                        }
                    })
                    .unwrap_or(ReconcileReason::PartialCompletionSignal)
            };
            let mut actions = vec![ReconcileAction::CheckTarget];
            for a in &p.leg_actions {
                push_unique(&mut actions, *a);
            }
            if p.has_duplicate_lookup {
                push_unique(&mut actions, ReconcileAction::DedupeByClientId);
            }
            if p.replay == ReplaySafety::Never {
                push_unique(&mut actions, ReconcileAction::ObserveOnly);
            }
            return (
                RecoveryClass::Reconcile(ReconcileAdvice {
                    reason,
                    guidance: ReconcileGuidance { actions },
                    retry_hint,
                    throttle_scope,
                }),
                None,
            );
        }
        if let Some((id, r)) = p.barriers.first() {
            return (r.clone(), Some(*id));
        }
        let reason = match leaf {
            RecoveryClass::Retry(a) => a.reason,
            _ => match kind {
                AccountErrorKind::Server(ServerErrorKind::RateLimited) => RetryReason::RateLimited,
                AccountErrorKind::Server(ServerErrorKind::QuotaExhausted) => {
                    RetryReason::QuotaExhausted
                }
                AccountErrorKind::Server(
                    ServerErrorKind::Unavailable | ServerErrorKind::Error { .. },
                ) => RetryReason::ServerUnavailable,
                _ => RetryReason::Transport,
            },
        };
        let retry = RecoveryClass::Retry(RetryAdvice::new(
            if p.prerequisites.state_refresh {
                RetryDisposition::AfterStateRefresh
            } else if p.prerequisites.auth_refresh {
                RetryDisposition::AfterAuthRefresh
            } else {
                RetryDisposition::SameRequest
            },
            retry_hint,
            reason,
            throttle_scope,
        ));
        (retry, None)
    }

    /// The error a non-primary leg failed with: a failed step, or a failed or
    /// unconfirmed compensation.
    pub(crate) fn leg_error(&self, id: StepId) -> Option<&AccountError> {
        if let Some(step) = self.step(id) {
            return match &step.outcome {
                StepOutcome::Failed { error, .. } => Some(error),
                _ => None,
            };
        }
        self.compensations
            .iter()
            .find(|c| c.id == id)
            .and_then(|c| match &c.outcome {
                CompensationOutcome::Failed(e) | CompensationOutcome::Unconfirmed(e) => Some(e),
                _ => None,
            })
    }
}

#[non_exhaustive]
#[derive(Clone, Debug, Serialize)]
pub struct PartialCommitTelemetry {
    pub committed: Vec<(StepEffect, u32)>,
    pub primary_application: Application,
    pub sibling_count: u32,
    pub compensations: Vec<(&'static str, u32)>,
    pub replay: ReplaySafety,
    pub leg_recovery: &'static str,
}
#[non_exhaustive]
#[derive(Clone, Debug, Serialize)]
pub struct PartialCommitExport<'a> {
    pub primary: StepExport<'a>,
    pub steps: Vec<StepExport<'a>>,
    pub compensations: Vec<CompensationExport<'a>>,
}
#[non_exhaustive]
#[derive(Clone, Debug, Serialize)]
pub struct StepExport<'a> {
    pub id: StepId,
    pub effect: Option<StepEffect>,
    pub targets: &'a StepTargets,
    pub replay: StepReplay,
    /// `None` for a committed step: it applied, so no failed-leg application
    /// exists. `NotApplicable` is reserved for effectless failed legs.
    pub application: Option<Application>,
    pub outcome: &'static str,
    /// The leg's error speaks for its own targets only.
    pub target_local: bool,
}
#[non_exhaustive]
#[derive(Clone, Debug, Serialize)]
pub struct CompensationExport<'a> {
    pub id: StepId,
    pub effect: StepEffect,
    pub targets: &'a StepTargets,
    pub reverses: &'a [StepId],
    pub outcome: &'static str,
}
fn count<T: PartialEq>(counts: &mut Vec<(T, u32)>, value: T) {
    if let Some((_, n)) = counts.iter_mut().find(|(key, _)| *key == value) {
        *n = n.saturating_add(1);
    } else {
        counts.push((value, 1));
    }
}
fn compensation_label(outcome: &CompensationOutcome) -> &'static str {
    match outcome {
        CompensationOutcome::Succeeded => "succeeded",
        CompensationOutcome::Failed(_) => "failed",
        CompensationOutcome::Unconfirmed(_) => "unconfirmed",
    }
}
impl PartialCommit {
    pub(crate) fn telemetry(&self, recovery: &RecoveryClass) -> PartialCommitTelemetry {
        let mut committed = Vec::new();
        let mut sibling_count = 0u32;
        for s in &self.steps {
            match s.outcome {
                StepOutcome::Committed => {
                    if let Some(effect) = s.effect {
                        count(&mut committed, effect);
                    }
                }
                StepOutcome::Failed { .. } => sibling_count = sibling_count.saturating_add(1),
            }
        }
        let mut compensations = Vec::new();
        for c in &self.compensations {
            count(&mut compensations, compensation_label(&c.outcome));
        }
        PartialCommitTelemetry {
            committed,
            primary_application: self.primary.application,
            sibling_count,
            compensations,
            replay: self.plan.replay,
            leg_recovery: super::account_error::recovery_discriminant(recovery),
        }
    }
    pub(crate) fn export(&self) -> PartialCommitExport<'_> {
        PartialCommitExport {
            primary: StepExport {
                id: StepId(0),
                effect: self.primary.effect,
                targets: &self.primary.targets,
                replay: self.primary.replay,
                application: Some(self.primary.application),
                outcome: "failed",
                target_local: self.primary.target_local,
            },
            steps: self
                .steps
                .iter()
                .map(|s| StepExport {
                    id: s.id,
                    effect: s.effect,
                    targets: &s.targets,
                    replay: s.replay,
                    application: match s.outcome {
                        StepOutcome::Committed => None,
                        StepOutcome::Failed { application, .. } => Some(application),
                    },
                    outcome: match s.outcome {
                        StepOutcome::Committed => "committed",
                        StepOutcome::Failed { .. } => "failed",
                    },
                    target_local: s.target_local,
                })
                .collect(),
            compensations: self
                .compensations
                .iter()
                .map(|c| CompensationExport {
                    id: c.id,
                    effect: c.effect,
                    targets: &c.targets,
                    reverses: &c.reverses,
                    outcome: compensation_label(&c.outcome),
                })
                .collect(),
        }
    }
    pub(crate) fn chains(&self) -> Vec<(StepId, Vec<super::cause::CauseSummary<'_>>)> {
        self.steps
            .iter()
            .filter_map(|s| match &s.outcome {
                StepOutcome::Failed { error, .. } => Some((s.id, error)),
                _ => None,
            })
            .chain(self.compensations.iter().filter_map(|c| match &c.outcome {
                CompensationOutcome::Failed(e) | CompensationOutcome::Unconfirmed(e) => {
                    Some((c.id, e))
                }
                _ => None,
            }))
            .map(|(id, e)| (id, e.chain().iter().map(super::Cause::summary).collect()))
            .collect()
    }
}

#[cfg(test)]
#[path = "partial_tests.rs"]
mod tests;
