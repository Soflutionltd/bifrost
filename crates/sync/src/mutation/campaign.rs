//! Campaign state and synchronous mutation transitions.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

use crate::engine_errors::mutation_outcome_contract_failure;
use crate::error::Error;
#[cfg(test)]
use bifrost_types::CursorScope;
use bifrost_types::{
    Account, AccountError, AccountId, EngineDirective, ItemOutcome, MembershipScope,
    MutationSuccess, ReconcileAction, RetryAdvice,
};

/// Owns campaign-wide accounting, execution identities and retry allowance.
/// The driver retains provider futures and admission guards. Keeping transitions
/// here prevents a cleanup exit from silently dropping a user's selected target.
pub(crate) struct Campaign {
    op: BulkPipelineOp,
    /// Distinct selected targets in first-occurrence order; the report's order.
    order: Vec<bifrost_types::ObjectId>,
    expected_versions: HashMap<bifrost_types::ObjectId, bifrost_types::ServerVersion>,
    retry_slots: usize,
    retry_owners: HashSet<bifrost_types::ObjectId>,
    identities: HashMap<bifrost_types::ThrottleKey, usize>,
    cohorts: Vec<MutationCohort>,
    outcomes: HashMap<bifrost_types::ObjectId, MutationBucket>,
    acknowledged_moves: HashMap<bifrost_types::ObjectId, Option<bifrost_types::ObjectId>>,
    effects: HashMap<bifrost_types::ObjectId, bifrost_types::MutationEffect>,
    /// Targets whose latest provider answer was an explicit `Failed`.
    refused: HashSet<bifrost_types::ObjectId>,
    /// Targets some submission round ended without answering.
    ever_unanswered: HashSet<bifrost_types::ObjectId>,
    partial_commit_observations: Vec<super::PartialCommitObservation>,
    dedupe_count: u64,
    forwarded_directives: HashMap<bifrost_types::EngineDirectiveIdentity, Option<crate::Stamp>>,
    first_error: Option<Error>,
    caller_conflict: Option<Error>,
    /// The first directive that stopped writes, including for other cohorts.
    engine_block: Option<AccountError>,
    /// Errors for terminal refusals and target-specific engine blocks.
    target_errors: HashMap<bifrost_types::ObjectId, AccountError>,
    cursor: usize,
    max_retries: u32,
}

pub(crate) enum CampaignAction {
    Ready {
        cohort: usize,
        targets: Vec<bifrost_types::ObjectId>,
    },
    WaitUntil(tokio::time::Instant),
    Complete,
}

/// Accounting for one provider submission; answers cannot cross rounds.
pub(crate) struct Submission {
    targets: Vec<bifrost_types::ObjectId>,
    submitted: HashSet<bifrost_types::ObjectId>,
    answered: HashSet<bifrost_types::ObjectId>,
    stopped: HashSet<bifrost_types::ObjectId>,
    taken: Arc<std::sync::Mutex<HashSet<bifrost_types::ObjectId>>>,
    retry_ids: Vec<bifrost_types::ObjectId>,
    reconcile_at: tokio::time::Instant,
    stream_termination_advice: Option<RetryAdvice>,
    item_retry_advice: Option<RetryAdvice>,
    directives: Vec<crate::ReopenRequest>,
    attribution: Option<(
        crate::types::AccountGeneration,
        Arc<crate::cursor::CursorRegistry>,
    )>,
    terminated: bool,
}

impl Submission {
    fn new(targets: Vec<bifrost_types::ObjectId>, reconcile_at: tokio::time::Instant) -> Self {
        Self {
            submitted: targets.iter().cloned().collect(),
            targets,
            answered: HashSet::new(),
            stopped: HashSet::new(),
            taken: Arc::default(),
            retry_ids: Vec::new(),
            reconcile_at,
            stream_termination_advice: None,
            item_retry_advice: None,
            directives: Vec::new(),
            attribution: None,
            terminated: false,
        }
    }
    pub(crate) fn track_input<T: Send + 'static>(
        &self,
        targets: Vec<T>,
        stop: bifrost_types::BulkStop,
        id: impl Fn(&T) -> &bifrost_types::ObjectId + Send + 'static,
    ) -> bifrost_types::AccountStream<T> {
        let taken = Arc::clone(&self.taken);
        let mut targets = targets.into_iter();
        Box::pin(futures::stream::poll_fn(move |_| {
            let mut taken = taken.lock().expect("bulk handoff");
            // Keep the stop check and recording under one lock so a final
            // snapshot after stop includes any handoff that won the race.
            let target = if stop.is_stopped() {
                None
            } else {
                targets.next()
            };
            if let Some(target) = &target {
                taken.insert(id(target).clone());
            }
            std::task::Poll::Ready(target)
        }))
    }

    pub(crate) fn attribute_to(
        &mut self,
        generation: crate::types::AccountGeneration,
        cursors: Arc<crate::cursor::CursorRegistry>,
    ) {
        self.attribution = Some((generation, cursors));
    }

    fn record_directive(
        &mut self,
        forwarded: &mut HashMap<bifrost_types::EngineDirectiveIdentity, Option<crate::Stamp>>,
        directive: &EngineDirective,
        error: AccountError,
    ) {
        let scope = directive.target_scope();
        // The action can keep streaming after this verdict. A folder
        // restored during that time must not inherit the refusal.
        let stamp = self.attribution.as_ref().map_or(
            crate::Stamp::Unattributed,
            |(generation, cursors)| {
                crate::Stamp::at_receipt(*generation, cursors, scope.as_ref(), &error)
            },
        );
        if should_forward_engine_recovery(forwarded, directive, stamp) {
            self.directives.push(crate::ReopenRequest::Recovery {
                scope,
                error,
                stamp,
            });
        }
    }
}

impl Campaign {
    pub(crate) fn new(
        targets: BulkTargets,
        op: BulkPipelineOp,
        account: &dyn Account,
        account_id: &AccountId,
        vendor: &super::IdempotencyVendor,
        protocol: bifrost_types::ProtocolKind,
        config: &crate::types::EngineConfig,
    ) -> Self {
        let BulkTargets {
            ids: targets,
            expected_versions,
        } = targets;
        let retry_owners = HashSet::new();
        let mut identities = HashMap::new();
        let mut cohorts = Vec::new();
        let mut seen = HashSet::new();
        let mut order = Vec::new();
        // Ruling (wave 7): a user who selected one message twice expects it
        // changed once, not an error. Duplicates are dropped here, first
        // occurrence wins, so each distinct ObjectId is submitted and answered
        // once per round; that is what lets the per-round answer check below
        // treat a repeated answer as a provider contract violation.
        for id in targets.into_iter().filter(|id| seen.insert(id.clone())) {
            order.push(id.clone());
            route_target(
                &mut cohorts,
                &mut identities,
                account,
                account_id,
                id,
                &op,
                vendor,
                protocol,
            );
        }
        Self {
            op,
            order,
            expected_versions,
            retry_slots: config.mutation.retry_queue_cap,
            retry_owners,
            identities,
            cohorts,
            outcomes: HashMap::new(),
            acknowledged_moves: HashMap::new(),
            effects: HashMap::new(),
            refused: HashSet::new(),
            ever_unanswered: HashSet::new(),
            partial_commit_observations: Vec::new(),
            dedupe_count: 0,
            forwarded_directives: HashMap::new(),
            first_error: None,
            caller_conflict: None,
            engine_block: None,
            target_errors: HashMap::new(),
            cursor: 0,
            max_retries: config.mutation_max_retries,
        }
    }

    pub(crate) fn aborting(&self) -> bool {
        self.first_error.is_some()
    }
    pub(crate) fn blocked(&self) -> bool {
        self.engine_block.is_some()
    }
    pub(crate) fn fail(&mut self, error: Error) {
        self.first_error.get_or_insert(error);
    }
    pub(crate) fn operation(&self) -> &BulkPipelineOp {
        &self.op
    }
    pub(crate) fn expected_version(
        &self,
        id: &bifrost_types::ObjectId,
    ) -> Option<&bifrost_types::ServerVersion> {
        self.expected_versions.get(id)
    }
    #[cfg(test)]
    pub(crate) fn key(&self, index: usize) -> crate::mutation::idempotency::IdempotencyKey {
        self.cohorts[index].key.clone()
    }
    pub(crate) fn is_readback(&self, index: usize) -> bool {
        self.cohorts[index].phase == CohortPhase::Readback
    }
    pub(crate) fn hold_action(&mut self, index: usize, until: tokio::time::Instant) {
        let cohort = &mut self.cohorts[index];
        if cohort.phase == CohortPhase::Readback {
            cohort.reconcile_at = cohort.reconcile_at.max(until);
        } else {
            cohort.retry_at = cohort.retry_at.max(until);
        }
    }
    pub(crate) fn declaration_matches(
        &mut self,
        index: usize,
        targets: &[bifrost_types::ObjectId],
        account: &dyn Account,
        account_id: &AccountId,
    ) -> bool {
        // Admission can span a replacement account. Every unsent target must
        // still belong to this cohort before we use its execution identity;
        // one unchanged sibling cannot authorize a target whose routing moved.
        self.cohorts[index].submitted()
            || targets.iter().all(|id| {
                cohort_identity(
                    &mut self.identities,
                    campaign_keys(account, account_id, std::slice::from_ref(id), &self.op),
                ) == self.cohorts[index].identity
            })
    }
    pub(crate) fn readback_targets(
        &mut self,
        index: usize,
        targets: Vec<bifrost_types::ObjectId>,
    ) -> Vec<bifrost_types::ObjectId> {
        // Observation cannot establish that a caller's precondition ever held.
        let targets = targets
            .into_iter()
            .filter(|id| {
                if self.expected_versions.contains_key(id) {
                    self.outcomes.insert(id.clone(), MutationBucket::Unresolved);
                    false
                } else {
                    true
                }
            })
            .collect::<Vec<_>>();
        if targets.is_empty() {
            self.cohorts[index].finish();
        }
        targets
    }
    pub(crate) fn readback_target(&self) -> crate::mutation::readback::ReadbackTarget<'_> {
        use crate::mutation::readback::ReadbackTarget;
        match &self.op {
            BulkPipelineOp::SetFlags(flags) => ReadbackTarget::Flags(flags),
            BulkPipelineOp::Move { destination, .. } => ReadbackTarget::Move(destination),
            BulkPipelineOp::Destroy => ReadbackTarget::Destroy,
        }
    }

    pub(crate) fn observe_readback(
        &mut self,
        index: usize,
        remaining: Vec<bifrost_types::ObjectId>,
        report: Option<crate::mutation::readback::ReadbackReport>,
        reassertion: &bifrost_types::MutationReassertion,
    ) -> Vec<crate::ReopenRequest> {
        let mut directives = Vec::new();
        if let Some(report) = report {
            for (error, stamp) in report.engine_failures {
                self.engine_block.get_or_insert_with(|| error.clone());
                if let bifrost_types::RecoveryClass::Engine(directive) = error.recovery()
                    && should_forward_engine_recovery(
                        &mut self.forwarded_directives,
                        directive,
                        stamp,
                    )
                {
                    directives.push(crate::ReopenRequest::Recovery {
                        scope: directive.target_scope(),
                        error,
                        stamp,
                    });
                }
            }
            if let Some(error) = report.termination {
                self.first_error.get_or_insert(error);
            }
            self.read_back(index, remaining, Some(&report.objects), reassertion);
        } else {
            self.read_back(index, remaining, None, reassertion);
        }
        directives
    }

    pub(crate) fn begin_submission(
        &mut self,
        index: usize,
        remaining: &mut Vec<bifrost_types::ObjectId>,
        reassertion: &bifrost_types::MutationReassertion,
    ) -> Option<Submission> {
        // A reopen can replace the account while admission is pending.
        remaining.retain(|id| {
            if matches!(self.outcomes.get(id), Some(MutationBucket::ReadyReassert))
                && (self.first_error.is_some()
                    || self.engine_block.is_some()
                    || !reassertion_declared(&self.op, reassertion))
            {
                // The observation stands whatever stopped the reassertion: a
                // block does not turn an observed mismatch into unsent work.
                self.outcomes.insert(id.clone(), MutationBucket::Mismatched);
                false
            } else {
                true
            }
        });
        if remaining.is_empty() {
            self.cohorts[index].finish();
            return None;
        }
        self.cohorts[index].phase = CohortPhase::Submitted;
        Some(Submission::new(
            remaining.clone(),
            self.cohorts[index].reconcile_at,
        ))
    }

    pub(crate) fn reroute_unsent(
        &mut self,
        account: &dyn Account,
        account_id: &AccountId,
        vendor: &super::IdempotencyVendor,
        protocol: bifrost_types::ProtocolKind,
    ) {
        let mut reroute = Vec::new();
        for cohort in &mut self.cohorts {
            if !cohort.submitted() && !cohort.done() {
                cohort.remaining.retain(|id| {
                    let identity = cohort_identity(
                        &mut self.identities,
                        campaign_keys(account, account_id, std::slice::from_ref(id), &self.op),
                    );
                    if identity == cohort.identity {
                        true
                    } else {
                        reroute.push(id.clone());
                        false
                    }
                });
                cohort.targets = cohort.remaining.clone();
                if cohort.remaining.is_empty() {
                    cohort.finish();
                }
            }
        }
        for id in reroute {
            route_target(
                &mut self.cohorts,
                &mut self.identities,
                account,
                account_id,
                id,
                &self.op,
                vendor,
                protocol,
            );
        }
    }

    pub(crate) fn prepare_cleanup(&mut self) {
        for cohort in self.cohorts.iter_mut().filter(|cohort| !cohort.done()) {
            if !cohort.submitted() {
                for id in &cohort.targets {
                    self.outcomes.insert(
                        id.clone(),
                        if self.first_error.is_some() {
                            MutationBucket::PendingRetry
                        } else {
                            MutationBucket::BlockedByEngine
                        },
                    );
                }
                cohort.finish();
                continue;
            }
            for id in &cohort.targets {
                if matches!(self.outcomes.get(id), Some(MutationBucket::ReadyReassert)) {
                    // Keep the observation; see `begin_submission`.
                    self.outcomes.insert(id.clone(), MutationBucket::Mismatched);
                }
            }
            if self.engine_block.is_some() && self.first_error.is_none() {
                for id in &cohort.targets {
                    if matches!(self.outcomes.get(id), Some(MutationBucket::PendingRetry)) {
                        self.outcomes
                            .insert(id.clone(), MutationBucket::BlockedByEngine);
                    }
                }
            }
            cohort.phase = CohortPhase::Readback;
        }
    }

    pub(crate) fn select_action(
        &mut self,
        account: &dyn Account,
        account_id: &AccountId,
        throttles: &crate::throttle::ThrottleBucket,
    ) -> CampaignAction {
        let readback_set: HashSet<_> = unresolved_readback_ids(&self.outcomes)
            .into_iter()
            .collect();
        let mut selected = None;
        let mut earliest = None;
        for offset in 0..self.cohorts.len() {
            let index = (self.cursor + offset) % self.cohorts.len();
            let cohort = &mut self.cohorts[index];
            if cohort.done() {
                continue;
            }
            let ids = if cohort.phase == CohortPhase::Readback {
                cohort
                    .targets
                    .iter()
                    .filter(|id| readback_set.contains(*id))
                    .cloned()
                    .collect::<Vec<_>>()
            } else {
                cohort.remaining.clone()
            };
            if ids.is_empty() {
                cohort.finish();
                continue;
            }
            let keys = if cohort.phase == CohortPhase::Readback {
                crate::throttle::declared_keys(
                    account,
                    account_id,
                    bifrost_types::ThrottleWork::Objects(&ids),
                )
            } else {
                campaign_keys(account, account_id, &ids, &self.op)
            };
            let now = tokio::time::Instant::now();
            let mut ready_at = if cohort.phase == CohortPhase::Readback {
                cohort.reconcile_at
            } else {
                cohort.retry_at
            };
            if let Some(wait) = crate::throttle::throttle_wait(throttles, account_id, &keys) {
                ready_at = ready_at.max(now + wait);
            }
            if ready_at <= now {
                selected = Some((index, ids));
                break;
            }
            earliest =
                Some(earliest.map_or(ready_at, |old: tokio::time::Instant| old.min(ready_at)));
        }
        match selected {
            Some((cohort, targets)) => {
                self.cursor = (cohort + 1) % self.cohorts.len();
                CampaignAction::Ready { cohort, targets }
            }
            None => earliest.map_or(CampaignAction::Complete, CampaignAction::WaitUntil),
        }
    }

    fn read_back(
        &mut self,
        index: usize,
        remaining: Vec<bifrost_types::ObjectId>,
        report: Option<
            &HashMap<bifrost_types::ObjectId, crate::mutation::readback::ObjectReadback>,
        >,
        reassertion: &bifrost_types::MutationReassertion,
    ) {
        if let Some(report) = report {
            for id in &remaining {
                let origin = self.outcomes.get(id).copied();
                let result = report
                    .get(id)
                    .copied()
                    .unwrap_or(crate::mutation::readback::ObjectReadback::Unresolved);
                let eligible = matches!(
                    origin,
                    Some(
                        MutationBucket::PendingReadback(ReadbackOrigin::Reassertable)
                            | MutationBucket::PendingRetry
                    )
                ) && !self.expected_versions.contains_key(id)
                    && reassertion_declared(&self.op, reassertion)
                    && self.first_error.is_none()
                    && self.engine_block.is_none()
                    && retry_available(self.cohorts[index].attempt, self.max_retries)
                    && (self.retry_owners.contains(id) || self.retry_slots > 0);
                use crate::mutation::readback::ObjectReadback;
                let bucket = match result {
                    ObjectReadback::Satisfied => MutationBucket::Skipped,
                    ObjectReadback::Unresolved => MutationBucket::Unresolved,
                    ObjectReadback::Unsatisfied if eligible => {
                        if self.retry_owners.insert(id.clone()) {
                            self.retry_slots -= 1;
                        }
                        MutationBucket::ReadyReassert
                    }
                    ObjectReadback::Unsatisfied => MutationBucket::Mismatched,
                };
                self.outcomes.insert(id.clone(), bucket);
            }
        } else {
            for id in &remaining {
                self.outcomes.insert(id.clone(), MutationBucket::Unresolved);
            }
        }
        self.cohorts[index].remaining = remaining
            .into_iter()
            .filter(|id| matches!(self.outcomes.get(id), Some(MutationBucket::ReadyReassert)))
            .collect();
        if self.cohorts[index].remaining.is_empty() {
            self.cohorts[index].finish();
        } else {
            // `retry_at` stays as `submit` set it: a read that came back
            // early leaves the rest of the write floor in place, and a late
            // one adds no second wait.
            self.cohorts[index].phase = CohortPhase::Submitted;
        }
    }

    fn accept_answer(&mut self, id: &bifrost_types::ObjectId, submission: &mut Submission) -> bool {
        // Validate before side effects. An unrelated or repeated answer must
        // never change the user's mutation report.
        if !submission.submitted.contains(id) || !submission.answered.insert(id.clone()) {
            self.fail(Error::Account(mutation_outcome_contract_failure()));
            return false;
        }
        true
    }

    pub(crate) fn record_stopped(
        &mut self,
        id: bifrost_types::ObjectId,
        submission: &mut Submission,
    ) -> bool {
        if !self.accept_answer(&id, submission) {
            return false;
        }
        self.record_no_dispatch(&id);
        submission.stopped.insert(id);
        true
    }

    fn record_no_dispatch(&mut self, id: &bifrost_types::ObjectId) {
        if matches!(
            self.outcomes.get(id),
            None | Some(MutationBucket::PendingRetry)
        ) {
            let outcome = if self.ever_unanswered.contains(id) {
                MutationBucket::Unresolved
            } else {
                MutationBucket::Unsent
            };
            self.outcomes.insert(id.clone(), outcome);
        }
    }

    // The driver seals the input before calling this, so recording and
    // classifying the final handoff snapshot cannot race another take.
    fn account_unanswered_input(
        &mut self,
        submission: &Submission,
    ) -> HashSet<bifrost_types::ObjectId> {
        let taken = std::mem::take(&mut *submission.taken.lock().expect("bulk handoff"));
        for id in &submission.targets {
            if submission.answered.contains(id) {
                continue;
            }
            if taken.contains(id) {
                self.ever_unanswered.insert(id.clone());
                self.outcomes.insert(id.clone(), MutationBucket::InFlight);
            } else {
                self.record_no_dispatch(id);
            }
        }
        taken
    }

    pub(crate) fn record_item(
        &mut self,
        item: ItemOutcome<MutationSuccess>,
        submission: &mut Submission,
        throttles: &crate::throttle::ThrottleBucket,
        account_id: &AccountId,
    ) -> bool {
        let id = match &item {
            ItemOutcome::Succeeded(value) => &value.item,
            ItemOutcome::Failed(value) => &value.item,
            ItemOutcome::Uncertain(value) => &value.item,
        };
        if !self.accept_answer(id, submission) {
            return false;
        }
        // The provider contract makes `Failed` an explicit refusal of the
        // requested change; only the latest answer counts.
        if matches!(item, ItemOutcome::Failed(_)) {
            self.refused.insert(id.clone());
        } else {
            self.refused.remove(id);
        }
        let observed = match &item {
            ItemOutcome::Failed(f) => Some((&f.item, &f.error)),
            ItemOutcome::Uncertain(u) => Some((&u.item, &u.error)),
            _ => None,
        };
        if let Some((id, error)) = observed
            && error.partial_commit().is_some()
        {
            self.partial_commit_observations
                .push(crate::mutation::PartialCommitObservation {
                    target: Some(id.clone()),
                    error: error.clone(),
                });
        }
        if let ItemOutcome::Failed(failure) = &item {
            let id = failure.item.clone();
            if self.expected_versions.contains_key(&id)
                && matches!(
                    failure.error.kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                )
            {
                // A read-back can observe the requested state without proving
                // that this caller's precondition ever held. Keep the refusal.
                self.target_errors.insert(id.clone(), failure.error.clone());
                self.outcomes.insert(id, MutationBucket::FailedTerminal);
                self.caller_conflict
                    .get_or_insert(Error::Account(failure.error.clone()));
                return true;
            }
        }

        if let ItemOutcome::Succeeded(success) = &item {
            match &success.output {
                MutationSuccess::Moved { replacement } => {
                    self.acknowledged_moves
                        .insert(success.item.clone(), replacement.clone());
                }
                MutationSuccess::Downgraded { actual } => {
                    self.effects.insert(success.item.clone(), actual.clone());
                }
                _ => {}
            }
        }
        let error = match &item {
            ItemOutcome::Failed(failure) => Some(failure.error.clone()),
            ItemOutcome::Uncertain(uncertain) => Some(uncertain.error.clone()),
            _ => None,
        };
        let item_id = match &item {
            ItemOutcome::Succeeded(s) => s.item.clone(),
            ItemOutcome::Failed(f) => f.item.clone(),
            ItemOutcome::Uncertain(u) => u.item.clone(),
        };
        if let Some((directive, error)) = classify_item_outcome(
            item,
            &mut self.outcomes,
            &mut submission.retry_ids,
            &mut self.dedupe_count,
            throttles,
            account_id,
            &mut submission.item_retry_advice,
        ) {
            self.engine_block.get_or_insert_with(|| error.clone());
            submission.record_directive(&mut self.forwarded_directives, &directive, error);
        }
        if let Some(error) = error {
            if matches!(
                self.outcomes.get(&item_id),
                Some(MutationBucket::FailedTerminal | MutationBucket::BlockedByEngine)
            ) {
                self.target_errors.insert(item_id.clone(), error.clone());
            }
            // Classification records every failed leg once, including
            // uncertain outcomes; timing here gates only read-back.
            let delay = if matches!(
                self.outcomes.get(&item_id),
                Some(MutationBucket::PendingReadback(_))
            ) {
                match error.recovery() {
                    bifrost_types::RecoveryClass::Reconcile(advice) => {
                        Some(crate::recovery::reconcile_delay(
                            advice,
                            std::time::SystemTime::now(),
                            crate::recovery::HINTLESS_RETRY_WAIT,
                        ))
                    }
                    bifrost_types::RecoveryClass::Retry(advice)
                        if matches!(
                            advice.disposition,
                            bifrost_types::RetryDisposition::AfterStateRefresh
                        ) || advice.retry_hint.is_some() =>
                    {
                        Some(crate::recovery::retry_delay(
                            advice,
                            std::time::SystemTime::now(),
                            crate::recovery::HINTLESS_RETRY_WAIT,
                        ))
                    }
                    _ => None,
                }
            } else {
                None
            };
            if let Some(delay) = delay {
                submission.reconcile_at = submission
                    .reconcile_at
                    .max(tokio::time::Instant::now() + delay);
            }
        }
        true
    }

    pub(crate) fn terminate(
        &mut self,
        err: AccountError,
        submission: &mut Submission,
        throttles: &crate::throttle::ThrottleBucket,
        account_id: &AccountId,
    ) -> Option<bifrost_types::Warning> {
        use crate::recovery::RecoveryPlan;
        submission.terminated = true;
        let taken = self.account_unanswered_input(submission);
        let affected: Vec<_> = submission
            .targets
            .iter()
            .filter(|id| {
                (taken.contains(*id) || submission.answered.contains(*id))
                    && !submission.stopped.contains(*id)
            })
            .cloned()
            .collect();
        let original = err.clone();
        if original.partial_commit().is_some() {
            self.partial_commit_observations
                .push(crate::mutation::PartialCommitObservation {
                    target: None,
                    error: original.clone(),
                });
        }
        match crate::recovery::dispatch_stream_failure(err, throttles, account_id) {
            RecoveryPlan::Retry(advice) => {
                if matches!(
                    advice.disposition,
                    bifrost_types::RetryDisposition::SameRequest
                        | bifrost_types::RetryDisposition::AfterAuthRefresh
                ) {
                    queue_unresolved_for_retry(
                        &affected,
                        &self.outcomes,
                        &mut submission.retry_ids,
                    );
                } else {
                    let origin = if matches!(
                        advice.disposition,
                        bifrost_types::RetryDisposition::AfterStateRefresh
                    ) {
                        ReadbackOrigin::Reassertable
                    } else {
                        ReadbackOrigin::Protected
                    };
                    for id in &affected {
                        if self.expected_versions.contains_key(id) {
                            queue_unresolved_for_retry(
                                std::slice::from_ref(id),
                                &self.outcomes,
                                &mut submission.retry_ids,
                            );
                        } else if matches!(self.outcomes.get(id), Some(MutationBucket::InFlight)) {
                            self.outcomes
                                .insert(id.clone(), MutationBucket::PendingReadback(origin));
                        }
                    }
                    submission.reconcile_at = submission.reconcile_at.max(
                        tokio::time::Instant::now()
                            + crate::recovery::retry_delay(
                                &advice,
                                std::time::SystemTime::now(),
                                crate::recovery::HINTLESS_RETRY_WAIT,
                            ),
                    );
                }
                // Input the provider never took can be retried without read-back.
                for id in &submission.targets {
                    if !taken.contains(id) && !submission.answered.contains(id) {
                        submission.retry_ids.push(id.clone());
                    }
                }
                submission.stream_termination_advice = Some(advice);
            }
            RecoveryPlan::Reconcile(advice) => {
                submission.reconcile_at = submission.reconcile_at.max(
                    tokio::time::Instant::now()
                        + crate::recovery::reconcile_delay(
                            &advice,
                            std::time::SystemTime::now(),
                            crate::recovery::HINTLESS_RETRY_WAIT,
                        ),
                );
                let mut wants_dedupe = false;
                for action in &advice.guidance.actions {
                    match action {
                        ReconcileAction::CheckTarget => {}
                        ReconcileAction::DedupeByClientId => wants_dedupe = true,
                        _ => {}
                    }
                }
                let origin = reconcile_origin(&advice);
                if origin == ReadbackOrigin::Protected {
                    // A protected termination says the whole submission may
                    // have landed in a way only observation can settle. A
                    // same-round per-item blind retry answer is overridden:
                    // observe first, so a user never sees a duplicate created
                    // by replaying a write the server may already hold.
                    // Only this round's per-item retry answers are promoted.
                    let mut promoted = false;
                    for id in &submission.retry_ids {
                        if matches!(self.outcomes.get(id), Some(MutationBucket::PendingRetry)) {
                            self.outcomes.insert(
                                id.clone(),
                                MutationBucket::PendingReadback(ReadbackOrigin::Protected),
                            );
                            promoted = true;
                        }
                    }
                    submission.retry_ids.retain(|id| {
                        !matches!(
                            self.outcomes.get(id),
                            Some(MutationBucket::PendingReadback(_))
                        )
                    });
                    // The promoted answers' own hints must still gate the
                    // read. `item_retry_advice` holds exactly those answers'
                    // advice folded to the latest deadline, and evaluating it
                    // now (after every answer) only lengthens the wait.
                    if promoted && let Some(item_advice) = &submission.item_retry_advice {
                        submission.reconcile_at = submission.reconcile_at.max(
                            tokio::time::Instant::now()
                                + crate::recovery::retry_delay(
                                    item_advice,
                                    std::time::SystemTime::now(),
                                    crate::recovery::HINTLESS_RETRY_WAIT,
                                ),
                        );
                    }
                }
                for id in &affected {
                    if matches!(self.outcomes.get(id), Some(MutationBucket::InFlight))
                        || (origin == ReadbackOrigin::Protected
                            && matches!(
                                self.outcomes.get(id),
                                Some(MutationBucket::PendingReadback(
                                    ReadbackOrigin::Reassertable
                                ))
                            ))
                    {
                        self.outcomes
                            .insert(id.clone(), MutationBucket::PendingReadback(origin));
                    }
                }
                if wants_dedupe {
                    self.dedupe_count = self.dedupe_count.saturating_add(1);
                    let warning = bifrost_types::Warning::user_safe(
                        bifrost_types::WarningKind::Engine(
                            bifrost_types::EngineNotice::DedupeByClientId,
                        ),
                        "reconcile requested dedupe-by-client-id; consumer must dedupe",
                    )
                    .with_error(original.clone());
                    return Some(warning);
                }
            }
            RecoveryPlan::Engine(directive) => {
                self.engine_block.get_or_insert_with(|| original.clone());
                submission.record_directive(
                    &mut self.forwarded_directives,
                    &directive,
                    original.clone(),
                );
                for id in &affected {
                    if matches!(
                        self.outcomes.get(id),
                        Some(MutationBucket::InFlight | MutationBucket::PendingRetry)
                    ) {
                        self.target_errors.insert(id.clone(), original.clone());
                        self.outcomes
                            .insert(id.clone(), MutationBucket::BlockedByEngine);
                    }
                }
            }
            RecoveryPlan::Terminal(fatal) => {
                self.first_error
                    .get_or_insert(Error::Account(fatal.into_inner()));
            }
        }
        None
    }

    pub(crate) fn finish_submission(
        &mut self,
        index: usize,
        submission: Submission,
        shutting_down: bool,
    ) -> Vec<crate::ReopenRequest> {
        if !submission.terminated {
            self.account_unanswered_input(&submission);
        }
        if !shutting_down
            && !submission.terminated
            && submission.answered.len() != submission.submitted.len()
        {
            self.fail(Error::Account(mutation_outcome_contract_failure()));
        }
        self.submit(
            index,
            &submission.targets,
            submission.retry_ids,
            submission.reconcile_at,
            next_write_at(&[
                submission.stream_termination_advice.as_ref(),
                submission.item_retry_advice.as_ref(),
            ]),
            shutting_down,
        );
        submission.directives
    }

    fn submit(
        &mut self,
        index: usize,
        remaining: &[bifrost_types::ObjectId],
        retry_ids: Vec<bifrost_types::ObjectId>,
        reconcile_at: tokio::time::Instant,
        write_at: tokio::time::Instant,
        shutting_down: bool,
    ) {
        self.cohorts[index].reconcile_at = reconcile_at;
        // Set whichever way the cohort goes: a direct replay waits for it,
        // and a reassertion after read-back keeps it (`read_back`), so no two
        // writes of a cohort are closer than the floor or a server deadline.
        self.cohorts[index].retry_at = write_at;
        self.cohorts[index].attempt = self.cohorts[index].attempt.saturating_add(1);
        // Every submitted target must occupy a lane, even when a stream
        // ends without reporting it. Such an omission is uncertain.
        for id in remaining {
            if matches!(self.outcomes.get(id), Some(MutationBucket::InFlight)) {
                self.outcomes.insert(
                    id.clone(),
                    if shutting_down {
                        MutationBucket::Unresolved
                    } else if self.engine_block.is_some() {
                        MutationBucket::BlockedByEngine
                    } else {
                        MutationBucket::PendingReadback(ReadbackOrigin::Reassertable)
                    },
                );
            }
        }
        let retry_set: HashSet<_> = retry_ids.into_iter().collect();
        let mut next = Vec::new();
        for id in retry_candidates(remaining, &retry_set, &self.outcomes) {
            if !matches!(
                self.outcomes.get(&id),
                Some(MutationBucket::Unsent | MutationBucket::ReadyReassert)
            ) {
                self.outcomes
                    .insert(id.clone(), MutationBucket::PendingRetry);
            }
            if retry_available(self.cohorts[index].attempt, self.max_retries)
                && (self.retry_owners.contains(&id) || self.retry_slots > 0)
            {
                if self.retry_owners.insert(id.clone()) {
                    self.retry_slots -= 1;
                }
                next.push(id);
            }
        }
        if self.first_error.is_some() || self.engine_block.is_some() || next.is_empty() {
            self.cohorts[index].phase = CohortPhase::Readback;
        } else {
            self.cohorts[index].remaining = next;
        }
    }

    pub(crate) fn finalize(mut self) -> super::MutationReport {
        // Never-submitted targets are known unsent and never observed. A
        // cancelled, paused, detached or failed observation leaves submitted
        // unresolved targets explicit rather than implying a terminal failure.
        let mut never_submitted = HashSet::new();
        for cohort in &self.cohorts {
            for id in &cohort.targets {
                if !cohort.submitted() {
                    never_submitted.insert(id.clone());
                    self.outcomes
                        .entry(id.clone())
                        .or_insert(MutationBucket::PendingRetry);
                } else if !cohort.done() {
                    let value = self
                        .outcomes
                        .entry(id.clone())
                        .or_insert(MutationBucket::Unresolved);
                    if matches!(
                        value,
                        MutationBucket::PendingRetry
                            | MutationBucket::PendingReadback(_)
                            | MutationBucket::InFlight
                    ) {
                        *value = MutationBucket::Unresolved;
                    } else if matches!(value, MutationBucket::ReadyReassert) {
                        *value = MutationBucket::Mismatched;
                    }
                }
            }
        }
        let targets = self
            .order
            .into_iter()
            .map(|id| {
                let handoff = if never_submitted.contains(&id) {
                    Handoff::Never
                } else if self.refused.contains(&id) && !self.ever_unanswered.contains(&id) {
                    Handoff::Refused
                } else {
                    Handoff::Submitted
                };
                let outcome = if let Some(replacement) = self.acknowledged_moves.remove(&id) {
                    super::TargetOutcome::Moved { replacement }
                } else {
                    target_outcome(
                        self.outcomes.get(&id).copied(),
                        handoff,
                        self.effects.remove(&id),
                    )
                };
                let error = match outcome {
                    super::TargetOutcome::FailedTerminal => self.target_errors.remove(&id),
                    super::TargetOutcome::BlockedByEngine => self
                        .target_errors
                        .remove(&id)
                        .or_else(|| self.engine_block.clone()),
                    _ => None,
                };
                crate::telemetry::mutation_outcome(match &outcome {
                    super::TargetOutcome::Applied => "applied",
                    super::TargetOutcome::Moved { .. } => "moved",
                    super::TargetOutcome::Downgraded(_) => "downgraded",
                    super::TargetOutcome::Skipped => "skipped",
                    super::TargetOutcome::FailedTerminal => "failed_terminal",
                    super::TargetOutcome::BlockedByEngine => "blocked_by_engine",
                    super::TargetOutcome::Unsent => "unsent",
                    super::TargetOutcome::ObservedUnsatisfied => "observed_unsatisfied",
                    super::TargetOutcome::Unconfirmed => "unconfirmed",
                });
                super::MutationTargetReport { id, outcome, error }
            })
            .collect();
        super::MutationReport {
            targets,
            error: self.first_error.or(self.caller_conflict).map(Arc::new),
            partial_commit_observations: self.partial_commit_observations,
            dedupe_by_client_id: self.dedupe_count,
            cohort_keys: self.cohorts.into_iter().map(|cohort| cohort.key).collect(),
        }
    }
}

pub(crate) struct BulkTargets {
    ids: Vec<bifrost_types::ObjectId>,
    expected_versions: HashMap<bifrost_types::ObjectId, bifrost_types::ServerVersion>,
}

impl From<Vec<bifrost_types::ObjectId>> for BulkTargets {
    fn from(ids: Vec<bifrost_types::ObjectId>) -> Self {
        Self {
            ids,
            expected_versions: HashMap::new(),
        }
    }
}

impl BulkTargets {
    pub(crate) fn versioned(
        targets: Vec<bifrost_types::MailMutationTarget>,
    ) -> Result<Self, Error> {
        let mut ids = Vec::new();
        let mut versions = HashMap::new();
        for target in targets {
            if let Some(previous) = versions.get(&target.id) {
                if previous != &target.expected_version {
                    return Err(Error::ConflictingCallerVersions(target.id));
                }
                continue;
            }
            ids.push(target.id.clone());
            versions.insert(target.id, target.expected_version);
        }
        Ok(Self {
            ids,
            expected_versions: versions
                .into_iter()
                .filter_map(|(id, version)| version.map(|version| (id, version)))
                .collect(),
        })
    }
}

/// A key is interned once per campaign; equal declarations produce identical
/// ordered sets regardless of declaration order or duplicate keys.
fn cohort_identity(
    registry: &mut HashMap<bifrost_types::ThrottleKey, usize>,
    keys: Vec<bifrost_types::ThrottleKey>,
) -> std::collections::BTreeSet<usize> {
    keys.into_iter()
        .map(|key| {
            let next = registry.len();
            *registry.entry(key).or_insert(next)
        })
        .collect()
}

// Completed unsent work must remain distinguishable from a completed submission
// when the campaign constructs its final per-target outcomes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CohortPhase {
    Unsubmitted,
    Submitted,
    Readback,
    DoneUnsubmitted,
    DoneSubmitted,
}

impl MutationCohort {
    fn submitted(&self) -> bool {
        !matches!(
            self.phase,
            CohortPhase::Unsubmitted | CohortPhase::DoneUnsubmitted
        )
    }

    fn done(&self) -> bool {
        matches!(
            self.phase,
            CohortPhase::DoneUnsubmitted | CohortPhase::DoneSubmitted
        )
    }

    fn finish(&mut self) {
        self.phase = if self.submitted() {
            CohortPhase::DoneSubmitted
        } else {
            CohortPhase::DoneUnsubmitted
        };
    }
}

struct MutationCohort {
    identity: std::collections::BTreeSet<usize>,
    key: crate::mutation::idempotency::IdempotencyKey,
    targets: Vec<bifrost_types::ObjectId>,
    remaining: Vec<bifrost_types::ObjectId>,
    phase: CohortPhase,
    attempt: u64,
    retry_at: tokio::time::Instant,
    reconcile_at: tokio::time::Instant,
}

#[allow(clippy::too_many_arguments)]
fn route_target(
    cohorts: &mut Vec<MutationCohort>,
    registry: &mut HashMap<bifrost_types::ThrottleKey, usize>,
    account: &dyn Account,
    account_id: &AccountId,
    id: bifrost_types::ObjectId,
    op: &BulkPipelineOp,
    vendor: &crate::mutation::IdempotencyVendor,
    protocol: bifrost_types::ProtocolKind,
) {
    let identity = cohort_identity(
        registry,
        campaign_keys(account, account_id, std::slice::from_ref(&id), op),
    );
    if let Some(cohort) = cohorts
        .iter_mut()
        .find(|c| c.identity == identity && !c.submitted() && !c.done())
    {
        cohort.targets.push(id.clone());
        cohort.remaining.push(id);
    } else {
        cohorts.push(MutationCohort {
            identity,
            key: vendor.next(protocol),
            targets: vec![id.clone()],
            remaining: vec![id],
            phase: CohortPhase::Unsubmitted,
            attempt: 0,
            retry_at: tokio::time::Instant::now(),
            reconcile_at: tokio::time::Instant::now(),
        });
    }
}

/// Which bulk mutation a campaign drives.
///
/// Selects the op-specific seams in the shared pipeline: the wire submit
/// call, the matching read-back target (flag judge, membership or absence)
/// and the reassertion declaration it reads. Everything else in the
/// idempotency / retry / recovery loop is shared.
pub(crate) enum BulkPipelineOp {
    /// Apply `op` through `Account::bulk_set_flags`.
    SetFlags(bifrost_types::FlagOp),
    /// Route every target into `destination` (and, when the consumer
    /// knows it, out of `source`) via `Account::bulk_move_from`.
    Move {
        destination: MembershipScope,
        source: Option<MembershipScope>,
    },
    /// Destroy every target via `Account::bulk_destroy`.
    Destroy,
}

/// The throttle keys one campaign attempt consumes: every target being
/// submitted, plus a move's destination and supplied source - a move
/// spends the budget of the containers it touches, which need not be the
/// targets' own.
pub(crate) fn campaign_keys(
    account: &dyn Account,
    account_id: &AccountId,
    targets: &[bifrost_types::ObjectId],
    op: &BulkPipelineOp,
) -> Vec<bifrost_types::ThrottleKey> {
    use bifrost_types::ThrottleWork;
    let mut keys =
        crate::throttle::declared_keys(account, account_id, ThrottleWork::Objects(targets));
    if let BulkPipelineOp::Move {
        destination,
        source,
    } = op
    {
        keys.extend(crate::throttle::declared_keys(
            account,
            account_id,
            ThrottleWork::Membership(destination),
        ));
        if let Some(source) = source {
            keys.extend(crate::throttle::declared_keys(
                account,
                account_id,
                ThrottleWork::Membership(source),
            ));
        }
    }
    keys
}

/// What a valid unsatisfied observation of a read-back id may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadbackOrigin {
    /// A valid unsatisfied observation may authorize reassertion.
    Reassertable,
    /// Observed only: dedupe guidance, engine or terminal recovery on an
    /// uncertain item, or a class this engine does not know.
    Protected,
}

/// Reassertable iff every reconcile action is `CheckTarget`: any other action
/// (including `DedupeByClientId` and `ObserveOnly`) protects the origin.
fn reconcile_origin(advice: &bifrost_types::ReconcileAdvice) -> ReadbackOrigin {
    if advice
        .guidance
        .actions
        .iter()
        .all(|a| matches!(a, ReconcileAction::CheckTarget))
    {
        ReadbackOrigin::Reassertable
    } else {
        ReadbackOrigin::Protected
    }
}

/// The origin of an `Uncertain` item. Retry advice with a known disposition is
/// reassertable after observation (the uncertainty lane only replaced the
/// blind retry with an observation); reconcile advice follows
/// `reconcile_origin`; engine, terminal and unknown recovery are protected.
fn uncertain_origin(error: &AccountError) -> ReadbackOrigin {
    use bifrost_types::{RecoveryClass, RetryDisposition};
    match error.recovery() {
        RecoveryClass::Reconcile(advice) => reconcile_origin(advice),
        RecoveryClass::Retry(advice)
            if matches!(
                advice.disposition,
                RetryDisposition::SameRequest
                    | RetryDisposition::AfterAuthRefresh
                    | RetryDisposition::AfterStateRefresh
            ) =>
        {
            ReadbackOrigin::Reassertable
        }
        _ => ReadbackOrigin::Protected,
    }
}

/// The account's declaration for this campaign's door. Checked when a
/// reassertion is scheduled and again on the account loaded after admission.
fn reassertion_declared(op: &BulkPipelineOp, caps: &bifrost_types::MutationReassertion) -> bool {
    match op {
        BulkPipelineOp::SetFlags(_) => caps.set_flags,
        BulkPipelineOp::Destroy => caps.destroy,
        BulkPipelineOp::Move { .. } => false,
    }
}

/// Per-id campaign state; the outcome map is the single source of truth for
/// which lane an id is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MutationBucket {
    Applied,
    Downgraded,
    Skipped,
    FailedTerminal,
    /// A retry candidate (and, once retries end, a read-back id).
    PendingRetry,
    /// Awaiting observation; the origin decides what an unsatisfied
    /// observation may do.
    PendingReadback(ReadbackOrigin),
    /// Observed unsatisfied and scheduled for reassertion: observation
    /// consumed, attempt budget checked and retry slot reserved. Never read
    /// back again before it is resubmitted.
    ReadyReassert,
    /// Input the provider took without producing a verdict. Never survives
    /// the round.
    InFlight,
    /// Observed unsatisfied and not (or no longer) eligible. Final, counted
    /// pending rather than terminal.
    Mismatched,
    /// A submitted write could not be observed conclusively.
    Unresolved,
    Unsent,
    BlockedByEngine,
}

/// Add every retry-eligible target to the retry queue after a
/// retryable stream termination.
///
/// A stream may terminate before it emits an item outcome for every
/// submitted target. Those unseen ids are still part of the campaign
/// and must be retried alongside explicit per-item retry failures;
/// without this sweep they are neither resubmitted, read back, nor
/// counted, and the campaign reports success for work that never
/// happened.
///
/// Only fresh unanswered submissions and explicit retry candidates qualify. An id
/// sitting in `PendingReadback` is owned by the read-back guard -
/// that lane exists precisely so a write whose first attempt may have
/// landed is verified rather than replayed - and a `BlockedByEngine`
/// id is waiting on an engine directive. Neither is ours to resubmit,
/// so only ids the stream never resolved (`InFlight`) or explicitly asked
/// us to retry (`PendingRetry`) are queued.
pub(crate) fn queue_unresolved_for_retry(
    remaining: &[bifrost_types::ObjectId],
    outcomes: &HashMap<bifrost_types::ObjectId, MutationBucket>,
    retry_ids: &mut Vec<bifrost_types::ObjectId>,
) {
    // Set-based dedupe: `remaining` and `retry_ids` both scale with the
    // campaign, so a linear scan per candidate is quadratic on the
    // exact path (a large bulk that trips a rate limit) where it hurts.
    let mut queued: HashSet<bifrost_types::ObjectId> = retry_ids.iter().cloned().collect();
    for id in remaining {
        let eligible = matches!(
            outcomes.get(id),
            Some(MutationBucket::InFlight | MutationBucket::PendingRetry)
        );
        if eligible && queued.insert(id.clone()) {
            retry_ids.push(id.clone());
        }
    }
}

/// The ids of this round to write back as `PendingRetry`, in round order. An
/// id an `Engine` termination already swept to `BlockedByEngine` is skipped,
/// so the round-end loop cannot rewrite it, whatever the top-of-loop sweep
/// would later repair.
fn retry_candidates(
    remaining: &[bifrost_types::ObjectId],
    retry_set: &HashSet<bifrost_types::ObjectId>,
    outcomes: &HashMap<bifrost_types::ObjectId, MutationBucket>,
) -> Vec<bifrost_types::ObjectId> {
    remaining
        .iter()
        .filter(|id| {
            retry_set.contains(*id)
                && !matches!(outcomes.get(*id), Some(MutationBucket::BlockedByEngine))
        })
        .cloned()
        .collect()
}

/// Every id whose campaign outcome is still unresolved once the retry
/// loop ends, in no particular order.
///
/// The read-back queue is derived from `outcomes` rather than
/// accumulated during the loop: the map is the single source of truth
/// for per-id state, it already survives across attempts, and deriving
/// it means an id parked in the read-back lane cannot be lost when a
/// later attempt resubmits its siblings.
pub(crate) fn unresolved_readback_ids(
    outcomes: &HashMap<bifrost_types::ObjectId, MutationBucket>,
) -> Vec<bifrost_types::ObjectId> {
    let mut ids = Vec::new();
    for (id, bucket) in outcomes {
        if matches!(
            bucket,
            MutationBucket::PendingRetry | MutationBucket::PendingReadback(_)
        ) {
            ids.push(id.clone());
        }
    }
    ids
}

/// Keep whichever advice asks for the LONGER wait.
///
/// A batch can carry several retryable failures with different hints; the
/// campaign resubmits them together, so honoring the shortest would resubmit
/// an id whose provider named a later deadline. Ties keep the incumbent.
fn keep_longer_advice(current: &mut Option<RetryAdvice>, candidate: RetryAdvice) {
    // One sample of both clocks for the whole comparison: a receipt-anchored
    // `Until` read against a later monotonic sample would look shorter than
    // an identical one read first, and lose a tie it should keep.
    let (wall, now) = (std::time::SystemTime::now(), tokio::time::Instant::now());
    let fallback = crate::recovery::HINTLESS_RETRY_WAIT;
    let delay = |advice: &RetryAdvice| {
        advice
            .retry_hint
            .map_or(fallback, |hint| hint.remaining(wall, now))
    };
    let candidate_delay = delay(&candidate);
    match current {
        Some(existing) if delay(existing) >= candidate_delay => {}
        _ => *current = Some(candidate),
    }
}

/// Classify one `ItemOutcome<MutationSuccess>` and update the
/// per-id outcome map and retry queue.
///
/// Read-back membership is not a separate queue: `PendingReadback`
/// (and any `PendingRetry` still unresolved when the loop ends) IS the
/// read-back lane, collected by `unresolved_readback_ids`.
///
/// Dispatch rules:
/// - `Succeeded(Applied)` -> `Applied`.
/// - `Succeeded(Skipped)` -> `Skipped`.
/// - `Failed { error }` dispatches via `error.recovery()`:
///   - `Retry::SameRequest` / `AfterAuthRefresh` -> retry queue.
///   - `Retry::AfterStateRefresh` and `Reconcile(_)` -> read-back.
///   - `Engine(_)` -> `BlockedByEngine` and returns the original
///     structured error plus directive target for the reopen listener.
///   - terminal -> `FailedTerminal`.
/// - `Uncertain { error }` -> read-back where source identity can verify the
///   write. EWS moves remain unresolved. This holds even if the carried
///   recovery says retryable; the uncertainty lane exists precisely
///   to avoid blindly replaying writes whose first attempt may have
///   landed. Reconcile dedupe, engine and terminal guidance protects such
///   uncertain targets from desired-state reassertion after observation.
///   An explicit `Engine(_)` recovery on an uncertain item is also
///   returned for forwarding; the item itself stays in read-back.
pub(crate) fn classify_item_outcome(
    item: ItemOutcome<MutationSuccess>,
    outcomes: &mut HashMap<bifrost_types::ObjectId, MutationBucket>,
    retry_ids: &mut Vec<bifrost_types::ObjectId>,
    dedupe_count: &mut u64,
    throttles: &crate::throttle::ThrottleBucket,
    account_id: &AccountId,
    // The retry advice of the per-item failures that were QUEUED for
    // resubmission, folded to the longest delay. A stream that ends `Done`
    // after emitting per-item retryable failures carries no stream-level
    // advice, and without this the campaign looped straight into its next
    // attempt with no delay at all - up to `mutation_max_retries`
    // back-to-back resubmissions against a provider that just said no.
    item_retry_advice: &mut Option<RetryAdvice>,
) -> Option<(EngineDirective, AccountError)> {
    use crate::recovery::RecoveryPlan;
    match item {
        ItemOutcome::Succeeded(success) => {
            let id = success.item;
            let bucket = match success.output {
                MutationSuccess::Applied | MutationSuccess::Moved { .. } => MutationBucket::Applied,
                MutationSuccess::Skipped => MutationBucket::Skipped,
                // A weaker successful effect is authoritative in the same
                // way as Applied. Preserve it separately: comparing against
                // the original request would deterministically reject a valid
                // downgrade (trash is not permanent deletion). Replaying it
                // cannot supply the missing provider capability.
                MutationSuccess::Downgraded { .. } => MutationBucket::Downgraded,
                // `MutationSuccess` is #[non_exhaustive]. A new variant must
                // be classified deliberately, not folded into `Applied` - that
                // is how a downgrade got reported as a clean success in the
                // first place.
                _ => MutationBucket::PendingReadback(ReadbackOrigin::Protected),
            };
            outcomes.insert(id, bucket);
            None
        }
        ItemOutcome::Failed(failure) => {
            let id = failure.item;
            let original = failure.error.clone();
            // Per-item accounting is not a failed stream: retain provider advice
            // and shared holds without emitting one recovery log per item.
            crate::recovery::observe_failure_throttles(throttles, account_id, &failure.error);
            match crate::recovery::plan_recovery(failure.error) {
                RecoveryPlan::Retry(advice) => {
                    // A per-item 429 (Graph files them per `$batch`
                    // subresponse) carries the same shared deadline a
                    // stream-level one would; record it so polls and
                    // sibling accounts observe it too.
                    match advice.disposition {
                        bifrost_types::RetryDisposition::AfterStateRefresh => {
                            outcomes.insert(
                                id,
                                MutationBucket::PendingReadback(ReadbackOrigin::Reassertable),
                            );
                            None
                        }
                        bifrost_types::RetryDisposition::SameRequest
                        | bifrost_types::RetryDisposition::AfterAuthRefresh => {
                            keep_longer_advice(item_retry_advice, advice);
                            retry_ids.push(id.clone());
                            outcomes.insert(id, MutationBucket::PendingRetry);
                            None
                        }
                        // RetryDisposition is #[non_exhaustive]; new variants
                        // default to read-back (the safe path) and require
                        // explicit handling here when added.
                        _ => {
                            outcomes.insert(
                                id,
                                MutationBucket::PendingReadback(ReadbackOrigin::Protected),
                            );
                            None
                        }
                    }
                }
                RecoveryPlan::Reconcile(advice) => {
                    for action in &advice.guidance.actions {
                        if matches!(action, ReconcileAction::DedupeByClientId) {
                            *dedupe_count = dedupe_count.saturating_add(1);
                        }
                    }
                    // Every reconcile shape lands in read-back. That rests on a
                    // PRODUCER invariant, pinned in `bifrost-types` by
                    // `every_producible_reconcile_requests_check_target`: every
                    // producible `ReconcileAdvice` carries `CheckTarget`. Any
                    // further action protects the id from reassertion.
                    outcomes.insert(
                        id,
                        MutationBucket::PendingReadback(reconcile_origin(&advice)),
                    );
                    None
                }
                RecoveryPlan::Engine(directive) => {
                    outcomes.insert(id, MutationBucket::BlockedByEngine);
                    Some((directive, original))
                }
                RecoveryPlan::Terminal(_) => {
                    outcomes.insert(id, MutationBucket::FailedTerminal);
                    None
                }
            }
        }
        ItemOutcome::Uncertain(uncertain) => {
            crate::recovery::observe_failure_throttles(throttles, account_id, &uncertain.error);
            let id = uncertain.item;
            let bucket = if uncertain.error.protocol() == Some(bifrost_types::Protocol::Ews)
                && uncertain.error.operation() == Some(bifrost_types::AccountOperation::BulkMove)
            {
                // The source id cannot address the moved item. Outlook users
                // need an unresolved outcome until destination evidence exists.
                MutationBucket::Unresolved
            } else {
                MutationBucket::PendingReadback(uncertain_origin(&uncertain.error))
            };
            outcomes.insert(id, bucket);
            // An explicit engine directive is evidence the engine's state is
            // stale; observing the item without acting would leave the user
            // looking at that stale state. Forward it (the caller blocks
            // further writes) while the possibly-landed write stays in
            // protected read-back, as a read-back engine failure does. Only
            // an explicit `Engine` recovery forwards: unknown recovery is not
            // turned into an operator directive nobody asked for.
            match uncertain.error.recovery() {
                bifrost_types::RecoveryClass::Engine(directive) => {
                    Some((directive.clone(), uncertain.error))
                }
                _ => None,
            }
        }
    }
}

/// Collapse repeated verdicts about the same cursor. A verdict about a
/// restored folder must still reach recovery if the old one was declined.
pub(crate) fn should_forward_engine_recovery(
    forwarded: &mut HashMap<bifrost_types::EngineDirectiveIdentity, Option<crate::Stamp>>,
    directive: &EngineDirective,
    stamp: crate::Stamp,
) -> bool {
    let attribution = match stamp {
        crate::Stamp::Scope { .. } | crate::Stamp::VacantScope { .. } => Some(stamp),
        _ => None,
    };
    forwarded.insert(directive.identity(), attribution) != Some(attribution)
}

/// What the campaign knows about a target's handoff to the provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Handoff {
    /// Its cohort never submitted.
    Never,
    /// Submitted; the latest answer was an explicit `Failed` and no round left
    /// it unanswered.
    Refused,
    /// Submitted, with no refusal evidence that settles it.
    Submitted,
}

/// Map a finalized bucket to the public outcome.
///
/// The internal buckets carry scheduling meaning; the public outcome carries
/// evidence. `PendingRetry` and `BlockedByEngine` say what the campaign may do
/// next, not what happened to the write. An engine block is reported as
/// `BlockedByEngine` only when the engine stopped work before the target's
/// first handoff or right after the provider explicitly refused it (the
/// `Failed` lane is the provider's contract for a refused primary, whatever
/// earlier legs committed). An unanswered sibling swept into the block may have
/// landed, so it is `Unconfirmed`, as is any submitted target left awaiting a
/// retry.
pub(crate) fn target_outcome(
    bucket: Option<MutationBucket>,
    handoff: Handoff,
    effect: Option<bifrost_types::MutationEffect>,
) -> crate::mutation::TargetOutcome {
    use crate::mutation::TargetOutcome;
    match bucket {
        Some(MutationBucket::Applied) => TargetOutcome::Applied,
        Some(MutationBucket::Downgraded) => match effect {
            Some(effect) => TargetOutcome::Downgraded(effect),
            None => {
                debug_assert!(false, "a downgraded target retained no effect");
                TargetOutcome::Unconfirmed
            }
        },
        Some(MutationBucket::Skipped) => TargetOutcome::Skipped,
        Some(MutationBucket::FailedTerminal) => TargetOutcome::FailedTerminal,
        Some(MutationBucket::Mismatched | MutationBucket::ReadyReassert) => {
            TargetOutcome::ObservedUnsatisfied
        }
        Some(MutationBucket::Unresolved) => TargetOutcome::Unconfirmed,
        Some(MutationBucket::Unsent) => TargetOutcome::Unsent,
        Some(MutationBucket::BlockedByEngine) if handoff != Handoff::Submitted => {
            TargetOutcome::BlockedByEngine
        }
        Some(MutationBucket::PendingRetry) | None if handoff == Handoff::Never => {
            TargetOutcome::Unsent
        }
        Some(MutationBucket::BlockedByEngine) => TargetOutcome::Unconfirmed,
        Some(
            MutationBucket::PendingRetry
            | MutationBucket::PendingReadback(_)
            | MutationBucket::InFlight,
        )
        | None => {
            debug_assert!(
                false,
                "finalize left a submitted target unsettled: {bucket:?}"
            );
            TargetOutcome::Unconfirmed
        }
    }
}

// `attempts` includes the initial write; the configured budget counts only
// resubmissions. The wider attempt counter also permits the full u32 budget
// without saturating before its final submission.
fn retry_available(attempts: u64, max_retries: u32) -> bool {
    attempts <= u64::from(max_retries)
}

/// The earliest moment a cohort may write again: the latest of the engine's
/// hintless wait and every server deadline the round carried, resolved from
/// one clock sample.
///
/// A floor, not a fallback. bifrost-net floors its own waits at local
/// backoff but does not sleep after its terminal attempt, so a zero or
/// elapsed hint used to resubmit at once, up to `mutation_max_retries`
/// writes back to back. An Outlook user whose send or move is being retried
/// expects it paced, never hammered, and never ahead of what the server
/// asked. Both advice sources count: preferring the stream's would let a
/// zero stream hint erase a longer per-item one.
fn next_write_at(advice: &[Option<&RetryAdvice>]) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    let wall = std::time::SystemTime::now();
    advice
        .iter()
        .flatten()
        .filter_map(|advice| advice.retry_hint)
        .map(|hint| hint.deadline(wall, now))
        .fold(
            now + crate::recovery::HINTLESS_RETRY_WAIT,
            std::cmp::Ord::max,
        )
}

#[cfg(test)]
mod campaign_tests {
    use super::*;
    use crate::engine::SyncEngine;
    use crate::mutation::idempotency::{IdempotencyKey, ProtocolSalt};
    use bifrost_types::{Batch, BatchSuccess, MutationEffect, ObjectId, PageBoundary, SyncEvent};

    #[test]
    fn declaration_matches_requires_every_unsent_target_on_the_replacement() {
        use bifrost_types::{ProtocolKind, RunId, ThrottleBudget, ThrottleKey};

        fn identity(key: &IdempotencyKey) -> (&RunId, u64, &ProtocolSalt) {
            (&key.run_id, key.sequence, &key.protocol_salt)
        }

        let account_id = AccountId("replacement-routing".into());
        let targets = vec![ObjectId("stays".into()), ObjectId("moves".into())];
        let original_key = ThrottleKey::Budget(ThrottleBudget::new("original"));
        let moved_key = ThrottleKey::Budget(ThrottleBudget::new("moved"));
        let mut original = crate::test_common::StubAccount::new(Vec::new());
        let mut replacement = crate::test_common::StubAccount::new(Vec::new());
        let initial_key = original_key.clone();
        original.object_keys = Some(Arc::new(move |_| vec![initial_key.clone()]));
        replacement.object_keys = Some(Arc::new(move |ids| {
            ids.iter()
                .map(|id| {
                    if id.0 == "moves" {
                        moved_key.clone()
                    } else {
                        original_key.clone()
                    }
                })
                .collect()
        }));
        let vendor = super::super::IdempotencyVendor::with_run_id(
            RunId("declaration".into()),
            Box::new(|_| String::new()),
        );
        let mut campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Destroy,
            &original,
            &account_id,
            &vendor,
            ProtocolKind::Imap,
            &crate::types::EngineConfig::default(),
        );
        assert_eq!(campaign.cohorts.len(), 1, "both targets start together");
        assert!(campaign.declaration_matches(0, &targets, &original, &account_id));
        let key = campaign.key(0);
        // The provider snapshot loaded AFTER admission now disagrees on only
        // the second target. `any` would send it under its sibling's identity.
        assert!(!campaign.declaration_matches(0, &targets, &replacement, &account_id));
        campaign.reroute_unsent(&replacement, &account_id, &vendor, ProtocolKind::Imap);
        assert_eq!(campaign.cohorts.len(), 2);
        for (index, target) in targets.iter().enumerate() {
            assert_eq!(campaign.cohorts[index].remaining, vec![target.clone()]);
            assert!(campaign.declaration_matches(
                index,
                std::slice::from_ref(target),
                &replacement,
                &account_id,
            ));
        }
        assert_eq!(
            identity(&campaign.key(0)),
            identity(&key),
            "unchanged targets keep their identity"
        );
        assert_ne!(
            identity(&campaign.key(1)),
            identity(&key),
            "rerouted targets get their own identity"
        );

        // Once submitted, the original identity must survive a replacement:
        // uncertain writes must never acquire a fresh deduplication identity.
        let mut submitted = vec![targets[1].clone()];
        assert!(
            campaign
                .begin_submission(1, &mut submitted, &Default::default())
                .is_some()
        );
        assert!(campaign.declaration_matches(1, &submitted, &original, &account_id));
    }

    #[tokio::test]
    async fn cohort_keys_stay_local_and_frozen_through_retry_and_reassertion() {
        use crate::mutation::readback::ObjectReadback;
        use bifrost_types::{
            MutationReassertion, ProtocolKind, RunId, ThrottleBudget, ThrottleKey,
        };

        let mut account = crate::test_common::StubAccount::new(Vec::new());
        account.object_keys = Some(Arc::new(|ids| {
            ids.iter()
                .map(|id| ThrottleKey::Budget(ThrottleBudget::new(id.0.clone())))
                .collect()
        }));
        let vendor = super::super::IdempotencyVendor::with_run_id(
            RunId("frozen-cohorts".into()),
            Box::new(|_| "custom-payload".into()),
        );
        let targets = vec![ObjectId("a".into()), ObjectId("b".into())];
        let mut campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Destroy,
            &account,
            &AccountId("frozen-cohorts".into()),
            &vendor,
            ProtocolKind::Graph,
            &crate::types::EngineConfig::default(),
        );
        assert_eq!(campaign.cohorts.len(), 2);
        let keys: Vec<_> = (0..2).map(|index| campaign.key(index)).collect();
        assert_ne!(keys[0].sequence, keys[1].sequence);
        let reassertion = MutationReassertion {
            set_flags: false,
            destroy: true,
        };
        for (index, id) in targets.iter().enumerate() {
            let mut remaining = vec![id.clone()];
            assert!(
                campaign
                    .begin_submission(index, &mut remaining, &reassertion)
                    .is_some()
            );
            // A known retryable refusal keeps the cohort identity.
            campaign.submit(
                index,
                &remaining,
                remaining.clone(),
                tokio::time::Instant::now(),
                tokio::time::Instant::now(),
                false,
            );
            assert_eq!(campaign.key(index).sequence, keys[index].sequence);
            let submission = campaign
                .begin_submission(index, &mut remaining, &reassertion)
                .expect("retry");
            let stop = bifrost_types::BulkStop::default();
            let mut input = submission.track_input(remaining.clone(), stop.clone(), |id| id);
            assert_eq!(
                futures::StreamExt::next(&mut input).await.as_ref(),
                Some(id)
            );
            stop.stop();
            campaign.account_unanswered_input(&submission);
            // An omitted result requires read-back; a valid mismatch authorizes
            // desired-state reassertion, still under the original identity.
            campaign.submit(
                index,
                &remaining,
                Vec::new(),
                tokio::time::Instant::now(),
                tokio::time::Instant::now(),
                false,
            );
            let report = HashMap::from([(id.clone(), ObjectReadback::Unsatisfied)]);
            campaign.read_back(index, remaining.clone(), Some(&report), &reassertion);
            assert!(matches!(
                campaign.outcomes.get(id),
                Some(MutationBucket::ReadyReassert),
            ));
            assert!(
                campaign
                    .begin_submission(index, &mut remaining, &reassertion)
                    .is_some()
            );
            let retained = campaign.key(index);
            assert_eq!(retained.run_id, keys[index].run_id);
            assert_eq!(retained.sequence, keys[index].sequence);
            assert_eq!(retained.protocol_salt, keys[index].protocol_salt);
        }
        let counters = campaign.finalize();
        assert_eq!(counters.cohort_keys.len(), 2);
        for (actual, expected) in counters.cohort_keys.iter().zip(keys) {
            assert_eq!(actual.run_id, expected.run_id);
            assert_eq!(actual.sequence, expected.sequence);
            assert_eq!(actual.protocol_salt, expected.protocol_salt);
        }
    }

    #[test]
    fn ews_move_report_retains_acknowledgements_and_omits_source_readback() {
        use bifrost_types::{
            AccountErrorBuilder, AccountOperation, AttemptCause, BatchUncertain, Cause, FolderId,
            PrimaryCause, Protocol, ProtocolKind, TransmissionState, TransportCause,
            TransportErrorKind,
        };

        let account_id = AccountId("public-move".into());
        let vendor = super::super::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("public-move".into()),
            Box::new(|_| String::new()),
        );
        let mut targets = vec![
            ObjectId("known".into()),
            ObjectId("unknown".into()),
            ObjectId("lost".into()),
        ];
        let mut campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Move {
                destination: MembershipScope::Folder(FolderId("destination".into())),
                source: None,
            },
            &crate::test_common::StubAccount::new(Vec::new()),
            &account_id,
            &vendor,
            ProtocolKind::Graph,
            &crate::types::EngineConfig::default(),
        );
        let mut submission = campaign
            .begin_submission(0, &mut targets, &Default::default())
            .expect("submission");
        let replacement = Some(ObjectId("new-id".into()));
        let lost = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            None,
        )))
        .operation(AccountOperation::BulkMove)
        .protocol(Protocol::Ews)
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::InFlight,
        )))
        .try_build()
        .expect("lost EWS move response");
        let throttles = crate::throttle::ThrottleBucket::new();
        for item in [
            ItemOutcome::Succeeded(BatchSuccess::new(
                targets[0].clone(),
                MutationSuccess::Moved {
                    replacement: replacement.clone(),
                },
            )),
            ItemOutcome::Succeeded(BatchSuccess::new(
                targets[1].clone(),
                MutationSuccess::Moved { replacement: None },
            )),
            ItemOutcome::Uncertain(BatchUncertain::new(targets[2].clone(), lost)),
        ] {
            assert!(campaign.record_item(item, &mut submission, &throttles, &account_id));
        }
        assert!(submission.retry_ids.is_empty());
        assert!(unresolved_readback_ids(&campaign.outcomes).is_empty());
        let report = campaign.finalize();
        use crate::mutation::TargetOutcome;
        assert_eq!(report.applied(), 2);
        assert_eq!(
            report
                .targets
                .iter()
                .map(|row| (row.id.clone(), row.outcome.clone()))
                .collect::<Vec<_>>(),
            vec![
                (targets[0].clone(), TargetOutcome::Moved { replacement }),
                (
                    targets[1].clone(),
                    TargetOutcome::Moved { replacement: None }
                ),
                (targets[2].clone(), TargetOutcome::Unconfirmed),
            ]
        );
    }

    #[test]
    fn campaign_rejects_unsubmitted_object_in_every_outcome_lane() {
        use bifrost_types::{BatchFailure, BatchUncertain, ProtocolKind};

        let account_id = AccountId("unsubmitted-outcomes".into());
        let account = crate::test_common::StubAccount::new(Vec::new());
        let vendor = super::super::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("unsubmitted".into()),
            Box::new(|_| String::new()),
        );
        let requested = ObjectId("requested".into());
        let unrelated = ObjectId("not-submitted".into());
        let error = AccountError::unsupported(
            bifrost_types::AccountOperation::BulkDestroy,
            bifrost_types::Protocol::Imap,
        );
        let items = [
            ItemOutcome::Succeeded(BatchSuccess::new(
                unrelated.clone(),
                MutationSuccess::Applied,
            )),
            ItemOutcome::Failed(BatchFailure::new(unrelated.clone(), error.clone())),
            ItemOutcome::Uncertain(BatchUncertain::new(unrelated.clone(), error)),
        ];
        for item in items {
            let mut campaign = Campaign::new(
                vec![requested.clone()].into(),
                BulkPipelineOp::Destroy,
                &account,
                &account_id,
                &vendor,
                ProtocolKind::Imap,
                &crate::types::EngineConfig::default(),
            );
            campaign
                .outcomes
                .insert(requested.clone(), MutationBucket::InFlight);
            let mut submission =
                Submission::new(vec![requested.clone()], tokio::time::Instant::now());
            assert!(!campaign.record_item(
                item,
                &mut submission,
                &crate::throttle::ThrottleBucket::new(),
                &account_id,
            ));
            assert!(
                matches!(campaign.first_error, Some(Error::Account(ref error))
                if matches!(error.kind(), bifrost_types::AccountErrorKind::Internal(
                    bifrost_types::InternalErrorKind::AccountContract
                )))
            );
            assert_eq!(campaign.outcomes.len(), 1);
            assert_eq!(campaign.outcomes[&requested], MutationBucket::InFlight);
            assert!(!campaign.outcomes.contains_key(&unrelated));
            assert!(submission.answered.is_empty());
            assert!(submission.retry_ids.is_empty());
            assert!(submission.directives.is_empty());
            assert!(campaign.effects.is_empty());
            assert!(campaign.partial_commit_observations.is_empty());
        }
    }

    #[tokio::test]
    async fn campaign_rejects_unknown_duplicate_and_missing_answers() {
        for (answers, applied) in [
            (vec!["unrequested"], 0),
            (vec!["requested", "requested"], 1),
            (vec![], 0),
        ] {
            let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
                .build()
                .expect("engine");
            let id = AccountId("outcome-contract".into());
            let stub = crate::test_common::StubAccount::new(Vec::new());
            let mut script = answers
                .into_iter()
                .map(|answer| {
                    // Separate pages ensure duplicate detection spans the stream.
                    SyncEvent::Batch(Batch {
                        items: vec![ItemOutcome::Succeeded(BatchSuccess::new(
                            bifrost_types::ObjectId(answer.into()),
                            MutationSuccess::Applied,
                        ))],
                        page_boundary: PageBoundary::Final,
                        server_latency: Duration::ZERO,
                        bytes_in: 0,
                        checkpoint: None,
                    })
                })
                .collect::<Vec<_>>();
            script.push(SyncEvent::Done(None));
            *stub.bulk_flags_script.lock().unwrap() = Some(script);
            engine
                .attach(
                    id.clone(),
                    Arc::new(crate::test_common::StubFactory::queue(vec![Arc::new(stub)])),
                )
                .await
                .expect("attach");
            let vendor = crate::mutation::IdempotencyVendor::with_run_id(
                bifrost_types::RunId("contract".into()),
                Box::new(|_| String::new()),
            );
            let counters = engine
                .bulk_set_flags(
                    &id,
                    vec![ObjectId("requested".into())],
                    bifrost_types::FlagOp::Add(bifrost_types::FlagSet::from(["$seen".into()])),
                    &vendor,
                    bifrost_types::ProtocolKind::Imap,
                )
                .await
                .expect("partial campaign accounting");
            assert!(
                matches!(counters.error.as_deref(), Some(Error::Account(error))
                if matches!(error.kind(), bifrost_types::AccountErrorKind::Internal(
                    bifrost_types::InternalErrorKind::AccountContract
                )))
            );
            assert_eq!(counters.applied(), applied);
            assert_eq!(counters.pending(), 1 - applied);
            engine.detach(&id).await.expect("detach");
        }
    }

    #[tokio::test]
    async fn a_target_selected_twice_is_submitted_and_answered_once() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("duplicate-input".into());
        let stub = crate::test_common::StubAccount::new(Vec::new());
        // One answer only: if the duplicate reached the provider, the round
        // would end with a target unanswered and raise a contract error.
        *stub.bulk_flags_script.lock().unwrap() = Some(vec![
            SyncEvent::Batch(Batch {
                items: vec![ItemOutcome::Succeeded(BatchSuccess::new(
                    bifrost_types::ObjectId("twice".into()),
                    MutationSuccess::Applied,
                ))],
                page_boundary: PageBoundary::Final,
                server_latency: Duration::ZERO,
                bytes_in: 0,
                checkpoint: None,
            }),
            SyncEvent::Done(None),
        ]);
        engine
            .attach(
                id.clone(),
                Arc::new(crate::test_common::StubFactory::queue(vec![Arc::new(stub)])),
            )
            .await
            .expect("attach");
        let vendor = crate::mutation::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("duplicate".into()),
            Box::new(|_| String::new()),
        );
        let counters = engine
            .bulk_set_flags(
                &id,
                vec![ObjectId("twice".into()), ObjectId("twice".into())],
                bifrost_types::FlagOp::Add(bifrost_types::FlagSet::from(["$seen".into()])),
                &vendor,
                bifrost_types::ProtocolKind::Imap,
            )
            .await
            .expect("campaign");
        assert!(counters.error.is_none(), "{:?}", counters.error);
        assert_eq!(
            counters
                .targets
                .iter()
                .map(|row| (row.id.clone(), row.outcome.clone()))
                .collect::<Vec<_>>(),
            vec![(
                ObjectId("twice".into()),
                crate::mutation::TargetOutcome::Applied
            )]
        );
        engine.detach(&id).await.expect("detach");
    }

    #[test]
    fn retry_candidates_skip_engine_blocked_ids() {
        let id = ObjectId("blocked".into());
        let outcomes = HashMap::from([(id.clone(), MutationBucket::BlockedByEngine)]);
        let candidates = retry_candidates(
            std::slice::from_ref(&id),
            &HashSet::from([id.clone()]),
            &outcomes,
        );
        assert!(candidates.is_empty());
        assert_eq!(outcomes[&id], MutationBucket::BlockedByEngine);
    }
    fn origin_error(cause: bifrost_types::PrimaryCause) -> AccountError {
        bifrost_types::AccountErrorBuilder::new(cause)
            .scope(bifrost_types::ErrorScope::Cursor(CursorScope::Account))
            .try_build()
            .unwrap()
    }
    #[test]
    fn uncertain_origin_protects_dedupe_engine_and_terminal() {
        use bifrost_types::*;
        let dedupe = AccountErrorBuilder::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Graph,
                detail: None,
            },
        })
        .operation(AccountOperation::Send)
        .try_build()
        .unwrap();
        // A destroy's partial response creates nothing to deduplicate, so it
        // is check-only and reassertable.
        let destroy_partial = AccountErrorBuilder::new(PrimaryCause::Protocol {
            kind: ProtocolErrorKind::PartialResponse,
            wire: WireCause::MalformedResponse {
                protocol: Protocol::Graph,
                detail: None,
            },
        })
        .operation(AccountOperation::BulkDestroy)
        .try_build()
        .unwrap();
        assert_eq!(
            uncertain_origin(&destroy_partial),
            ReadbackOrigin::Reassertable
        );
        let engine = origin_error(PrimaryCause::State(StateCause::CursorInvalid {
            scope: CursorScope::Account,
        }));
        let terminal = AccountError::unsupported(AccountOperation::UpdateFlags, Protocol::Imap);
        for error in [&dedupe, &engine, &terminal] {
            assert_eq!(uncertain_origin(error), ReadbackOrigin::Protected);
        }
        let transport = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            None,
        )))
        .operation(AccountOperation::BulkDestroy)
        .push_cause(Cause::Attempt(AttemptCause::new(
            TransmissionState::InFlight,
        )))
        .try_build()
        .unwrap();
        assert_eq!(uncertain_origin(&transport), ReadbackOrigin::Reassertable);
        let conflict = origin_error(PrimaryCause::State(StateCause::ConcurrencyConflict));
        assert_eq!(uncertain_origin(&conflict), ReadbackOrigin::Reassertable);
        // An idempotent transport failure derives Retry(SameRequest): the
        // uncertainty lane replaced the blind retry with an observation.
        let same_request = AccountErrorBuilder::new(PrimaryCause::Transport(TransportCause::new(
            TransportErrorKind::Network,
            None,
        )))
        .operation(AccountOperation::UpdateFlags)
        .try_build()
        .unwrap();
        assert!(matches!(
            same_request.recovery(),
            RecoveryClass::Retry(advice) if advice.disposition == RetryDisposition::SameRequest
        ));
        assert_eq!(
            uncertain_origin(&same_request),
            ReadbackOrigin::Reassertable
        );
    }
    #[test]
    fn restored_scope_campaign_classifies_each_refusal_against_the_cursor_seen_then() {
        use bifrost_types::{BatchFailure, FolderId, PrimaryCause, ProtocolKind, StateCause};
        let account_id = AccountId("verdicts".into());
        let vendor = super::super::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("verdicts".into()),
            Box::new(|_| String::new()),
        );
        let mut targets = ["first", "second", "duplicate"]
            .map(|id| ObjectId(id.into()))
            .to_vec();
        let mut campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Destroy,
            &crate::test_common::StubAccount::new(Vec::new()),
            &account_id,
            &vendor,
            ProtocolKind::Imap,
            &crate::types::EngineConfig::default(),
        );
        let mut submission = campaign
            .begin_submission(0, &mut targets, &Default::default())
            .unwrap();
        let cursors = Arc::new(crate::cursor::CursorRegistry::new());
        let generation = crate::types::Incarnation::initial_generation();
        submission.attribute_to(generation, Arc::clone(&cursors));
        let scope = CursorScope::Folder(FolderId("restored".into()));
        let error = bifrost_types::AccountErrorBuilder::new(PrimaryCause::State(
            StateCause::ScopeRevoked {
                scope: scope.clone(),
            },
        ))
        .try_build()
        .unwrap();
        let throttles = crate::throttle::ThrottleBucket::new();
        let mut expected = Vec::new();
        for (index, id) in (0_u8..).zip(targets) {
            if index < 2 {
                cursors.delete(&scope);
                assert!(cursors.put(crate::test_common::cursor_for(&scope, &[index])));
                expected.push(crate::Stamp::at_receipt(
                    generation,
                    &cursors,
                    Some(&scope),
                    &error,
                ));
            }
            assert!(campaign.record_item(
                ItemOutcome::Failed(BatchFailure::new(id, error.clone())),
                &mut submission,
                &throttles,
                &account_id,
            ));
        }
        let stamps: Vec<_> = campaign
            .finish_submission(0, submission, false)
            .into_iter()
            .map(|request| match request {
                crate::ReopenRequest::Recovery { stamp, .. } => stamp,
                _ => panic!("expected a recovery request"),
            })
            .collect();
        assert_eq!(stamps, expected);
    }

    #[test]
    fn campaign_report_preserves_distinct_terminal_and_engine_errors() {
        use crate::mutation::TargetOutcome;
        use bifrost_types::{AccountOperation, BatchFailure, PrimaryCause, Protocol, ProtocolKind};

        let account_id = AccountId("row-errors".into());
        let vendor = super::super::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("row-errors".into()),
            Box::new(|_| String::new()),
        );
        let mut targets = vec![ObjectId("terminal".into()), ObjectId("blocked".into())];
        let mut campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Destroy,
            &crate::test_common::StubAccount::new(Vec::new()),
            &account_id,
            &vendor,
            ProtocolKind::Imap,
            &crate::types::EngineConfig::default(),
        );
        let mut submission = campaign
            .begin_submission(0, &mut targets, &Default::default())
            .expect("submission");
        let throttles = crate::throttle::ThrottleBucket::new();
        let terminal = AccountError::unsupported(AccountOperation::BulkDestroy, Protocol::Imap);
        let blocked = origin_error(PrimaryCause::State(
            bifrost_types::StateCause::CursorInvalid {
                scope: CursorScope::Account,
            },
        ));
        for (id, error) in targets.into_iter().zip([terminal.clone(), blocked.clone()]) {
            assert!(campaign.record_item(
                ItemOutcome::Failed(BatchFailure::new(id, error)),
                &mut submission,
                &throttles,
                &account_id,
            ));
        }
        campaign.finish_submission(0, submission, false);
        let report = campaign.finalize();
        assert_eq!(report.targets[0].outcome, TargetOutcome::FailedTerminal);
        assert_eq!(report.targets[1].outcome, TargetOutcome::BlockedByEngine);
        assert_eq!(
            report.targets[0].error.as_ref().unwrap().kind(),
            terminal.kind()
        );
        assert_eq!(
            report.targets[1].error.as_ref().unwrap().kind(),
            blocked.kind()
        );
    }

    #[test]
    fn failed_engine_and_terminal_items_never_enter_read_back() {
        use bifrost_types::*;
        let engine = origin_error(PrimaryCause::State(StateCause::CursorInvalid {
            scope: CursorScope::Account,
        }));
        let terminal = AccountError::unsupported(AccountOperation::UpdateFlags, Protocol::Imap);
        for (error, expected) in [
            (engine, MutationBucket::BlockedByEngine),
            (terminal, MutationBucket::FailedTerminal),
        ] {
            let mut outcomes = HashMap::new();
            let mut retry = Vec::new();
            let mut dedupe = 0;
            let mut advice = None;
            classify_item_outcome(
                ItemOutcome::Failed(BatchFailure::new(
                    bifrost_types::ObjectId("a".into()),
                    error,
                )),
                &mut outcomes,
                &mut retry,
                &mut dedupe,
                &crate::throttle::ThrottleBucket::default(),
                &AccountId("test".into()),
                &mut advice,
            );
            assert_eq!(outcomes[&ObjectId("a".into())], expected);
            assert!(unresolved_readback_ids(&outcomes).is_empty());
        }
    }

    #[test]
    fn retry_limit_counts_resubmissions_only() {
        assert!(!retry_available(1, 0));
        assert!(retry_available(1, 1));
        assert!(!retry_available(2, 1));
        assert!(retry_available(5, 5));
        assert!(!retry_available(6, 5));
    }

    #[test]
    fn weaker_success_has_its_own_bucket_and_never_replays() {
        let id = ObjectId("message".into());
        let mut outcomes = HashMap::new();
        let mut retries = Vec::new();
        let mut dedupe = 0;
        let throttles = crate::throttle::ThrottleBucket::new();
        let item = ItemOutcome::Succeeded(BatchSuccess::new(
            id.clone(),
            MutationSuccess::Downgraded {
                actual: MutationEffect::MovedToContainer(bifrost_types::ContainerId(
                    "trash".into(),
                )),
            },
        ));
        assert!(
            classify_item_outcome(
                item,
                &mut outcomes,
                &mut retries,
                &mut dedupe,
                &throttles,
                &AccountId("account".into()),
                &mut None,
            )
            .is_none()
        );
        assert_eq!(outcomes.get(&id), Some(&MutationBucket::Downgraded));
        assert!(retries.is_empty());
        assert!(unresolved_readback_ids(&outcomes).is_empty());
        let effect = MutationEffect::MovedToContainer(bifrost_types::ContainerId("trash".into()));
        assert_eq!(
            target_outcome(
                outcomes.get(&id).copied(),
                Handoff::Submitted,
                Some(effect.clone())
            ),
            crate::mutation::TargetOutcome::Downgraded(effect)
        );
    }

    #[test]
    fn non_landing_observation_is_pending_not_terminal() {
        use crate::mutation::TargetOutcome;
        for (bucket, expected) in [
            (
                MutationBucket::Mismatched,
                TargetOutcome::ObservedUnsatisfied,
            ),
            (
                MutationBucket::ReadyReassert,
                TargetOutcome::ObservedUnsatisfied,
            ),
            (MutationBucket::Unresolved, TargetOutcome::Unconfirmed),
        ] {
            let outcome = target_outcome(Some(bucket), Handoff::Submitted, None);
            assert!(outcome.is_pending());
            assert_eq!(outcome, expected);
        }
    }

    // Unsent is only for never-submitted targets; a submitted target is
    // engine-blocked only after an explicit refusal, otherwise unconfirmed.
    #[test]
    fn only_never_submitted_targets_are_unsent_or_blocked() {
        use crate::mutation::TargetOutcome;
        assert_eq!(
            target_outcome(Some(MutationBucket::BlockedByEngine), Handoff::Never, None),
            TargetOutcome::BlockedByEngine
        );
        assert_eq!(
            target_outcome(
                Some(MutationBucket::BlockedByEngine),
                Handoff::Refused,
                None
            ),
            TargetOutcome::BlockedByEngine
        );
        assert_eq!(
            target_outcome(Some(MutationBucket::PendingRetry), Handoff::Never, None),
            TargetOutcome::Unsent
        );
        assert_eq!(
            target_outcome(None, Handoff::Never, None),
            TargetOutcome::Unsent
        );
        assert_eq!(
            target_outcome(
                Some(MutationBucket::BlockedByEngine),
                Handoff::Submitted,
                None
            ),
            TargetOutcome::Unconfirmed
        );
    }

    #[tokio::test]
    async fn caller_conflict_is_preserved_instead_of_read_back_as_success() {
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let id = AccountId("caller-conflict".into());
        let mut stub = crate::test_common::StubAccount::new(Vec::new());
        stub.versioned_flags_error = Some(
            bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
                bifrost_types::StateCause::ConcurrencyConflict,
            ))
            .protocol(bifrost_types::Protocol::Imap)
            .operation(bifrost_types::AccountOperation::UpdateFlags)
            .try_build()
            .expect("valid conflict"),
        );
        let account = Arc::new(stub);
        engine
            .attach(
                id.clone(),
                Arc::new(crate::test_common::StubFactory::queue(vec![Arc::clone(
                    &account,
                )])),
            )
            .await
            .expect("attach");
        let vendor = crate::mutation::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("caller-version".into()),
            Box::new(|_| String::new()),
        );
        let counters = engine
            .bulk_set_flags_if_version(
                &id,
                vec![bifrost_types::MailMutationTarget {
                    id: ObjectId("one".into()),
                    expected_version: Some(bifrost_types::ServerVersion::ModSeq(100)),
                }],
                bifrost_types::FlagOp::Add(bifrost_types::FlagSet::from(["$seen".into()])),
                &vendor,
                bifrost_types::ProtocolKind::Imap,
            )
            .await
            .expect("campaign accounting");
        assert_eq!(
            counters
                .targets
                .iter()
                .map(|row| (row.id.clone(), row.outcome.clone()))
                .collect::<Vec<_>>(),
            vec![(
                ObjectId("one".into()),
                crate::mutation::TargetOutcome::FailedTerminal
            )]
        );
        assert!(matches!(
            counters.targets[0].error.as_ref().map(AccountError::kind),
            Some(bifrost_types::AccountErrorKind::ConcurrencyConflict)
        ));
        assert!(
            matches!(counters.error.as_deref(), Some(Error::Account(error))
            if matches!(error.kind(), bifrost_types::AccountErrorKind::ConcurrencyConflict))
        );
        {
            let seen = account.versioned_flags_seen.lock().unwrap();
            assert_eq!(seen.len(), 1, "a rejected caller token is never replayed");
            assert_eq!(
                seen[0].expected_version,
                Some(bifrost_types::ServerVersion::ModSeq(100))
            );
        }
        engine.detach(&id).await.expect("detach");
    }

    #[test]
    fn duplicate_targets_cannot_silently_choose_different_preconditions() {
        assert!(
            BulkTargets::versioned(vec![
                bifrost_types::MailMutationTarget {
                    id: ObjectId("one".into()),
                    expected_version: None
                },
                bifrost_types::MailMutationTarget {
                    id: ObjectId("one".into()),
                    expected_version: Some(bifrost_types::ServerVersion::ModSeq(100))
                },
            ])
            .is_err()
        );
    }
}

#[cfg(test)]
mod partial_commit_throttle_tests {
    use super::*;
    use bifrost_types::{
        AccountErrorBuilder, Application, CompensationOutcome, ErrorScope, ObjectId,
        PartialCommitBuilder, PrimaryCause, PrimaryLeg, PrincipalId, RetryHint, ServerCause,
        StepEffect, StepReplay, StepTargets, ThrottleBudget, ThrottleKey, ThrottleScope,
    };
    fn throttle(mailbox: &str, seconds: u64, budget: Option<&str>) -> AccountError {
        let mut builder =
            AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint: Some(RetryHint::After(Duration::from_secs(seconds))),
            }))
            .scope(ErrorScope::Owner {
                id: PrincipalId(mailbox.into()),
            })
            .with_throttle(|throttle| throttle.scope = Some(ThrottleScope::ScopedResource));
        if let Some(budget) = budget {
            builder =
                builder.with_throttle(|throttle| throttle.add_budget(ThrottleBudget::new(budget)));
        }
        builder.try_build().unwrap()
    }
    #[tokio::test(start_paused = true)]
    async fn observe_failure_throttles_holds_each_leg_under_its_own_scope() {
        let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
        let id = record.committed(
            StepEffect::Created,
            StepTargets::unknown(),
            StepReplay::Repeatable,
        );
        let sibling = throttle("A", 37, None);
        record.failed_sibling(
            Some(StepEffect::Updated),
            StepTargets::unknown(),
            StepReplay::Repeatable,
            Application::from_leaf(&sibling),
            sibling,
        );
        record.compensation(
            StepEffect::Deleted,
            StepTargets::unknown(),
            vec![id],
            CompensationOutcome::Unconfirmed(throttle("B", 53, Some("cleanup"))),
        );
        let error = AccountError::unsupported(
            bifrost_types::AccountOperation::Send,
            bifrost_types::Protocol::Graph,
        )
        .into_builder()
        .partial_commit(record)
        .try_build()
        .unwrap();
        assert!(error.recovery().is_terminal());
        let bucket = crate::throttle::ThrottleBucket::default();
        let account = AccountId("account".into());
        crate::recovery::observe_failure_throttles(&bucket, &account, &error);
        let now = tokio::time::Instant::now();
        assert_eq!(
            bucket.wait_for(
                &ThrottleKey::Owner {
                    account: account.clone(),
                    owner: PrincipalId("A".into())
                },
                now
            ),
            Some(Duration::from_secs(37))
        );
        assert_eq!(
            bucket.wait_for(&ThrottleKey::Budget(ThrottleBudget::new("cleanup")), now),
            Some(Duration::from_secs(53))
        );
        assert_eq!(
            bucket.wait_for(
                &ThrottleKey::Owner {
                    account: account.clone(),
                    owner: PrincipalId("B".into())
                },
                now
            ),
            None
        );
        assert_eq!(bucket.wait_for_account(&account, now), None);
    }

    fn paced_campaign() -> (Campaign, Vec<ObjectId>) {
        let account = crate::test_common::StubAccount::new(Vec::new());
        let vendor = super::super::IdempotencyVendor::with_run_id(
            bifrost_types::RunId("paced".into()),
            Box::new(|_| String::new()),
        );
        let targets = vec![ObjectId("a".into())];
        let campaign = Campaign::new(
            targets.clone().into(),
            BulkPipelineOp::Destroy,
            &account,
            &AccountId("paced".into()),
            &vendor,
            bifrost_types::ProtocolKind::Graph,
            &crate::types::EngineConfig::default(),
        );
        (campaign, targets)
    }

    fn hinted(hint: Option<bifrost_types::RetryHint>) -> RetryAdvice {
        RetryAdvice::new(
            bifrost_types::RetryDisposition::SameRequest,
            hint,
            bifrost_types::RetryReason::Transport,
            None,
        )
    }

    /// A round whose hints are zero, elapsed or absent still waits the
    /// engine's floor before the cohort writes again, and a zero stream hint
    /// does not erase a longer per-item one.
    ///
    /// Ablation: the old `retry_delay(stream.or(item))` replays the zero and
    /// elapsed cases at once and drops the per-item 30s to zero.
    #[tokio::test(start_paused = true)]
    async fn a_resubmission_waits_the_floor_and_the_latest_hint() {
        use bifrost_types::{MutationReassertion, RetryHint};
        let elapsed = RetryHint::At(std::time::SystemTime::now() - Duration::from_secs(60));
        let cases = [
            (
                Some(hinted(Some(RetryHint::After(Duration::ZERO)))),
                None,
                None,
            ),
            (Some(hinted(Some(elapsed))), None, None),
            (None, None, None),
            (
                Some(hinted(Some(RetryHint::After(Duration::ZERO)))),
                Some(hinted(Some(RetryHint::After(Duration::from_secs(30))))),
                Some(Duration::from_secs(30)),
            ),
        ];
        for (stream, item, at_least) in cases {
            let (mut campaign, targets) = paced_campaign();
            let mut remaining = targets.clone();
            let mut submission = campaign
                .begin_submission(
                    0,
                    &mut remaining,
                    &MutationReassertion {
                        set_flags: false,
                        destroy: false,
                    },
                )
                .expect("submission");
            submission.retry_ids = targets.clone();
            submission.terminated = true;
            submission.stream_termination_advice = stream;
            submission.item_retry_advice = item;
            let before = tokio::time::Instant::now();
            campaign.finish_submission(0, submission, false);
            assert_eq!(campaign.cohorts[0].remaining, targets, "the cohort replays");
            let wait = campaign.cohorts[0].retry_at - before;
            assert!(
                wait >= crate::recovery::HINTLESS_RETRY_WAIT,
                "resubmitted after {wait:?}"
            );
            if let Some(at_least) = at_least {
                assert!(wait >= at_least, "per-item hint dropped: {wait:?}");
            }
        }
    }

    /// A reassertion authorized by a read that came back early still waits
    /// out the write floor its round set.
    ///
    /// Ablation: resetting `retry_at` to now in `read_back` lets the
    /// reassertion write at once.
    #[tokio::test(start_paused = true)]
    async fn a_reassertion_keeps_the_write_floor() {
        use crate::mutation::readback::ObjectReadback;
        let reassertion = bifrost_types::MutationReassertion {
            set_flags: false,
            destroy: true,
        };
        let (mut campaign, targets) = paced_campaign();
        let mut remaining = targets.clone();
        let submission = campaign
            .begin_submission(0, &mut remaining, &reassertion)
            .expect("submission");
        let stop = bifrost_types::BulkStop::default();
        let mut input = submission.track_input(remaining.clone(), stop.clone(), |id| id);
        assert_eq!(
            futures::StreamExt::next(&mut input).await.as_ref(),
            targets.first()
        );
        stop.stop();
        campaign.account_unanswered_input(&submission);
        let floor = tokio::time::Instant::now() + Duration::from_secs(30);
        campaign.submit(
            0,
            &remaining,
            Vec::new(),
            tokio::time::Instant::now(),
            floor,
            false,
        );
        let report = HashMap::from([(targets[0].clone(), ObjectReadback::Unsatisfied)]);
        campaign.read_back(0, remaining, Some(&report), &reassertion);
        assert!(campaign.cohorts[0].phase == CohortPhase::Submitted);
        assert_eq!(campaign.cohorts[0].retry_at, floor);
    }
}
