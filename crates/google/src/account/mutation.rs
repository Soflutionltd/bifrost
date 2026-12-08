//! Gmail bulk mutation driver.
//!
//! The driver translates the operation once per stream, posts batches
//! against `users.messages.batchModify` / `batchDelete`, and emits
//! per-id verdicts as requests resolve them.
//! Errors funnel through `account_error::into_account_error`; the driver
//! never reaches for `RecoveryClass` directly.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use bifrost_types::{
    AccountError, AccountOperation, AccountStream, Batch, BatchFailure, BatchSuccess,
    BatchUncertain, BulkAdmissionGate, BulkMutationOutcome, BulkMutationStream, BulkStop,
    ContainerId, FlagOp, ItemOutcome, LabelId, MembershipScope, MutationEffect, MutationSuccess,
    ObjectId, PageBoundary, SyncEvent, Warning, WarningKind,
};
use futures::StreamExt;
use serde::Serialize;

use crate::client::GmailClient;
use crate::error::Error as GmailError;

use super::capabilities::{GMAIL_BATCH_MODIFY_LIMIT, GMAIL_MODIFY_LABEL_LIMIT};
use super::error as account_error;
use super::error::{
    GmailErrorContext, is_batch_delete_scope_failure, merge_delete_fallback_error, mutation_error,
    skipped_outcomes,
};
use super::flags;
use super::flags::{LABEL_TRASH, LabelPatch, translate_flag_op};
use super::scopes::{ScopeCache, labels_for_flags, refresh_scope_snapshot};

/// `batchModify` costs 50 quota units per call. With 1000 ids, a fully
/// 404-producing binary split has a finite worst case of 2n - 1 calls
/// (99,950 units), but that is still too much amplification for one mutation.
/// Once the first multi-id 404 starts recovery, cap that request and all later
/// `batchModify` calls at 128 (6,400 units). This leaves room for a 100-body
/// patch and a single missing id in a full-size batch while stopping mass-
/// delete fanout.
const MAX_404_BISECTION_REQUESTS: usize = 128;

pub(crate) fn bulk_set_flags_with_stop(
    client: Arc<GmailClient>,
    cache: ScopeCache,
    targets: AccountStream<ObjectId>,
    op: FlagOp,
    stop: BulkStop,
    gate: Arc<BulkAdmissionGate>,
) -> BulkMutationStream {
    if let Err(error) = op.validate_for_account(bifrost_types::Protocol::Gmail) {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    mutation_stream(
        client,
        cache,
        targets,
        MutationKind::SetFlags(op),
        stop,
        gate,
    )
}

pub(crate) fn bulk_move_with_stop(
    client: Arc<GmailClient>,
    cache: ScopeCache,
    targets: AccountStream<ObjectId>,
    destination: MembershipScope,
    source: Option<MembershipScope>,
    stop: BulkStop,
    gate: Arc<BulkAdmissionGate>,
) -> BulkMutationStream {
    mutation_stream(
        client,
        cache,
        targets,
        MutationKind::Move {
            destination,
            source,
        },
        stop,
        gate,
    )
}

pub(crate) fn bulk_destroy_with_stop(
    client: Arc<GmailClient>,
    cache: ScopeCache,
    targets: AccountStream<ObjectId>,
    stop: BulkStop,
    gate: Arc<BulkAdmissionGate>,
) -> BulkMutationStream {
    mutation_stream(client, cache, targets, MutationKind::Destroy, stop, gate)
}

fn mutation_stream(
    client: Arc<GmailClient>,
    cache: ScopeCache,
    mut targets: AccountStream<ObjectId>,
    kind: MutationKind,
    stop: BulkStop,
    gate: Arc<BulkAdmissionGate>,
) -> BulkMutationStream {
    gate.register(&stop);
    let operation = kind.operation();
    let (client, tally) = client.metered();
    let dispatched = Arc::new(AtomicBool::new(false));
    let client = Arc::new(client.with_dispatch_guard({
        let stop = stop.clone();
        let dispatched = Arc::clone(&dispatched);
        move || {
            if !gate.try_admit(&stop) {
                // Close may be between fencing the registry and waking
                // this submission. Treat the refusal as a stop immediately.
                stop.stop();
                return false;
            }
            dispatched.store(true, Ordering::Relaxed);
            true
        }
    }));
    Box::pin(async_stream::stream! {
        let patch = tokio::select! {
            biased;
            () = stop.stopped() => return,
            patch = prepare_patch(&client, &cache, &kind) => patch,
        };
        let patch = match patch {
            Ok(patch) => patch,
            Err(error) => {
                if !stop.is_stopped() {
                    yield SyncEvent::Terminated(error);
                }
                return;
            }
        };
        let mut lookahead = None;
        loop {
            let mut ids: Vec<_> = lookahead.take().into_iter().collect();
            let exhausted = loop {
                let next = tokio::select! {
                    biased;
                    () = stop.stopped() => break false,
                    next = targets.next() => next,
                };
                match next {
                    Some(id) if ids.len() < GMAIL_BATCH_MODIFY_LIMIT => ids.push(id),
                    Some(id) => {
                        lookahead = Some(id);
                        break false;
                    }
                    None => break true,
                }
            };
            let publication = Publication {
                started: Instant::now(),
                tally: &tally,
            };
            if stop.is_stopped() {
                ids.extend(lookahead.take());
                if !ids.is_empty() {
                    yield publication.batch(stopped_outcomes(ids), false);
                }
                return;
            }
            if ids.is_empty() {
                yield SyncEvent::Done(None);
                return;
            }

            let events = batch_events(
                MutationRequest { client: &client, stop: &stop, dispatched: &dispatched },
                &ids,
                patch.clone(),
                operation,
                publication,
                exhausted,
            );
            futures::pin_mut!(events);
            while let Some(event) = events.next().await {
                if matches!(event, SyncEvent::Terminated(_)) {
                    // The lookahead also belongs to this submission. It never
                    // entered the failed request, so a stop can still account for it.
                    if stop.is_stopped() && let Some(id) = lookahead.take() {
                        yield stopped_batch(id);
                    }
                    yield event;
                    return;
                }
                yield event;
            }
            if stop.is_stopped() {
                if let Some(id) = lookahead.take() {
                    yield stopped_batch(id);
                }
                return;
            }
            if exhausted {
                yield SyncEvent::Done(None);
                return;
            }
        }
    })
}

async fn prepare_patch(
    client: &Arc<GmailClient>,
    cache: &ScopeCache,
    kind: &MutationKind,
) -> Result<Option<Result<LabelPatch, MoveRefusal>>, AccountError> {
    match kind {
        MutationKind::SetFlags(op) => {
            let context = || GmailErrorContext::mutation(AccountOperation::UpdateFlags);
            let labels = labels_for_flags(client, cache)
                .await
                .map_err(|error| account_error::into_account_error(error, context()))?;
            let mut patch = translate_flag_op(op, &labels);
            if has_unresolved_label_id(&patch, &labels) {
                let snapshot = refresh_scope_snapshot(client, cache)
                    .await
                    .map_err(|error| account_error::into_account_error(error, context()))?;
                patch = translate_flag_op(op, &snapshot.labels);
            }
            Ok(Some(Ok(patch)))
        }
        MutationKind::Move {
            destination,
            source,
        } => Ok(Some(move_patch(destination, source.as_ref()))),
        MutationKind::Destroy => Ok(None),
    }
}

struct Publication<'a> {
    started: Instant,
    tally: &'a crate::client::ByteTally,
}

impl Publication<'_> {
    fn batch(
        &self,
        items: Vec<BulkMutationOutcome>,
        final_page: bool,
    ) -> SyncEvent<BulkMutationOutcome> {
        SyncEvent::Batch(Batch {
            items,
            page_boundary: if final_page {
                PageBoundary::Final
            } else {
                PageBoundary::Page
            },
            server_latency: self.started.elapsed(),
            bytes_in: self.tally.take(),
            checkpoint: None,
        })
    }
}

fn stopped_outcomes(ids: impl IntoIterator<Item = ObjectId>) -> Vec<BulkMutationOutcome> {
    ids.into_iter()
        .map(BulkMutationOutcome::StoppedBeforeDispatch)
        .collect()
}

fn stopped_batch(id: ObjectId) -> SyncEvent<BulkMutationOutcome> {
    SyncEvent::Batch(Batch {
        items: stopped_outcomes([id]),
        page_boundary: PageBoundary::Page,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: None,
    })
}

/// Whether translation left a well-formed `$gmail-label:<id>:<name>` flag
/// unsupported because the current vocabulary does not contain its id. A
/// known but read-only system label is not a cache miss and must not cause an
/// unnecessary refresh.
fn has_unresolved_label_id(patch: &LabelPatch, labels: &[crate::types::GmailLabel]) -> bool {
    patch.unsupported_flags.iter().any(|flag| {
        let flags::GmailFlag::Label { id, .. } = flags::GmailFlag::parse(flag) else {
            return false;
        };
        !labels.iter().any(|label| label.id == id)
    })
}

enum MutationKind {
    SetFlags(FlagOp),
    Move {
        destination: MembershipScope,
        source: Option<MembershipScope>,
    },
    Destroy,
}

impl MutationKind {
    fn operation(&self) -> AccountOperation {
        match self {
            Self::SetFlags(_) => AccountOperation::UpdateFlags,
            Self::Move { .. } => AccountOperation::BulkMove,
            Self::Destroy => AccountOperation::BulkDestroy,
        }
    }
}

/// Evidence across label bodies and 404 subdivisions. A published id stays
/// resolved so stopping a later request cannot publish it a second time.
struct MutationProgress {
    ids: Vec<ObjectId>,
    positions: HashMap<String, Vec<usize>>,
    body_count: usize,
    remaining: usize,
    completed_effect: Option<MutationEffect>,
    states: Vec<MutationIdProgress>,
}

enum MutationIdProgress {
    Active {
        acknowledged_bodies: usize,
        last_acknowledged_body: Option<usize>,
        in_flight: bool,
    },
    Finished(ItemOutcome<MutationSuccess>),
    Published,
}

impl MutationProgress {
    fn new(ids: &[ObjectId], body_count: usize) -> Self {
        let mut positions = HashMap::<String, Vec<usize>>::new();
        for (index, id) in ids.iter().enumerate() {
            positions.entry(id.0.clone()).or_default().push(index);
        }
        Self {
            ids: ids.to_vec(),
            positions,
            body_count,
            remaining: ids.len(),
            completed_effect: None,
            states: ids
                .iter()
                .map(|_| MutationIdProgress::Active {
                    acknowledged_bodies: 0,
                    last_acknowledged_body: None,
                    in_flight: false,
                })
                .collect(),
        }
    }

    fn begin(&mut self, ids: &[ObjectId]) {
        for id in ids {
            if let Some(indices) = self.positions.get(&id.0) {
                for &index in indices {
                    if let MutationIdProgress::Active { in_flight, .. } = &mut self.states[index] {
                        *in_flight = true;
                    }
                }
            }
        }
    }

    fn end_request(&mut self, ids: &[ObjectId]) {
        for id in ids {
            if let Some(indices) = self.positions.get(&id.0) {
                for &index in indices {
                    if let MutationIdProgress::Active { in_flight, .. } = &mut self.states[index] {
                        *in_flight = false;
                    }
                }
            }
        }
    }

    fn acknowledge(&mut self, ids: &[ObjectId], body_index: usize, unsupported: &[String]) {
        for id in ids {
            let Some(indices) = self.positions.get(&id.0) else {
                continue;
            };
            for &index in indices {
                let complete = match &mut self.states[index] {
                    MutationIdProgress::Active {
                        acknowledged_bodies,
                        last_acknowledged_body,
                        in_flight,
                    } => {
                        *in_flight = false;
                        if *last_acknowledged_body != Some(body_index) {
                            *acknowledged_bodies += 1;
                            *last_acknowledged_body = Some(body_index);
                        }
                        *acknowledged_bodies == self.body_count
                    }
                    MutationIdProgress::Finished(_) | MutationIdProgress::Published => false,
                };
                if complete {
                    let output = if let Some(actual) = &self.completed_effect {
                        MutationSuccess::Downgraded {
                            actual: actual.clone(),
                        }
                    } else if unsupported.is_empty() {
                        MutationSuccess::Applied
                    } else {
                        MutationSuccess::Downgraded {
                            actual: MutationEffect::FlagsPartiallyApplied {
                                unsupported: unsupported.to_vec(),
                            },
                        }
                    };
                    self.states[index] = MutationIdProgress::Finished(ItemOutcome::Succeeded(
                        BatchSuccess::new(self.ids[index].clone(), output),
                    ));
                }
            }
        }
    }

    fn finish_failures(&mut self, outcomes: Vec<ItemOutcome<MutationSuccess>>, not_found: bool) {
        for outcome in outcomes {
            let ItemOutcome::Failed(failure) = outcome else {
                continue;
            };
            let Some(indices) = self.positions.get(&failure.item.0) else {
                continue;
            };
            for &index in indices {
                let has_partial_effect = matches!(
                    &self.states[index],
                    MutationIdProgress::Active {
                        acknowledged_bodies,
                        ..
                    } if *acknowledged_bodies > 0
                );
                // A permanent non-404 refusal cannot erase an earlier
                // acknowledged body. `Failed` would claim no effect, so keep
                // the error but route the id through read-back as uncertain.
                let outcome = if has_partial_effect && !not_found {
                    ItemOutcome::Uncertain(BatchUncertain::new(
                        failure.item.clone(),
                        failure.error.clone(),
                    ))
                } else {
                    ItemOutcome::Failed(BatchFailure::new(
                        failure.item.clone(),
                        failure.error.clone(),
                    ))
                };
                if matches!(&self.states[index], MutationIdProgress::Active { .. }) {
                    self.states[index] = MutationIdProgress::Finished(outcome);
                }
            }
        }
    }

    fn take_completed(&mut self) -> Vec<BulkMutationOutcome> {
        let outcomes: Vec<_> = self
            .states
            .iter_mut()
            .filter_map(|state| {
                if !matches!(state, MutationIdProgress::Finished(_)) {
                    return None;
                }
                let MutationIdProgress::Finished(outcome) =
                    std::mem::replace(state, MutationIdProgress::Published)
                else {
                    unreachable!("finished outcome");
                };
                Some(BulkMutationOutcome::Outcome(outcome))
            })
            .collect();
        self.remaining -= outcomes.len();
        outcomes
    }

    fn outcomes_before_stop(
        &self,
        error: &AccountError,
        stopped: bool,
    ) -> Vec<BulkMutationOutcome> {
        self.ids
            .iter()
            .zip(&self.states)
            .filter_map(|(id, state)| match state {
                MutationIdProgress::Finished(outcome) => {
                    Some(BulkMutationOutcome::Outcome(outcome.clone()))
                }
                MutationIdProgress::Active {
                    acknowledged_bodies,
                    ..
                } if *acknowledged_bodies > 0 => {
                    // The per-id ledger knows about earlier accepted bodies;
                    // the failing request's error alone cannot describe them.
                    Some(BulkMutationOutcome::Outcome(ItemOutcome::Uncertain(
                        BatchUncertain::new(id.clone(), error.clone()),
                    )))
                }
                MutationIdProgress::Active {
                    in_flight: true, ..
                } => {
                    let outcome = ItemOutcome::from_submission_error(id.clone(), error.clone());
                    match outcome {
                        ItemOutcome::Uncertain(_) => Some(BulkMutationOutcome::Outcome(outcome)),
                        // A known refusal leaves these ids for re-issue after
                        // termination, just as an unattempted request does.
                        ItemOutcome::Failed(_) => None,
                        ItemOutcome::Succeeded(_) => {
                            unreachable!("submission errors cannot succeed")
                        }
                    }
                }
                MutationIdProgress::Active { .. } if stopped => {
                    Some(BulkMutationOutcome::StoppedBeforeDispatch(id.clone()))
                }
                MutationIdProgress::Active { .. } | MutationIdProgress::Published => None,
            })
            .collect()
    }
}

struct LocalVerdicts {
    items: Vec<ItemOutcome<MutationSuccess>>,
    warning: Option<Warning>,
}

fn label_patch(
    ids: &[ObjectId],
    patch: Result<LabelPatch, MoveRefusal>,
    operation: AccountOperation,
) -> Result<LabelPatch, LocalVerdicts> {
    // Scope errors and future operations are request refusals, not flag tokens.
    let patch = match patch {
        Ok(patch) if !patch.unsupported_operation => patch,
        result => {
            let detail = match result {
                Err(MoveRefusal::Destination) => "gmail move destination must be a label",
                Err(MoveRefusal::Source) => "gmail move source must be a label",
                Ok(_) => "unknown future FlagOp variant",
            };
            let error = account_error::into_account_error(
                GmailError::invalid_request(operation, detail),
                GmailErrorContext::mutation(operation),
            );
            return Err(LocalVerdicts {
                items: failed_outcomes(ids, &error),
                warning: None,
            });
        }
    };
    if patch.add_label_ids.is_empty() && patch.remove_label_ids.is_empty() {
        if patch.unsupported_flags.is_empty() {
            return Err(LocalVerdicts {
                items: skipped_outcomes(ids),
                warning: None,
            });
        }
        // Nothing Gmail can express, so no request goes out and nothing
        // changes. This is NOT a success of any flavour: `Skipped` claims
        // the target was already in the requested state, and `Downgraded`
        // claims the target changed into a weaker state - both are false
        // here, and both are contract-load-bearing for the other protocol
        // crates and for the engine's read-back guard. The honest lane is
        // a per-id failure classified `Unsupported`, which the recovery
        // table maps to a permanent no-retry outcome rather than to a
        // ClientBug that would poison the rest of the operation.
        let error = account_error::into_account_error(
            GmailError::unsupported_with(
                operation,
                format!(
                    "Gmail cannot represent any requested flag: {}",
                    patch.unsupported_flags.join(", ")
                ),
            ),
            GmailErrorContext::mutation(operation),
        );
        return Err(LocalVerdicts {
            items: failed_outcomes(ids, &error),
            warning: Some(unsupported_flags_warning(&patch.unsupported_flags)),
        });
    }
    Ok(patch)
}

/// Shared by the label bodies of one input batch. Calls before any 404 are
/// ordinary patch work; after a multi-id 404, count the root response and cap
/// all further `batchModify` calls so multiple label chunks cannot restart the
/// same expensive bisection budget.
struct NotFoundBisectionBudget {
    limit: usize,
    requests: usize,
    active: bool,
}

impl NotFoundBisectionBudget {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            requests: 0,
            active: false,
        }
    }

    fn before_request(&mut self) -> bool {
        !self.active || self.charge_request()
    }

    fn start_after_not_found(&mut self) -> bool {
        if self.active {
            true
        } else {
            self.active = true;
            self.charge_request()
        }
    }

    fn charge_request(&mut self) -> bool {
        if self.requests >= self.limit {
            return false;
        }
        self.requests += 1;
        true
    }
}

fn bisection_budget_error(operation: AccountOperation, limit: usize) -> AccountError {
    // Every request sent before this local stop already returned a response,
    // so this limit error carries acknowledged rather than in-flight evidence.
    account_error::into_account_error(
        GmailError::limit_exceeded_after_response(format!(
            "gmail batchModify 404 recovery exceeded its {limit}-request budget"
        )),
        GmailErrorContext::mutation(operation),
    )
}

enum BatchEnd {
    Stopped,
    Failed(AccountError),
}

impl BatchEnd {
    fn evidence(&self, operation: AccountOperation) -> AccountError {
        match self {
            Self::Stopped => {
                AccountError::account_closed(operation, bifrost_types::Protocol::Gmail)
            }
            Self::Failed(error) => error.clone(),
        }
    }
}

enum RequestResult {
    Answer(crate::Result<()>),
    Stopped { dispatched: bool },
}

struct MutationRequest<'a> {
    client: &'a GmailClient,
    stop: &'a BulkStop,
    dispatched: &'a AtomicBool,
}

impl MutationRequest<'_> {
    async fn post(
        &self,
        path: &str,
        body: &impl Serialize,
        replay: bifrost_net::ReplayPolicy,
    ) -> RequestResult {
        self.dispatched.store(false, Ordering::Relaxed);
        tokio::select! {
            // A ready answer wins. Net checks admission after its waits,
            // including on retries, so this poll cannot admit work past stop.
            biased;
            result = self.client.post_no_content(path, body, replay) => {
                if result.is_err() && self.stop.is_stopped()
                    && !self.dispatched.load(Ordering::Relaxed)
                {
                    RequestResult::Stopped { dispatched: false }
                } else {
                    RequestResult::Answer(result)
                }
            }
            () = self.stop.stopped() => RequestResult::Stopped {
                dispatched: self.dispatched.load(Ordering::Relaxed),
            },
        }
    }
}

fn batch_events<'a>(
    request: MutationRequest<'a>,
    ids: &'a [ObjectId],
    patch: Option<Result<LabelPatch, MoveRefusal>>,
    operation: AccountOperation,
    mut publication: Publication<'a>,
    exhausted: bool,
) -> impl futures::Stream<Item = SyncEvent<BulkMutationOutcome>> + Send + 'a {
    async_stream::stream! {
        let stop = request.stop;
        let mut primary_refusal = None;
        let patch = match patch {
            Some(patch) => patch,
            None => {
                let body = BatchDeleteRequest {
                    ids: ids.iter().map(|id| id.0.clone()).collect(),
                };
                let mut progress = MutationProgress::new(ids, 1);
                let result = request.post("/messages/batchDelete", &body, bifrost_net::ReplayPolicy::Never).await;
                match result {
                    RequestResult::Answer(Err(error)) if is_batch_delete_scope_failure(&error) => {
                        primary_refusal = Some(account_error::into_account_error(
                            error, GmailErrorContext::mutation(operation),
                        ));
                        Ok(flags::move_placement_patch(LABEL_TRASH, None))
                    }
                    result => {
                        match record_response(result, ids, &mut progress, operation, 0, &[]) {
                            Ok(()) => yield publication.batch(progress.take_completed(), exhausted),
                            Err(end) => {
                                let items = progress.outcomes_before_stop(&end.evidence(operation), stop.is_stopped());
                                if !items.is_empty() {
                                    yield publication.batch(items, false);
                                }
                                if let BatchEnd::Failed(error) = end {
                                    yield SyncEvent::Terminated(error);
                                }
                            }
                        }
                        return;
                    }
                }
            }
        };
        let patch = match label_patch(ids, patch, operation) {
            Ok(patch) => patch,
            Err(LocalVerdicts { items, warning }) => {
                yield publication.batch(items.into_iter().map(BulkMutationOutcome::Outcome).collect(), exhausted);
                if let Some(warning) = warning {
                    yield SyncEvent::Warning(warning);
                }
                return;
            }
        };
        let bodies = batch_modify_bodies(ids, &patch);
        let mut progress = MutationProgress::new(ids, bodies.len());
        if primary_refusal.is_some() {
            progress.completed_effect = Some(MutationEffect::MovedToContainer(
                ContainerId(LABEL_TRASH.to_string()),
            ));
        }
        let mut live_ids = ids.to_vec();
        let mut budget = NotFoundBisectionBudget::new(MAX_404_BISECTION_REQUESTS);
        let result = 'patch: {
            for (body_index, template) in bodies.into_iter().enumerate() {
                if live_ids.is_empty() {
                    break;
                }
                let mut pending = vec![std::mem::take(&mut live_ids)];
                while let Some(part) = pending.pop() {
                    if stop.is_stopped() {
                        break 'patch Err(BatchEnd::Stopped);
                    }
                    if !budget.before_request() {
                        break 'patch Err(BatchEnd::Failed(bisection_budget_error(operation, budget.limit)));
                    }
                    let body = BatchModifyRequest {
                        ids: part.iter().map(|id| id.0.clone()).collect(),
                        add_label_ids: template.add_label_ids.clone(),
                        remove_label_ids: template.remove_label_ids.clone(),
                    };
                    let result = request.post("/messages/batchModify", &body, bifrost_net::ReplayPolicy::Idempotent).await;
                    if let RequestResult::Answer(Err(error)) = &result
                        && is_not_found(error) && part.len() > 1
                    {
                        if !budget.start_after_not_found() {
                            break 'patch Err(BatchEnd::Failed(bisection_budget_error(operation, budget.limit)));
                        }
                        let midpoint = part.len() / 2;
                        pending.push(part[midpoint..].to_vec());
                        pending.push(part[..midpoint].to_vec());
                        continue;
                    }
                    if matches!(result, RequestResult::Answer(Ok(()))) {
                        live_ids.extend(part.iter().cloned());
                    }
                    if let Err(error) = record_response(
                        result, &part, &mut progress, operation, body_index, &patch.unsupported_flags,
                    ) {
                        break 'patch Err(error);
                    }

                    // Yield before polling another request. A later stop or
                    // failure cannot hide a verdict this response settled.
                    let items = progress.take_completed();
                    if !items.is_empty() {
                        yield publication.batch(items, exhausted && progress.remaining == 0);
                        publication.started = Instant::now();
                    }
                }
            }
            Ok(())
        };
        if let Err(end) = result {
            let items = progress.outcomes_before_stop(&end.evidence(operation), stop.is_stopped());
            if !items.is_empty() {
                yield publication.batch(items, false);
            }
            if let BatchEnd::Failed(error) = end {
                let error = match primary_refusal {
                    Some(primary) => merge_delete_fallback_error(error, &primary),
                    None => error,
                };
                yield SyncEvent::Terminated(error);
            }
        } else if !patch.unsupported_flags.is_empty() {
            yield SyncEvent::Warning(unsupported_flags_warning(&patch.unsupported_flags));
        }
    }
}

fn record_response(
    result: RequestResult,
    part: &[ObjectId],
    progress: &mut MutationProgress,
    operation: AccountOperation,
    body_index: usize,
    unsupported: &[String],
) -> Result<(), BatchEnd> {
    match result {
        RequestResult::Answer(Ok(())) => progress.acknowledge(part, body_index, unsupported),
        RequestResult::Answer(Err(error)) => {
            // The error class carries the request's transmission evidence.
            // Track the affected ids until it has been classified.
            progress.begin(part);
            let not_found = is_not_found(&error);
            let outcomes = mutation_error(part, error, GmailErrorContext::mutation(operation))
                .map_err(BatchEnd::Failed)?;
            progress.end_request(part);
            progress.finish_failures(outcomes, not_found);
        }
        RequestResult::Stopped { dispatched: true } => {
            progress.begin(part);
            return Err(BatchEnd::Failed(account_error::shutdown_inflight_error(
                operation,
            )));
        }
        RequestResult::Stopped { dispatched: false } => return Err(BatchEnd::Stopped),
    }
    Ok(())
}

/// Lower one `LabelPatch` onto the `batchModify` request bodies that carry
/// it, splitting the label lists at `GMAIL_MODIFY_LABEL_LIMIT`.
///
/// `GMAIL_BATCH_MODIFY_LIMIT` bounds the ids, and the caller has already
/// chunked against it. Nothing bounds the LABEL lists on the way in:
/// `flags::patch_for_set` names every user label in the account in
/// `removeLabelIds` by construction, so an account with more than a
/// hundred labels overruns Gmail's documented per-update label cap on
/// every exact-set. The 404 recovery bisects only the id list, which does
/// not shrink the label list at all, so the label split has to happen
/// here instead.
///
/// Splitting is sound because a label patch is state-independent and
/// idempotent: each request asserts an absolute add-or-remove for labels
/// it names and says nothing about the rest. Applying every body to each
/// live id therefore converges on the same final label set as one
/// oversized request would have. A 404 can narrow the live id list for
/// the remaining bodies, but no later label chunk is skipped for an id
/// that survived the failed body's bisection. Only intermediate states
/// are observable, and Gmail offers no atomicity across ids in one call
/// either. The single caveat is a caller CONTRADICTION - the same label in
/// both lists, pinned in `flags` as removal-wins - whose resolution is
/// per-request, so a contradiction split across bodies resolves by last
/// write rather than by removal. That patch is malformed on the way in;
/// this does not make it more so.
///
/// Common accounts stay far under the cap and get exactly one body, i.e.
/// the pre-chunking request, unchanged.
fn batch_modify_bodies(ids: &[ObjectId], patch: &LabelPatch) -> Vec<BatchModifyRequest> {
    let message_ids: Vec<String> = ids.iter().map(|id| id.0.clone()).collect();
    let mut adds = patch.add_label_ids.chunks(GMAIL_MODIFY_LABEL_LIMIT);
    let mut removes = patch.remove_label_ids.chunks(GMAIL_MODIFY_LABEL_LIMIT);
    let mut bodies = Vec::new();
    loop {
        let (add, remove) = (adds.next(), removes.next());
        if add.is_none() && remove.is_none() {
            break;
        }
        bodies.push(BatchModifyRequest {
            ids: message_ids.clone(),
            add_label_ids: add.unwrap_or_default().to_vec(),
            remove_label_ids: remove.unwrap_or_default().to_vec(),
        });
    }
    bodies
}

fn is_not_found(error: &GmailError) -> bool {
    // Keep the bisection predicate narrow. Gmail's batchModify contract
    // exposes message ids only as strings and publishes no syntax grammar or
    // per-id detail for `invalidArgument`; a 400 can also describe a shared
    // label body. Splitting every 400 could turn one invalid patch into up to
    // roughly 2n requests without establishing which id was malformed. Until
    // Gmail gives item-specific evidence or documents a local id grammar, a
    // generic 400 stays a batch failure.
    // AccountOperation::skips_absent_target applies only to confirmed subject
    // absence. Do not turn this predicate into a skip decision: Outlook users
    // must see a missing destination label as an error, including after the
    // request has been bisected to one message. batchDelete likewise has no
    // per-id answer from which to infer which subjects were already absent.
    // A status-only 404 still cannot distinguish an absent message from an
    // absent label: batchModify supplies no per-id result, so singleton
    // classification can be wrong if Gmail uses 404 for either resource.
    // Keep this ambiguity visible until a provider contract or captured
    // response establishes a safe way to distinguish them. The current REST
    // reference (https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/batchModify)
    // documents the label lists and empty success response, but no error
    // contract identifying which resource a 404 names. A canned missing-label
    // test would merely encode our guess, so it cannot justify changing this
    // predicate or the shared 128-request budget.
    account_error::response_parts_for_write(error).is_some_and(|(status, _)| status == 404)
}

fn failed_outcomes(ids: &[ObjectId], error: &AccountError) -> Vec<ItemOutcome<MutationSuccess>> {
    ids.iter()
        .map(|id| ItemOutcome::Failed(BatchFailure::new(id.clone(), error.clone())))
        .collect()
}

fn unsupported_flags_warning(unsupported: &[String]) -> Warning {
    Warning::support_only(
        WarningKind::StrategyDowngraded,
        format!("Gmail could not apply flags: {}", unsupported.join(", ")),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MoveRefusal {
    Destination,
    Source,
}

/// Translate a bulk move destination (and optional source) into a
/// Gmail label patch.
///
/// Gmail has no "move" verb; a move is an add plus the removal of every
/// container the message is leaving. The exclusive-container half of
/// that is destination-derived and lives in
/// [`flags::move_placement_patch`], shared with the single-object
/// builders in `pim.rs` so both entry points agree on the wire shape.
///
/// `source` covers the part the destination cannot imply: a *user*
/// label the message is being filed out of. Folding it into the same
/// `batchModify` is what lets a consumer drop the O(n) "bulk_move plus
/// a per-id `remove_from_container`" composition - Gmail's
/// `batchModify` expresses add-and-remove in one request.
fn move_patch(
    destination: &MembershipScope,
    source: Option<&MembershipScope>,
) -> Result<LabelPatch, MoveRefusal> {
    let Some(LabelId(destination_id)) = as_label(destination) else {
        return Err(MoveRefusal::Destination);
    };
    let source_id = match source {
        None => None,
        Some(scope) => {
            let Some(LabelId(id)) = as_label(scope) else {
                return Err(MoveRefusal::Source);
            };
            Some(id.as_str())
        }
    };
    Ok(flags::move_placement_patch(destination_id, source_id))
}

fn as_label(scope: &MembershipScope) -> Option<&LabelId> {
    match scope {
        MembershipScope::Label(label) => Some(label),
        _ => None,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchModifyRequest {
    ids: Vec<String>,
    add_label_ids: Vec<String>,
    remove_label_ids: Vec<String>,
}

#[derive(Serialize)]
struct BatchDeleteRequest {
    ids: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_net::RetryPolicy;
    use bifrost_net::auth::StaticTokenSource;
    use bifrost_net::test_support::{Canned, ScriptedDispatch};
    use bifrost_net::{NetConfig, test_support};
    use bifrost_types::FolderId;
    use bytes::Bytes;
    use reqwest::StatusCode;
    use std::time::Instant;

    use futures::stream;

    type ItemEvent = SyncEvent<ItemOutcome<MutationSuccess>>;

    fn item_events(events: BulkMutationStream) -> AccountStream<ItemEvent> {
        Box::pin(events.map(|event| {
            match event {
                SyncEvent::Batch(batch) => SyncEvent::Batch(Batch {
                    items: batch
                        .items
                        .into_iter()
                        .map(|item| {
                            let BulkMutationOutcome::Outcome(outcome) = item else {
                                panic!("expected a regular item outcome, got {item:?}");
                            };
                            outcome
                        })
                        .collect(),
                    page_boundary: batch.page_boundary,
                    server_latency: batch.server_latency,
                    bytes_in: batch.bytes_in,
                    checkpoint: batch.checkpoint,
                }),
                SyncEvent::Warning(warning) => SyncEvent::Warning(warning),
                SyncEvent::Terminated(error) => SyncEvent::Terminated(error),
                SyncEvent::Done(checkpoint) => SyncEvent::Done(checkpoint),
                other => panic!("unexpected mutation event: {other:?}"),
            }
        }))
    }

    fn bulk_set_flags(
        client: Arc<GmailClient>,
        cache: ScopeCache,
        targets: AccountStream<ObjectId>,
        op: FlagOp,
    ) -> AccountStream<ItemEvent> {
        item_events(bulk_set_flags_with_stop(
            client,
            cache,
            targets,
            op,
            BulkStop::default(),
            Arc::default(),
        ))
    }

    fn bulk_move(
        client: Arc<GmailClient>,
        cache: ScopeCache,
        targets: AccountStream<ObjectId>,
        destination: MembershipScope,
        source: Option<MembershipScope>,
    ) -> AccountStream<ItemEvent> {
        item_events(bulk_move_with_stop(
            client,
            cache,
            targets,
            destination,
            source,
            BulkStop::default(),
            Arc::default(),
        ))
    }

    fn bulk_destroy(
        client: Arc<GmailClient>,
        cache: ScopeCache,
        targets: AccountStream<ObjectId>,
    ) -> AccountStream<ItemEvent> {
        item_events(bulk_destroy_with_stop(
            client,
            cache,
            targets,
            BulkStop::default(),
            Arc::default(),
        ))
    }

    fn batch_items(events: &[ItemEvent]) -> Vec<ItemOutcome<MutationSuccess>> {
        events
            .iter()
            .flat_map(|event| match event {
                SyncEvent::Batch(batch) => batch.items.as_slice(),
                _ => &[],
            })
            .cloned()
            .collect()
    }

    fn canned(status: StatusCode) -> Canned {
        Canned::Response {
            status,
            headers: reqwest::header::HeaderMap::new(),
            body: if status == StatusCode::NOT_FOUND {
                Bytes::from_static(br#"{"error":{"code":404,"status":"NOT_FOUND"}}"#)
            } else {
                Bytes::new()
            },
        }
    }

    fn canned_json(status: StatusCode, body: &'static [u8]) -> Canned {
        Canned::Response {
            status,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from_static(body),
        }
    }

    #[test]
    fn shutdown_evidence_preserves_dispatched_and_unattempted_lanes() {
        let ids = [ObjectId("sent".into()), ObjectId("pending".into())];
        let mut progress = MutationProgress::new(&ids, 1);
        progress.begin(&ids[..1]);
        let error = account_error::shutdown_inflight_error(AccountOperation::BulkDestroy);
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::InFlight
        )));
        let outcomes = progress.outcomes_before_stop(&error, true);
        assert!(
            matches!(outcomes.as_slice(), [BulkMutationOutcome::Outcome(ItemOutcome::Uncertain(entry)),
                BulkMutationOutcome::StoppedBeforeDispatch(id)]
            if entry.item.0 == "sent" && id.0 == "pending")
        );
    }

    /// A batch already on the wire when `close()` fires must not vanish.
    /// Gmail may have applied it, so every consumed id owes the engine an
    /// `Uncertain` lane plus a terminator carrying `InFlight` evidence.
    #[tokio::test(start_paused = true)]
    async fn mutation_cancelled_mid_flight_reports_uncertain_for_every_dispatched_id() {
        let (client, script) = scripted_client(vec![Canned::Pending, Canned::Pending]);
        let shutdown = BulkStop::default();
        let mut events = item_events(bulk_destroy_with_stop(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([
                ObjectId("m1".to_string()),
                ObjectId("m2".to_string()),
            ])),
            shutdown.clone(),
            Arc::default(),
        ));
        let started = tokio::time::Instant::now();
        let collected = tokio::spawn(async move {
            let mut out = Vec::new();
            while let Some(event) = events.next().await {
                out.push(event);
            }
            out
        });
        while script.requests().is_empty() {
            tokio::task::yield_now().await;
        }
        shutdown.stop();
        let events = tokio::time::timeout(std::time::Duration::from_secs(1), collected)
            .await
            .expect("cancellation must beat the one-second deadline")
            .expect("mutation task joins");
        // Elapsed time and request count are what separate an observed
        // token from a stream that merely ran out of scripted answers.
        assert_eq!(started.elapsed(), std::time::Duration::ZERO);
        assert_eq!(script.requests().len(), 1);

        assert_eq!(events.len(), 2, "expected one batch then a terminator");
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("expected the uncertain batch first, got {:?}", events[0]);
        };
        assert_eq!(
            batch.page_boundary,
            PageBoundary::Page,
            "an abandoned batch must never claim a final page"
        );
        let uncertain = batch
            .items
            .iter()
            .map(|item| match item {
                ItemOutcome::Uncertain(entry) => entry.item.0.clone(),
                other => panic!("dispatched ids must be Uncertain, got {other:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(uncertain, vec!["m1".to_string(), "m2".to_string()]);
        let ItemOutcome::Uncertain(entry) = &batch.items[0] else {
            unreachable!()
        };
        assert!(
            entry.error.chain().iter().any(|cause| matches!(
                cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::InFlight
            )),
            "the uncertain lane must carry InFlight transmission evidence"
        );
        assert!(matches!(&events[1], SyncEvent::Terminated(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_bisection_keeps_resolved_lanes_and_marks_in_flight_ids_uncertain() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NOT_FOUND),
            Canned::Pending,
        ]);
        let shutdown = BulkStop::default();
        let mut events = item_events(bulk_move_with_stop(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter(
                ["a", "b", "c", "d"].map(|id| ObjectId(id.to_string())),
            )),
            label("INBOX"),
            None,
            shutdown.clone(),
            Arc::default(),
        ));
        let collected = tokio::spawn(async move {
            let mut out = Vec::new();
            while let Some(event) = events.next().await {
                out.push(event);
            }
            out
        });
        while script.requests().len() < 5 {
            tokio::task::yield_now().await;
        }
        shutdown.stop();
        let events = tokio::time::timeout(std::time::Duration::from_secs(1), collected)
            .await
            .expect("cancellation must end the in-flight sub-batch")
            .expect("mutation task joins");

        assert_eq!(
            events.len(),
            4,
            "expected three verdict batches and a terminator"
        );
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("the bisection outcomes must precede termination");
        };
        assert_eq!(batch.page_boundary, PageBoundary::Page);
        assert!(matches!(
            batch_items(&events).as_slice(),
            [
                ItemOutcome::Succeeded(first),
                ItemOutcome::Succeeded(second),
                ItemOutcome::Failed(missing),
                ItemOutcome::Uncertain(in_flight),
            ] if first.item.0 == "a"
                && second.item.0 == "b"
                && missing.item.0 == "c"
                && in_flight.item.0 == "d"
        ));
        let ItemOutcome::Uncertain(in_flight) = &batch_items(&events)[3] else {
            unreachable!()
        };
        assert!(in_flight.error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::InFlight
        )));
        assert!(matches!(&events[3], SyncEvent::Terminated(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_trash_fallback_preserves_downgraded_sub_batch() {
        let forbidden = Canned::Response {
            status: StatusCode::FORBIDDEN,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from_static(
                br#"{"error":{"code":403,"errors":[{"reason":"forbidden"}]}}"#,
            ),
        };
        let (client, script) = scripted_client(vec![
            forbidden,
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            Canned::Pending,
        ]);
        let shutdown = BulkStop::default();
        let events = item_events(bulk_destroy_with_stop(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter(
                ["trashed", "pending"].map(|id| ObjectId(id.to_string())),
            )),
            shutdown.clone(),
            Arc::default(),
        ));
        let collected = tokio::spawn(collect_events(events));
        while script.requests().len() < 4 {
            tokio::task::yield_now().await;
        }
        shutdown.stop();
        let events = tokio::time::timeout(std::time::Duration::from_secs(1), collected)
            .await
            .expect("shutdown must end the pending trash sub-batch")
            .expect("mutation task joins");

        assert_eq!(script.requests().len(), 4);
        assert_eq!(
            events.len(),
            3,
            "expected two verdict batches and a terminator"
        );
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("trash outcomes must precede termination");
        };
        assert_eq!(batch.page_boundary, PageBoundary::Page);
        assert!(matches!(
            batch_items(&events).as_slice(),
            [ItemOutcome::Succeeded(trashed), ItemOutcome::Uncertain(pending)]
                if trashed.item.0 == "trashed"
                    && trashed.output == MutationSuccess::Downgraded {
                        actual: MutationEffect::MovedToContainer(ContainerId("TRASH".to_string())),
                    }
                    && pending.item.0 == "pending"
        ));
        let ItemOutcome::Uncertain(pending) = &batch_items(&events)[1] else {
            unreachable!()
        };
        assert!(pending.error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::InFlight
        )));
        assert!(matches!(&events[2], SyncEvent::Terminated(_)));
    }

    /// The mirror case: cancellation BEFORE any byte crosses the
    /// side-effect boundary owes nothing and reports nothing.
    #[tokio::test(start_paused = true)]
    async fn mutation_cancelled_before_dispatch_reports_nothing() {
        let (client, script) = scripted_client(vec![Canned::Pending]);
        let shutdown = BulkStop::default();
        shutdown.stop();
        let mut events = item_events(bulk_destroy_with_stop(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            shutdown,
            Arc::default(),
        ));
        assert!(events.next().await.is_none());
        assert!(script.requests().is_empty());
    }

    #[tokio::test]
    async fn bulk_stop_publishes_a_committed_part_before_close_fences_the_next_request() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                br#"{"emailAddress":"user@example.test","historyId":"1"}"#,
            ),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NO_CONTENT),
        ]);
        use bifrost_types::Account;

        let account = super::super::GoogleAccount::open(client, None)
            .await
            .expect("open account");
        let mut events = account.bulk_move(
            Box::pin(stream::iter(
                ["committed", "buffered"].map(|id| ObjectId(id.into())),
            )),
            BulkStop::default(),
            label("INBOX"),
        );

        let Some(SyncEvent::Batch(batch)) = events.next().await else {
            panic!("expected the verdict of the first successful request");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))]
                if success.item.0 == "committed"
        ));
        assert_eq!(batch.page_boundary, PageBoundary::Page);
        assert_eq!(script.requests().len(), 3);

        let _close = account.close();
        let Some(SyncEvent::Batch(batch)) = events.next().await else {
            panic!("expected the stopped sibling");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [BulkMutationOutcome::StoppedBeforeDispatch(id)] if id.0 == "buffered"
        ));
        assert!(events.next().await.is_none());
        assert_eq!(script.requests().len(), 3);
    }

    #[tokio::test]
    async fn bulk_stop_wins_when_a_queued_write_gains_transport_capacity() {
        let limit = crate::transport::GMAIL_DATA_CONCURRENCY;
        let mut steps: Vec<_> = (0..limit).map(|_| Canned::Pending).collect();
        steps.push(canned(StatusCode::NO_CONTENT));
        let (client, script) = scripted_client(steps);
        let mut held = Vec::new();
        for _ in 0..limit {
            let mut request = Box::pin(client.get::<serde_json::Value>("/profile"));
            assert!(futures::poll!(&mut request).is_pending());
            held.push(request);
        }
        assert_eq!(script.requests().len(), limit);
        let stop = BulkStop::default();
        let mut events = bulk_destroy_with_stop(
            Arc::clone(&client),
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("queued".into())])),
            stop.clone(),
            Arc::default(),
        );
        assert!(futures::poll!(events.next()).is_pending());
        assert_eq!(script.requests().len(), limit);

        // Both branches are ready on the next poll. The HTTP dispatch
        // guard must reject the write even though the request is polled first.
        drop(held.pop());
        stop.stop();
        let Some(SyncEvent::Batch(batch)) = events.next().await else {
            panic!("expected a stopped verdict for the queued target");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [BulkMutationOutcome::StoppedBeforeDispatch(id)] if id.0 == "queued"
        ));
        assert!(events.next().await.is_none());
        assert_eq!(script.requests().len(), limit);
    }

    fn scripted_client(steps: Vec<Canned>) -> (Arc<GmailClient>, Arc<ScriptedDispatch>) {
        let script = ScriptedDispatch::new(steps);
        let net = test_support::scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::new(StaticTokenSource::new("token", None)),
            RetryPolicy::disabled(),
        );
        (
            Arc::new(GmailClient::with_account_net("https://gmail.test", net)),
            script,
        )
    }

    fn fresh_cache(labels: Vec<crate::types::GmailLabel>) -> ScopeCache {
        Arc::new(super::super::scopes::ScopeCacheState::new(
            super::super::scopes::ScopeSnapshot {
                labels,
                fetched_at: Some(Instant::now()),
            },
        ))
    }

    fn set(items: &[&str]) -> bifrost_types::FlagSet {
        items.iter().map(|item| (*item).to_string()).collect()
    }

    async fn collect_events(
        mut stream: AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>>,
    ) -> Vec<SyncEvent<ItemOutcome<MutationSuccess>>> {
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event);
        }
        events
    }

    fn label(id: &str) -> MembershipScope {
        MembershipScope::Label(LabelId(id.to_string()))
    }

    #[tokio::test]
    async fn batch_modify_not_found_bisects_and_only_fails_the_absent_id() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
        ]);
        let targets = Box::pin(stream::iter(
            ["live-1", "absent", "live-2"].map(|id| ObjectId(id.to_string())),
        ));
        let events = collect_events(bulk_move(
            client,
            fresh_cache(Vec::new()),
            targets,
            label("INBOX"),
            None,
        ))
        .await;

        let items = batch_items(&events);
        assert_eq!(items.len(), 3);
        assert!(matches!(
            items.as_slice(),
            [ItemOutcome::Succeeded(first), ItemOutcome::Failed(missing), ItemOutcome::Succeeded(last)]
                if first.item.0 == "live-1" && missing.item.0 == "absent" && last.item.0 == "live-2"
                    && matches!(missing.error.kind(), bifrost_types::AccountErrorKind::NotFound(_))
        ));
        assert!(
            matches!(&events[2], SyncEvent::Batch(batch) if batch.page_boundary == PageBoundary::Final)
        );
        let requests = script.requests();
        assert_eq!(requests.len(), 5);
        assert_eq!(
            requests[1].body.as_deref(),
            Some(
                br#"{"ids":["live-1"],"addLabelIds":["INBOX"],"removeLabelIds":["SPAM","TRASH"]}"#
                    .as_slice()
            )
        );
    }

    #[tokio::test]
    async fn not_found_bisection_stops_at_its_request_budget() {
        let (client, script) = scripted_client(
            (0..MAX_404_BISECTION_REQUESTS)
                .map(|_| canned(StatusCode::NOT_FOUND))
                .collect(),
        );
        let events = collect_events(bulk_move(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter((0..256).map(|i| ObjectId(i.to_string())))),
            label("INBOX"),
            None,
        ))
        .await;
        let Some(SyncEvent::Terminated(error)) = events.last() else {
            panic!("the request following the cap must terminate");
        };
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::LimitExceeded
            )
        ));
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::Acknowledged
        )));
        assert_eq!(script.requests().len(), MAX_404_BISECTION_REQUESTS);
        let items = batch_items(&events);
        assert!(
            matches!(items.first(), Some(ItemOutcome::Failed(failure)) if failure.item.0 == "0")
        );
        assert!(
            items
                .iter()
                .all(|outcome| matches!(outcome, ItemOutcome::Failed(_)))
        );
    }

    #[tokio::test]
    async fn generic_batch_invalid_argument_is_not_bisected() {
        let bad_request = Canned::Response {
            status: StatusCode::BAD_REQUEST,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from_static(
                br#"{"error":{"code":400,"errors":[{"reason":"invalidArgument","message":"invalid request"}]}}"#,
            ),
        };
        let (client, script) = scripted_client(vec![bad_request]);
        let events = collect_events(bulk_move(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter(
                ["m1", "m2"].map(|id| ObjectId(id.to_string())),
            )),
            label("INBOX"),
            None,
        ))
        .await;

        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("a complete bad-request response is classified per item");
        };
        assert_eq!(batch.items.len(), 2);
        assert!(batch.items.iter().all(|item| matches!(
            item,
            ItemOutcome::Failed(failure)
                if matches!(failure.error.kind(), bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                ))
        )));
        assert_eq!(
            script.requests().len(),
            1,
            "a generic 400 can describe the shared patch, so it is not an id-level bisector signal"
        );
    }

    /// `GMAIL_BATCH_MODIFY_LIMIT` bounds the ids; nothing on the way in
    /// bounds the label lists, and `patch_for_set` names every user label
    /// in the account. An account past Gmail's documented per-update label
    /// cap must therefore be split into several bodies here - the 404
    /// bisector cannot help, since halving the id list leaves the label
    /// list exactly as long.
    #[test]
    fn a_label_list_over_the_cap_is_split_across_request_bodies() {
        let patch = LabelPatch {
            add_label_ids: (0..GMAIL_MODIFY_LABEL_LIMIT + 5)
                .map(|n| format!("Add_{n}"))
                .collect(),
            remove_label_ids: (0..GMAIL_MODIFY_LABEL_LIMIT * 2 + 1)
                .map(|n| format!("Rem_{n}"))
                .collect(),
            unsupported_flags: Vec::new(),
            unsupported_operation: false,
        };
        let ids = [ObjectId("m1".to_string()), ObjectId("m2".to_string())];
        let bodies = batch_modify_bodies(&ids, &patch);

        assert_eq!(bodies.len(), 3, "the longer list decides the body count");
        for body in &bodies {
            assert_eq!(body.ids, vec!["m1".to_string(), "m2".to_string()]);
            assert!(body.add_label_ids.len() <= GMAIL_MODIFY_LABEL_LIMIT);
            assert!(body.remove_label_ids.len() <= GMAIL_MODIFY_LABEL_LIMIT);
        }
        let added: Vec<String> = bodies
            .iter()
            .flat_map(|body| body.add_label_ids.clone())
            .collect();
        let removed: Vec<String> = bodies
            .iter()
            .flat_map(|body| body.remove_label_ids.clone())
            .collect();
        assert_eq!(
            added, patch.add_label_ids,
            "splitting must not drop or reorder a label"
        );
        assert_eq!(removed, patch.remove_label_ids);
    }

    /// A patch that fits stays exactly one request: chunking must not cost
    /// the common account an extra 50-unit call.
    #[test]
    fn a_label_list_under_the_cap_stays_one_request_body() {
        let patch = LabelPatch {
            add_label_ids: vec!["INBOX".to_string()],
            remove_label_ids: vec!["SPAM".to_string(), "TRASH".to_string()],
            unsupported_flags: Vec::new(),
            unsupported_operation: false,
        };
        let bodies = batch_modify_bodies(&[ObjectId("m1".to_string())], &patch);
        assert_eq!(bodies.len(), 1);
        assert_eq!(bodies[0].add_label_ids, patch.add_label_ids);
        assert_eq!(bodies[0].remove_label_ids, patch.remove_label_ids);
    }

    /// The same bound, reached through the real driver: a label-heavy
    /// account's exact-set reaches the wire as several capped requests
    /// and still reports one success per id.
    #[tokio::test]
    async fn exact_set_on_a_label_heavy_account_sends_capped_requests() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NO_CONTENT),
        ]);
        let labels = (0..250)
            .map(|n| crate::types::GmailLabel {
                id: format!("Label_{n}"),
                name: format!("Name {n}"),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            })
            .collect::<Vec<_>>();
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(labels),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Set(set(&["\\Seen"])),
        ))
        .await;

        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("a label-heavy exact set must still produce one accounted batch");
        };
        assert_eq!(batch.items.len(), 1);
        assert!(matches!(&batch.items[0], ItemOutcome::Succeeded(_)));

        let requests = script.requests();
        assert_eq!(
            requests.len(),
            3,
            "253 removals must not go out as one oversized body"
        );
        let mut removed = Vec::new();
        for request in &requests {
            let body: serde_json::Value =
                serde_json::from_slice(request.body.as_deref().expect("a body")).expect("json");
            assert_eq!(body["ids"], serde_json::json!(["m1"]));
            let chunk = body["removeLabelIds"]
                .as_array()
                .expect("removeLabelIds")
                .clone();
            assert!(
                chunk.len() <= GMAIL_MODIFY_LABEL_LIMIT,
                "every emitted body must stay under Gmail's per-update label cap"
            );
            removed.extend(
                chunk
                    .into_iter()
                    .map(|id| id.as_str().expect("id").to_string()),
            );
        }
        assert_eq!(
            removed.len(),
            253,
            "every user label plus STARRED / IMPORTANT / UNREAD still has to be removed"
        );
    }

    #[tokio::test]
    async fn a_later_chunk_404_bisects_ids_then_sends_remaining_chunks_to_live_ids() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::NO_CONTENT),
        ]);
        let labels = (0..250)
            .map(|n| crate::types::GmailLabel {
                id: format!("Label_{n}"),
                name: format!("Name {n}"),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            })
            .collect::<Vec<_>>();
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(labels),
            Box::pin(stream::iter(
                ["live-1", "absent", "live-2"].map(|id| ObjectId(id.to_string())),
            )),
            FlagOp::Set(set(&["\\Seen"])),
        ))
        .await;

        assert!(matches!(
            batch_items(&events).as_slice(),
            [ItemOutcome::Failed(missing), ItemOutcome::Succeeded(first), ItemOutcome::Succeeded(last)]
                if first.item.0 == "live-1" && missing.item.0 == "absent" && last.item.0 == "live-2"
                    && matches!(missing.error.kind(), bifrost_types::AccountErrorKind::NotFound(_))
        ));

        let requests = script.requests();
        assert_eq!(requests.len(), 7);
        let final_body: serde_json::Value = serde_json::from_slice(
            requests[6]
                .body
                .as_deref()
                .expect("last chunk request body"),
        )
        .expect("last chunk JSON");
        assert_eq!(
            final_body["ids"],
            serde_json::json!(["live-1", "live-2"]),
            "a 404 in a later label chunk must not drop the remaining chunk"
        );
    }

    #[tokio::test]
    async fn a_later_permanent_chunk_failure_keeps_partial_writes_uncertain() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::from_u16(418).expect("valid test status")),
        ]);
        let labels = (0..250)
            .map(|n| crate::types::GmailLabel {
                id: format!("Label_{n}"),
                name: format!("Name {n}"),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            })
            .collect::<Vec<_>>();
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(labels),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Set(set(&["\\Seen"])),
        ))
        .await;

        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("a later chunk refusal must still produce an item lane");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [ItemOutcome::Uncertain(item)] if item.item.0 == "m1"
        ));
        assert_eq!(
            script.requests().len(),
            2,
            "later chunks stop after refusal"
        );
    }

    #[tokio::test]
    async fn exact_set_never_sends_draft_or_sent_labels() {
        let (client, script) = scripted_client(vec![canned(StatusCode::NO_CONTENT)]);
        let labels = vec![crate::types::GmailLabel {
            id: "SENT".to_string(),
            name: "SENT".to_string(),
            label_type: Some(crate::types::GmailLabelType::System),
            color: None,
        }];
        let flags = set(&["\\Seen", "\\Draft", "$gmail-label:SENT:SENT"]);
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(labels),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Set(flags),
        ))
        .await;

        // Gmail answers 400 for DRAFT or SENT in either label list, so
        // neither may reach the wire - but excluded-from-the-wire is not
        // absent-from-the-report. The requested draft/sent state was not
        // achieved, so both flags surface as unsupported and the id gets
        // the partial-application lane rather than a plain success.
        assert!(
            matches!(&events[1], SyncEvent::Warning(warning) if warning.kind == WarningKind::StrategyDowngraded)
        );
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("the mutation batch must precede its warning");
        };
        let [ItemOutcome::Succeeded(success)] = batch.items.as_slice() else {
            panic!("the representable half of the set was applied");
        };
        let MutationSuccess::Downgraded {
            actual: MutationEffect::FlagsPartiallyApplied { unsupported },
        } = &success.output
        else {
            panic!("a set Gmail could only half-apply must not report Applied");
        };
        assert_eq!(
            unsupported,
            &vec!["$gmail-label:SENT:SENT".to_string(), "\\Draft".to_string()]
        );
        let body: serde_json::Value =
            serde_json::from_slice(script.requests()[0].body.as_ref().expect("request body"))
                .expect("JSON request");
        assert_eq!(body["addLabelIds"], serde_json::json!([]));
        assert_eq!(
            body["removeLabelIds"],
            serde_json::json!(["IMPORTANT", "STARRED", "UNREAD"])
        );
    }

    /// `\Draft` alone leaves nothing Gmail can express, so no request is
    /// made - and an operation that made no request must not report any
    /// flavour of success. `Skipped` would claim the message was already
    /// as asked and `Downgraded` would claim it changed; both are false,
    /// and both are read by `bifrost-sync` and by five other protocol
    /// crates. The honest lane is a per-id `Unsupported` failure.
    #[tokio::test]
    async fn a_draft_only_flag_op_makes_no_request_and_reports_no_success() {
        let (client, script) = scripted_client(Vec::new());
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Add(set(&["\\Draft"])),
        ))
        .await;

        assert!(
            script.requests().is_empty(),
            "no representable label means nothing to send"
        );
        assert!(
            matches!(&events[1], SyncEvent::Warning(warning) if warning.kind == WarningKind::StrategyDowngraded)
        );
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("every id must still land in a lane");
        };
        let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
            panic!("a no-op must not be reported as a success");
        };
        assert_eq!(failure.item.0, "m1");
        assert!(matches!(
            failure.error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::UpdateFlags)
        ));
        assert!(matches!(
            failure.error.recovery(),
            bifrost_types::RecoveryClass::Unsupported(_)
        ));
    }

    /// A terminal failure arriving mid-bisection must terminate the
    /// stream, not be laundered into per-id failures.
    ///
    /// The bisection path was a new error path, and the first cut of it
    /// converted every non-404 sub-batch error straight into
    /// `ItemOutcome::Failed`. A 429 read to the engine as "these items
    /// failed permanently" instead of "back off and retry" - a worse lie
    /// than the whole-batch `NotFound` fanout the bisection exists to
    /// fix. Sub-batches already resolved keep their lane in one last
    /// non-final page ahead of the terminator.
    #[tokio::test]
    async fn a_rate_limit_during_bisection_terminates_and_keeps_resolved_lanes() {
        let (client, script) = scripted_client(vec![
            canned(StatusCode::NOT_FOUND),
            canned(StatusCode::NO_CONTENT),
            canned(StatusCode::TOO_MANY_REQUESTS),
        ]);
        let targets = Box::pin(stream::iter(
            ["a", "b", "c", "d"].map(|id| ObjectId(id.to_string())),
        ));
        let events = collect_events(bulk_move(
            client,
            fresh_cache(Vec::new()),
            targets,
            label("INBOX"),
            None,
        ))
        .await;

        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("the sub-batch that succeeded must keep its lane");
        };
        assert_eq!(batch.items.len(), 2);
        assert!(batch.items.iter().all(|item| matches!(
            item,
            ItemOutcome::Succeeded(success) if success.output == MutationSuccess::Applied
        )));
        assert!(
            matches!(batch.page_boundary, PageBoundary::Page),
            "the operation did not complete, so no page is final"
        );
        let SyncEvent::Terminated(error) = &events[1] else {
            panic!("a rate limit must terminate the stream, not fail the ids");
        };
        assert!(matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Retry(_)
        ));
        assert_eq!(events.len(), 2, "a terminated stream emits no Done");
        assert_eq!(script.requests().len(), 3);
    }

    #[tokio::test]
    async fn unsupported_flag_downgrades_but_sends_representable_labels() {
        let (client, script) = scripted_client(vec![canned(StatusCode::NO_CONTENT)]);
        let flags = set(&["\\Seen", "\\Flagged", "$Junk"]);
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Add(flags),
        ))
        .await;

        assert!(
            matches!(&events[1], SyncEvent::Warning(warning) if warning.kind == WarningKind::StrategyDowngraded)
        );
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("the mutation batch must precede its warning");
        };
        assert!(
            matches!(batch.items.as_slice(), [ItemOutcome::Succeeded(success)] if matches!(&success.output, MutationSuccess::Downgraded { actual: MutationEffect::FlagsPartiallyApplied { unsupported } } if unsupported == &["$Junk".to_string()]))
        );
        let body: serde_json::Value =
            serde_json::from_slice(script.requests()[0].body.as_ref().expect("request body"))
                .expect("JSON request");
        assert_eq!(body["addLabelIds"], serde_json::json!(["STARRED"]));
        assert_eq!(body["removeLabelIds"], serde_json::json!(["UNREAD"]));
    }

    #[tokio::test]
    async fn unresolved_label_id_forces_one_refresh_before_translation() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                br#"{"labels":[{"id":"Label_42","name":"Created elsewhere","type":"user"}]}"#,
            ),
            canned(StatusCode::NO_CONTENT),
        ]);
        let events = collect_events(bulk_set_flags(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
            FlagOp::Add(set(&["$gmail-label:Label_42:Old: Name"])),
        ))
        .await;

        let requests = script.requests();
        assert_eq!(requests.len(), 2, "one refresh must precede one mutation");
        assert_eq!(requests[0].url.path(), "/labels");
        assert_eq!(requests[1].url.path(), "/messages/batchModify");
        let body: serde_json::Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("mutation request body"))
                .expect("JSON mutation body");
        assert_eq!(body["addLabelIds"], serde_json::json!(["Label_42"]));
        assert!(matches!(
            &events[..],
            [SyncEvent::Batch(batch), SyncEvent::Done(None)]
                if matches!(batch.items.as_slice(), [ItemOutcome::Succeeded(success)]
                    if success.output == MutationSuccess::Applied)
        ));
    }

    #[tokio::test]
    async fn destroy_scope_failure_sends_trash_fallback_and_reports_downgraded() {
        let forbidden = Canned::Response {
            status: StatusCode::FORBIDDEN,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from_static(
                br#"{"error":{"code":403,"errors":[{"reason":"forbidden"}]}}"#,
            ),
        };
        let (client, script) = scripted_client(vec![forbidden, canned(StatusCode::NO_CONTENT)]);
        let events = collect_events(bulk_destroy(
            client,
            fresh_cache(Vec::new()),
            Box::pin(stream::iter([ObjectId("m1".to_string())])),
        ))
        .await;

        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("destroy fallback must produce an accounted batch");
        };
        assert!(
            matches!(batch.items.as_slice(), [ItemOutcome::Succeeded(success)] if success.output == MutationSuccess::Downgraded {
                actual: MutationEffect::MovedToContainer(ContainerId("TRASH".to_string())),
            })
        );
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].url.path(), "/messages/batchDelete");
        assert_eq!(requests[1].url.path(), "/messages/batchModify");
        assert_eq!(
            requests[1].body.as_deref(),
            Some(
                br#"{"ids":["m1"],"addLabelIds":["TRASH"],"removeLabelIds":["INBOX","SPAM"]}"#
                    .as_slice()
            )
        );
    }

    /// The trash fallback reports `Downgraded`, and only for ids it actually
    /// trashed.
    ///
    /// `bulk_destroy` falls back to a TRASH patch when `batchDelete` is refused
    /// for scope reasons - the ordinary case under the `gmail.modify` OAuth
    /// scope, which does not permit permanent delete. Those messages moved but
    /// still exist, so taking the patch's own `Applied` outcomes told the engine
    /// they were destroyed and earned a permanent destroy/reappear reconcile
    /// loop.
    ///
    /// The second assertion is the one that is easy to get wrong: an id whose
    /// trash patch FAILED was not downgraded, it was not mutated at all, and
    /// its classified failure is the honest answer. Re-labelling every id from
    /// the input list would bury those failures as successes-of-a-weaker-kind.
    #[test]
    fn the_destroy_trash_fallback_downgrades_only_what_it_trashed() {
        use bifrost_types::BatchFailure;

        let failure = crate::account::error::into_account_error(
            crate::Error::invalid_request(AccountOperation::BulkDestroy, "trash patch refused"),
            GmailErrorContext::mutation(AccountOperation::BulkDestroy),
        );
        let ids = [ObjectId("trashed".into()), ObjectId("refused".into())];
        let mut progress = MutationProgress::new(&ids, 1);
        progress.completed_effect = Some(MutationEffect::MovedToContainer(ContainerId(
            LABEL_TRASH.to_string(),
        )));
        progress.acknowledge(&ids[..1], 0, &[]);
        progress.finish_failures(
            vec![ItemOutcome::Failed(BatchFailure::new(
                bifrost_types::ObjectId("refused".into()),
                failure,
            ))],
            false,
        );
        let downgraded = progress.take_completed();

        match &downgraded[0] {
            BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success)) => assert_eq!(
                success.output,
                MutationSuccess::Downgraded {
                    actual: MutationEffect::MovedToContainer(ContainerId("TRASH".to_string())),
                },
                "a trashed message was not destroyed and must report the state it applied"
            ),
            other => panic!("expected a succeeded outcome, got {other:?}"),
        }
        assert!(
            matches!(
                &downgraded[1],
                BulkMutationOutcome::Outcome(ItemOutcome::Failed(_))
            ),
            "an id whose trash patch failed was not downgraded, it was not mutated"
        );
    }

    #[test]
    fn move_to_inbox_clears_spam_and_trash() {
        let patch = move_patch(&label("INBOX"), None).expect("label scope");
        assert_eq!(patch.add_label_ids, vec!["INBOX".to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec!["SPAM".to_string(), "TRASH".to_string()],
            "bulk un-spam must strip SPAM, not merely add INBOX"
        );
        assert!(patch.unsupported_flags.is_empty());
    }

    #[test]
    fn move_to_inbox_is_case_insensitive() {
        let patch = move_patch(&label("inbox"), None).expect("label scope");
        assert_eq!(
            patch.remove_label_ids,
            vec!["SPAM".to_string(), "TRASH".to_string()]
        );
    }

    #[test]
    fn move_to_user_label_clears_every_exclusive_container() {
        let patch = move_patch(&label("Label_42"), None).expect("label scope");
        assert_eq!(patch.add_label_ids, vec!["Label_42".to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec!["INBOX".to_string(), "SPAM".to_string(), "TRASH".to_string()],
            "filing a spammed message into a label must take it out of Spam"
        );
    }

    #[test]
    fn bulk_move_to_archive_adds_no_label() {
        let patch = move_patch(&label("archive"), None).expect("label scope");
        assert!(
            patch.add_label_ids.is_empty(),
            "`archive` is synthetic; asking Gmail to apply it is a 400"
        );
        assert_eq!(
            patch.remove_label_ids,
            vec!["INBOX".to_string(), "SPAM".to_string(), "TRASH".to_string()]
        );
        assert!(patch.unsupported_flags.is_empty());
    }

    #[test]
    fn source_label_rides_the_same_batch_modify() {
        let patch = move_patch(&label("Label_42"), Some(&label("Label_7"))).expect("label scope");
        assert_eq!(patch.add_label_ids, vec!["Label_42".to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec![
                "INBOX".to_string(),
                "SPAM".to_string(),
                "TRASH".to_string(),
                "Label_7".to_string()
            ],
            "the source detach must not cost a second request"
        );
    }

    #[test]
    fn source_already_implied_by_the_destination_is_not_repeated() {
        let patch = move_patch(&label("Label_42"), Some(&label("inbox"))).expect("label scope");
        assert_eq!(
            patch.remove_label_ids,
            vec!["INBOX".to_string(), "SPAM".to_string(), "TRASH".to_string()]
        );
    }

    #[test]
    fn synthetic_archive_source_is_dropped() {
        let patch = move_patch(&label("Label_42"), Some(&label("archive"))).expect("label scope");
        assert_eq!(
            patch.remove_label_ids,
            vec!["INBOX".to_string(), "SPAM".to_string(), "TRASH".to_string()],
            "`archive` is not a removable Gmail label"
        );
    }

    #[test]
    fn source_equal_to_destination_is_dropped() {
        let patch = move_patch(&label("Label_42"), Some(&label("Label_42"))).expect("label scope");
        assert_eq!(patch.add_label_ids, vec!["Label_42".to_string()]);
        assert!(
            !patch.remove_label_ids.iter().any(|l| l == "Label_42"),
            "one request must not both add and remove the same label"
        );
    }

    #[test]
    fn non_label_scopes_are_request_refusals() {
        let folder = MembershipScope::Folder(FolderId("INBOX".into()));
        assert_eq!(move_patch(&folder, None), Err(MoveRefusal::Destination));
        assert_eq!(
            move_patch(&label("Label_42"), Some(&folder)),
            Err(MoveRefusal::Source)
        );
    }

    #[tokio::test]
    async fn non_label_move_fails_each_id_and_marks_the_last_batch_final() {
        let client = Arc::new(GmailClient::new("token"));
        let targets: AccountStream<ObjectId> = Box::pin(stream::iter([ObjectId("m1".to_string())]));
        let mut events = bulk_move(
            client,
            Arc::new(super::super::scopes::ScopeCacheState::new(
                super::super::scopes::ScopeSnapshot::empty(),
            )),
            targets,
            MembershipScope::Folder(FolderId("INBOX".to_string())),
            None,
        );

        let first = events.next().await.expect("mutation batch");
        let SyncEvent::Batch(batch) = first else {
            panic!("invalid destination should produce per-id outcomes");
        };
        assert!(matches!(batch.page_boundary, PageBoundary::Final));
        assert!(matches!(batch.items.as_slice(), [ItemOutcome::Failed(_)]));
        assert!(matches!(events.next().await, Some(SyncEvent::Done(None))));
        assert!(events.next().await.is_none());
    }

    #[tokio::test]
    async fn mutation_lookahead_marks_only_the_last_batch_final() {
        let client = Arc::new(GmailClient::new("token"));
        let targets: AccountStream<ObjectId> = Box::pin(stream::iter(
            (0..=GMAIL_BATCH_MODIFY_LIMIT).map(|index| ObjectId(format!("m{index}"))),
        ));
        let mut events = bulk_move(
            client,
            Arc::new(super::super::scopes::ScopeCacheState::new(
                super::super::scopes::ScopeSnapshot::empty(),
            )),
            targets,
            MembershipScope::Folder(FolderId("INBOX".to_string())),
            None,
        );

        let Some(SyncEvent::Batch(first)) = events.next().await else {
            panic!("first mutation page");
        };
        assert_eq!(first.items.len(), GMAIL_BATCH_MODIFY_LIMIT);
        assert!(matches!(first.page_boundary, PageBoundary::Page));

        let Some(SyncEvent::Batch(last)) = events.next().await else {
            panic!("last mutation page");
        };
        assert_eq!(last.items.len(), 1);
        assert!(matches!(last.page_boundary, PageBoundary::Final));
        assert!(matches!(events.next().await, Some(SyncEvent::Done(None))));
    }
}
