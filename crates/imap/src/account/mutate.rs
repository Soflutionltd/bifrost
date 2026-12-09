pub(super) use super::error::finish_partial;
use super::error::{
    concurrency_conflict_error, invalid_move_destination_error, store_failed_error,
    uidvalidity_changed_error,
};
use bifrost_types::FlagSet;
use bifrost_types::{
    Application, ErrorScope, PartialCommitBuilder, PrimaryLeg, StepEffect, StepReplay, StepTargets,
    TargetRef, TargetRole,
};
#[cfg(test)]
use bifrost_types::{RequestErrorKind, ServerErrorKind, TransmissionState};
#[cfg(test)]
use std::collections::HashSet;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use bifrost_types::{
    AccountError, AccountErrorKind, AccountOperation, AccountStream, BatchFailure,
    BulkMutationOutcome, BulkMutationStream, BulkStop, FlagOp, ItemOutcome, MembershipScope,
    MutationSuccess, PageBoundary, Protocol, SyncEvent,
};
use futures::StreamExt;

use crate::connection::bulk::BulkCommandFence;
use crate::types::{Flag, MailboxName, ResponseCode, StoreOperation};

use super::targets::{TargetBatch, Verdict};
use super::{DecodedObjectId, ImapAccount, UidSet, batch, decode_object_id};

// IMAP has no request token that a server can use to deduplicate these
// commands. Uncertain outcomes are reconciled through the per-UID result
// lanes and the engine's read-back guard.
pub(crate) fn bulk_set_flags(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::ObjectId>,
    stop: BulkStop,
    op: FlagOp,
) -> BulkMutationStream {
    if let Err(error) = op.validate_for_account(Protocol::Imap) {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    bulk_stream(account, targets, stop, MutationKind::Flags(op))
}

pub(crate) fn bulk_move(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::ObjectId>,
    stop: BulkStop,
    destination: MembershipScope,
) -> BulkMutationStream {
    bulk_stream(account, targets, stop, MutationKind::Move(destination))
}

pub(crate) fn bulk_destroy(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::ObjectId>,
    stop: BulkStop,
) -> BulkMutationStream {
    bulk_stream(account, targets, stop, MutationKind::Destroy)
}

pub(crate) fn bulk_set_flags_if_version(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
    op: FlagOp,
) -> BulkMutationStream {
    // The flag operation is one per call, so an invalid one is a fault of the
    // whole request, terminated before any target exactly as the unversioned
    // door does; only the per-target version admission below is per item.
    if let Err(error) = op.validate_for_account(Protocol::Imap) {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    let single_store = single_store_flag_op(&op);
    let concurrency = account.capabilities.mutation.concurrency;
    // Every target, guarded or not, feeds one worker, so a window opens each
    // folder once and sends one `UID STORE (UNCHANGEDSINCE m)` per distinct
    // caller MODSEQ `m`. A guard is never widened to cover several values:
    // one command carries one value, and the max of a group would admit a
    // member that moved after the caller read it, while the min would
    // conflict members that did not. Each submission keeps its own value.
    let submissions = targets.map(move |target| {
        if let Err(error) = concurrency.gate_version(
            AccountOperation::UpdateFlags,
            target.expected_version.as_ref(),
            Protocol::Imap,
        ) {
            return Err(BatchFailure::new(target.id, error));
        }
        let Some(version) = target.expected_version else {
            return Ok((target.id, None));
        };
        match version {
            bifrost_types::ServerVersion::ModSeq(modseq) if single_store => {
                match crate::types::ModSeq::new(modseq) {
                    Some(modseq) => Ok((target.id, Some(modseq))),
                    None => Err(BatchFailure::new(
                        target.id,
                        AccountError::unsupported(AccountOperation::UpdateFlags, Protocol::Imap),
                    )),
                }
            }
            _ => Err(BatchFailure::new(
                target.id,
                AccountError::unsupported(AccountOperation::UpdateFlags, Protocol::Imap),
            )),
        }
    });
    submission_stream(
        account,
        Box::pin(submissions),
        stop,
        MutationKind::Flags(op),
    )
}

pub(super) fn bulk_without_version_support(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    account.bulk_admission.register(&stop);
    let operation = mutation_operation(&kind);
    bifrost_types::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
        if target.expected_version.is_some() {
            return bifrost_types::mutation::refused_mail_target(
                target.id,
                AccountError::unsupported(operation, Protocol::Imap),
            );
        }
        // The versioned adapter has already taken this target. Seed the
        // worker so a stop before its first pull still owes an item verdict.
        submission_stream_with_input(
            account.clone(),
            SubmissionInput {
                buffered: Some(Ok((target.id, None))),
                targets: Box::pin(futures::stream::empty()),
            },
            stop,
            kind.clone(),
        )
    })
}

// Two-sided PATCH needs two STOREs; the second cannot reuse the caller's
// MODSEQ after our first write, so it has no atomic caller-version guarantee.
fn single_store_flag_op(op: &FlagOp) -> bool {
    match op {
        FlagOp::Add(_) | FlagOp::Remove(_) | FlagOp::Set(_) => true,
        FlagOp::Patch { add, remove } => add.is_empty() != remove.is_empty(),
        _ => false,
    }
}

/// One target as the mutation worker receives it: the submitted id with the
/// caller's own MODSEQ guard when it carried one, or the local refusal its
/// admission already decided. Only a flag write ever carries a guard.
pub(super) type Submission = Result<
    (bifrost_types::ObjectId, Option<crate::types::ModSeq>),
    BatchFailure<bifrost_types::ObjectId>,
>;

/// A decoded target paired with its caller guard, as a folder group holds it.
type DecodedSubmission = (DecodedObjectId, Option<crate::types::ModSeq>);

#[derive(Clone)]
pub(super) enum MutationKind {
    Flags(FlagOp),
    Move(MembershipScope),
    Destroy,
    Copy(MailboxName),
}

/// True when a folder-level mutation failure must collapse the entire
/// stream rather than surfacing per-item outcomes for the failing folder.
/// Personal-folder authorization loss and schema / capability breaks are
/// account-wide; a shared-folder permission denial is converted to scoped
/// `ScopeRevoked` before reaching this predicate. Per-folder failures emit
/// per-item outcomes and continue.
fn stream_terminating(err: &AccountError) -> bool {
    // Authorization stays terminal for a personal-folder NoPermission; the
    // shared-folder mapper turns that same response into ScopeRevoked first.
    matches!(
        err.kind(),
        AccountErrorKind::Authentication(_)
            | AccountErrorKind::Authorization(_)
            | AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::SchemaIncompatible
                    | bifrost_types::SyncStateErrorKind::CapabilityChanged
            )
    )
}

fn mutation_operation(kind: &MutationKind) -> AccountOperation {
    match kind {
        MutationKind::Flags(_) => AccountOperation::UpdateFlags,
        MutationKind::Move(_) => AccountOperation::BulkMove,
        MutationKind::Destroy => AccountOperation::BulkDestroy,
        MutationKind::Copy(_) => AccountOperation::AddToContainer,
    }
}

#[cfg(test)]
pub(super) fn mutation_stream(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::ObjectId>,
    kind: MutationKind,
) -> AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>> {
    Box::pin(
        bulk_stream(account, targets, BulkStop::default(), kind).map(|event| match event {
            SyncEvent::Batch(batch) => super::batch(
                batch
                    .items
                    .into_iter()
                    .map(|item| match item {
                        BulkMutationOutcome::Outcome(item) => item,
                        other => panic!("unexpected bulk outcome: {other:?}"),
                    })
                    .collect(),
                batch.page_boundary,
                batch.checkpoint,
                batch.bytes_in,
            ),
            SyncEvent::Done(checkpoint) => SyncEvent::Done(checkpoint),
            SyncEvent::Terminated(error) => SyncEvent::Terminated(error),
            other => panic!("unexpected mutation event: {other:?}"),
        }),
    )
}

fn bulk_stream(
    account: ImapAccount,
    targets: AccountStream<bifrost_types::ObjectId>,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    submission_stream(
        account,
        Box::pin(targets.map(|id| Ok((id, None)))),
        stop,
        kind,
    )
}

fn submission_stream(
    account: ImapAccount,
    targets: AccountStream<Submission>,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    submission_stream_with_input(
        account,
        SubmissionInput {
            buffered: None,
            targets,
        },
        stop,
        kind,
    )
}

struct SubmissionInput {
    buffered: Option<Submission>,
    targets: AccountStream<Submission>,
}

fn submission_stream_with_input(
    account: ImapAccount,
    targets: SubmissionInput,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    account.bulk_admission.register(&stop);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let demand = Arc::new(Demand::default());
    let dropped = BulkStop::default();
    let drop_guard = dropped.stop_on_drop();
    let output = BulkOutput {
        tx,
        demand: Arc::clone(&demand),
        dropped,
        stop,
        requested: false,
        wire_bytes: 0,
    };
    // A poll requests one publication. The worker owns the unit across a
    // consumer drop. A compound unit may publish an early batch plus its
    // final batch, and shutdown may publish the rest of the bounded window.
    // Neither needs a receiver poll to make room or to finish the worker.
    super::spawn_classed(produce_mutations(account, targets, kind, output));
    Box::pin(async_stream::stream! {
        let _drop_guard = drop_guard;
        loop {
            let queued = {
                let _publication = demand.publication.lock().expect("bulk publication");
                let queued = rx.try_recv();
                if matches!(queued, Err(tokio::sync::mpsc::error::TryRecvError::Empty)) {
                    demand.next.notify_one();
                }
                queued
            };
            let event = match queued {
                Ok(event) => event,
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => break,
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                    let Some(event) = rx.recv().await else { break };
                    event
                }
            };
            yield event;
        }
    })
}

async fn produce_mutations(
    account: ImapAccount,
    mut targets: SubmissionInput,
    kind: MutationKind,
    mut output: BulkOutput,
) {
    let move_destination = match validated_move_destination(&account.dav_scopes, &kind) {
        Ok(destination) => destination,
        Err(error) => {
            // Request validation failed for every target, so the outcomes
            // are known without touching the wire. Accumulate them to the
            // same window the grouped path flushes on rather than sending
            // one batch per id: a bad destination against a large target
            // set otherwise costs one channel send per target.
            let mut rejected = Vec::new();
            while let Some(submission) = output.next_target(&mut targets).await {
                rejected.push(ItemOutcome::Failed(match submission {
                    Ok((id, _)) => BatchFailure::new(id, error.clone()),
                    Err(refused) => refused,
                }));
                if rejected.len() >= account.config.mutation_batch_size.max(1)
                    && !output.flush(&mut rejected)
                {
                    return;
                }
            }
            if !output.flush(&mut rejected) {
                return;
            }
            output.finish();
            return;
        }
    };
    let mut grouped: HashMap<String, (MailboxName, Vec<DecodedSubmission>)> = HashMap::new();
    // Ids that fail to decode or were refused at admission never reach a
    // folder group, but they are buffered against the same window as the
    // ones that do: they ride one batch per flush instead of one batch
    // each, and they count toward `buffered` so the refused half cannot
    // grow without bound while no folder group reaches the threshold.
    let mut undecodable = Vec::new();
    let mut buffered = 0usize;
    // Messages buffered in this window, and whether any occurrence carried
    // a caller guard. A guarded occurrence never shares a window with
    // another occurrence of the same message: grouping by guard value
    // could otherwise reorder two writes to one message, or coalesce
    // them into one STORE, and the caller's second guard must be tested
    // against the first write's result, as submitted.
    let mut seen = HashMap::new();
    while let Some(submission) = output.next_target(&mut targets).await {
        let admitted = match submission {
            Ok(admitted) => Some(admitted),
            Err(refused) => {
                undecodable.push(ItemOutcome::Failed(refused));
                None
            }
        };
        if let Some((id, guard)) = admitted {
            match decode_object_id(&id, mutation_operation(&kind)) {
                Ok(decoded) => {
                    let repeat = seen
                        .get(&decoded.message)
                        .is_some_and(|guarded| *guarded || guard.is_some());
                    if repeat {
                        if !output.flush(&mut undecodable) {
                            return;
                        }
                        if flush_mutation_groups(
                            &account,
                            &mut grouped,
                            &kind,
                            move_destination.as_ref(),
                            &mut output,
                        )
                        .await
                        .is_err()
                        {
                            return;
                        }
                        buffered = 0;
                        seen.clear();
                    }
                    *seen.entry(decoded.message.clone()).or_insert(false) |= guard.is_some();
                    grouped
                        .entry(decoded.folder.account_id())
                        .or_insert_with(|| (decoded.folder.clone(), Vec::new()))
                        .1
                        .push((decoded, guard));
                }
                Err(err) => {
                    undecodable.push(ItemOutcome::Failed(BatchFailure::new(id, err)));
                }
            }
        }
        buffered += 1;
        if buffered >= account.config.mutation_batch_size.max(1) {
            seen.clear();
            if !output.flush(&mut undecodable) {
                return;
            }
            if flush_mutation_groups(
                &account,
                &mut grouped,
                &kind,
                move_destination.as_ref(),
                &mut output,
            )
            .await
            .is_err()
            {
                return;
            }
            buffered = 0;
        }
    }
    if !output.flush(&mut undecodable) {
        return;
    }
    if flush_mutation_groups(
        &account,
        &mut grouped,
        &kind,
        move_destination.as_ref(),
        &mut output,
    )
    .await
    .is_err()
    {
        return;
    }
    output.finish();
}

type BulkEvent = SyncEvent<BulkMutationOutcome>;

#[derive(Default)]
struct Demand {
    // Check the queue and request the next event under the same lock as
    // publication. An early compound verdict consumes an outstanding request
    // even if the worker has yet to wait for that request.
    publication: Mutex<()>,
    next: tokio::sync::Notify,
}

struct BulkOutput {
    tx: tokio::sync::mpsc::UnboundedSender<BulkEvent>,
    demand: Arc<Demand>,
    dropped: BulkStop,
    stop: BulkStop,
    requested: bool,
    wire_bytes: u64,
}

impl BulkOutput {
    fn fence(&self, account: &ImapAccount) -> BulkCommandFence {
        BulkCommandFence::new(
            self.stop.clone(),
            self.dropped.clone(),
            Arc::clone(&account.bulk_admission),
        )
    }

    async fn ready(&mut self) -> bool {
        if self.tx.is_closed() || self.stop.is_stopped() {
            return false;
        }
        if !self.requested {
            tokio::select! {
                biased;
                () = self.tx.closed() => return false,
                () = self.stop.stopped() => return false,
                () = self.demand.next.notified() => {}
            }
            self.requested = true;
        }
        true
    }

    async fn next_target(&mut self, input: &mut SubmissionInput) -> Option<Submission> {
        if let Some(target) = input.buffered.take() {
            return Some(target);
        }
        if !self.ready().await {
            return None;
        }
        tokio::select! {
            biased;
            () = self.tx.closed() => None,
            () = self.stop.stopped() => None,
            item = input.targets.next() => item,
        }
    }

    fn publish(&mut self, items: Vec<BulkMutationOutcome>, bytes_in: u64) -> bool {
        if items.is_empty() {
            return !self.tx.is_closed();
        }
        self.requested = false;
        let _publication = self.demand.publication.lock().expect("bulk publication");
        // A follow-up verdict can satisfy a request received during its wire
        // leg. Clear that permit before another unit can spend it.
        let notification = self.demand.next.notified();
        tokio::pin!(notification);
        notification.as_mut().enable();
        self.tx
            .send(batch(items, PageBoundary::Page, None, bytes_in))
            .is_ok()
    }

    fn outcomes(&mut self, items: Vec<ItemOutcome<MutationSuccess>>, bytes_in: u64) -> bool {
        self.publish(
            items
                .into_iter()
                .map(BulkMutationOutcome::Outcome)
                .collect(),
            bytes_in,
        )
    }

    fn flush(&mut self, items: &mut Vec<ItemOutcome<MutationSuccess>>) -> bool {
        self.outcomes(std::mem::take(items), 0)
    }

    fn stopped(&mut self, ids: impl IntoIterator<Item = DecodedObjectId>) {
        self.publish(
            ids.into_iter()
                .map(|id| BulkMutationOutcome::StoppedBeforeDispatch(id.id))
                .collect(),
            0,
        );
    }

    fn finish(&self) {
        let _ = self.tx.send(SyncEvent::Done(None));
    }
}

async fn flush_mutation_groups(
    account: &ImapAccount,
    grouped: &mut HashMap<String, (MailboxName, Vec<DecodedSubmission>)>,
    kind: &MutationKind,
    move_destination: Option<&MailboxName>,
    output: &mut BulkOutput,
) -> Result<(), ()> {
    for (folder, ids) in sorted_mutation_groups(std::mem::take(grouped)) {
        for (_, ids) in super::by_generation(ids, |(id, _)| id.held) {
            if !output.ready().await || !account.bulk_admission.try_admit(&output.stop) {
                if output.tx.is_closed() {
                    return Err(());
                }
                output.stopped(ids.into_iter().map(|(id, _)| id));
                continue;
            }
            match run_folder_mutation_with(
                account,
                &folder,
                ids,
                kind,
                move_destination,
                mutation_operation(kind),
                MutationOutput::Bulk(output),
            )
            .await
            {
                Ok(_) if output.tx.is_closed() => return Err(()),
                Ok(_) => {}
                Err(FolderMutationFailure {
                    error,
                    unaccounted,
                    bytes_in,
                }) => {
                    let outcomes = unaccounted
                        .into_iter()
                        .map(|id| ItemOutcome::from_submission_error(id.id, (*error).clone()))
                        .collect();
                    if !output.outcomes(outcomes, bytes_in) {
                        return Err(());
                    }
                    if stream_terminating(&error) {
                        let _ = output.tx.send(SyncEvent::Terminated(*error));
                        return Err(());
                    }
                }
            }
        }
    }
    Ok(())
}

enum MutationOutput<'a> {
    Bulk(&'a mut BulkOutput),
    Result(&'a mut Vec<(DestroyEpoch, Vec<u32>)>),
}

impl MutationOutput<'_> {
    fn fence(&self, account: &ImapAccount) -> Option<BulkCommandFence> {
        match self {
            Self::Bulk(output) => Some(output.fence(account)),
            Self::Result(_) => None,
        }
    }

    async fn ready(&mut self) -> bool {
        match self {
            Self::Bulk(output) => output.ready().await,
            Self::Result(_) => true,
        }
    }

    fn stopped(&mut self, ids: impl IntoIterator<Item = DecodedObjectId>) {
        if let Self::Bulk(output) = self {
            output.stopped(ids);
        }
    }

    fn publish_store_refusals(
        &mut self,
        batch: TargetBatch,
        applied: &[u32],
        outcome: &StoreWireOutcome,
        operation: AccountOperation,
        folder: &MailboxName,
    ) -> TargetBatch {
        let Self::Bulk(output) = self else {
            return batch;
        };
        if applied.len() == batch.uids().len() || applied.is_empty() {
            // With no continuation, the caller publishes the whole verdict.
            return batch;
        }
        let (remaining, decided): (Vec<_>, Vec<_>) = batch
            .into_ids()
            .into_iter()
            .partition(|id| applied.contains(&id.uid.get()));
        output.outcomes(
            TargetBatch::new(decided).settle(operation, folder, |target| {
                let verdict = mutation_verdict(target.uid(), outcome, operation, folder);
                target.seal(verdict)
            }),
            0,
        );
        TargetBatch::new(remaining)
    }

    fn start_meter(&mut self, previous_bytes: u64) {
        if let Self::Bulk(output) = self {
            output.wire_bytes = previous_bytes;
        }
    }

    fn wire_outcomes(
        &mut self,
        results: &mut Vec<ItemOutcome<MutationSuccess>>,
        items: Vec<ItemOutcome<MutationSuccess>>,
        conn: &super::PooledConn,
    ) {
        let bytes_in = match self {
            Self::Bulk(output) if !items.is_empty() => {
                let current = conn.connection().bytes_in();
                current.saturating_sub(std::mem::replace(&mut output.wire_bytes, current))
            }
            _ => 0,
        };
        self.outcomes(results, items, bytes_in);
    }

    fn outcomes(
        &mut self,
        results: &mut Vec<ItemOutcome<MutationSuccess>>,
        items: Vec<ItemOutcome<MutationSuccess>>,
        bytes_in: u64,
    ) {
        match self {
            Self::Bulk(output) => {
                output.outcomes(items, bytes_in);
            }
            Self::Result(_) => results.extend(items),
        }
    }
}

async fn first_leg<T>(fence: Option<&BulkCommandFence>, work: impl Future<Output = T>) -> T {
    match fence {
        Some(fence) => fence.scope(true, work).await,
        None => work.await,
    }
}

fn sorted_mutation_groups(
    grouped: HashMap<String, (MailboxName, Vec<DecodedSubmission>)>,
) -> Vec<(MailboxName, Vec<DecodedSubmission>)> {
    sort_mutation_group_entries(grouped.into_values().collect())
}

fn sort_mutation_group_entries<T>(
    mut grouped: Vec<(MailboxName, Vec<T>)>,
) -> Vec<(MailboxName, Vec<T>)> {
    grouped.sort_by(|(left, _), (right, _)| left.cmp_account_order(right));
    grouped
}

/// Validate a bulk-move destination before opening any source folder. This
/// is our own request validation, so every submitted target must fail rather
/// than being labelled uncertain by the per-folder error path.
fn validated_move_destination(
    dav_scopes: &super::DavScopeIndex,
    kind: &MutationKind,
) -> Result<Option<MailboxName>, AccountError> {
    let MutationKind::Move(destination) = kind else {
        return Ok(None);
    };
    let MembershipScope::Folder(destination) = destination else {
        return Err(invalid_move_destination_error());
    };
    dav_scopes
        .imap_mailbox(destination)
        .map(|folder| Some(folder.into_mailbox()))
        .ok_or_else(invalid_move_destination_error)
}

/// A folder-level mutation failure that happened before any of the folder's
/// ids were accounted for, carrying those ids back to the caller so it can
/// mint their outcomes. Every failure this type can express is raised while
/// the id vector is still whole, which is what lets the caller move the ids
/// in rather than clone them for a lane that usually never runs.
struct FolderMutationFailure {
    error: Box<AccountError>,
    unaccounted: Vec<DecodedObjectId>,
    bytes_in: u64,
}

struct FolderOpenFailure {
    error: crate::Error,
    bytes_in: u64,
}

/// Open the folder without replaying the synchronization baseline.
/// Split out from `run_folder_mutation` so every fallible step that precedes
/// the first minted outcome sits in one place, and the id vector can be
/// handed back untouched when any of them fails.
async fn open_folder_for_mutation(
    account: &ImapAccount,
    walk: &super::FolderWalk,
    wanted: Option<super::envelope::HeldGeneration>,
) -> Result<OpenedFolder, FolderOpenFailure> {
    // Ids minted by a retained selection are written there, on its
    // read-write selection, without a SELECT: reselecting would renumber
    // the folder under them. An expired generation falls back to a fresh
    // selection that admits none of them, so they fail as stale, unsent.
    // A redeeming checkout sends nothing (pool admission, or a retained
    // lease taken under a sync lock), and a pool waiter leaves the queue on
    // drop, so an operation deadline may drop it: the mutation is unsent.
    let checkout = account.checkout_walk(walk, super::Intent::Redeem(wanted));
    let checkout = match ImapAccount::operation_deadline() {
        None => checkout.await,
        Some(deadline) => tokio::time::timeout_at(deadline, checkout)
            .await
            .unwrap_or_else(|_| Err(crate::Error::timeout())),
    };
    let checkout = checkout.map_err(|error| FolderOpenFailure { error, bytes_in: 0 })?;
    let (mut conn, held, preselected) = match checkout {
        super::WalkCheckout::Held {
            conn,
            selected,
            generation,
        } => (conn, Some(generation), Some(selected)),
        super::WalkCheckout::Selected { conn, selected } => (conn, None, Some(selected)),
        super::WalkCheckout::Plain(conn) => (conn, None, None),
    };
    let previous_bytes_in = conn.connection().bytes_in();
    // Mutation admission needs the live UIDVALIDITY, not a replay of all
    // changes since the consumer's checkpoint. Keep its existing MODSEQ cache
    // as the opportunistic STORE guard rather than refreshing it from a
    // mutation's own QRESYNC SELECT before testing for a conflict.
    let selected = match preselected {
        Some(selected) => selected,
        None => account
            .select_walk(&mut conn, walk, super::SelectPurpose::Mutate)
            .await
            .map_err(|error| FolderOpenFailure {
                bytes_in: conn
                    .connection()
                    .bytes_in()
                    .saturating_sub(previous_bytes_in),
                error,
            })?,
    };
    let uidvalidity =
        super::selected_uidvalidity(&selected.mailbox).map_err(|error| FolderOpenFailure {
            bytes_in: conn
                .connection()
                .bytes_in()
                .saturating_sub(previous_bytes_in),
            error,
        })?;
    let has_modseq = selected.mailbox.modseq().is_some();
    Ok(OpenedFolder {
        conn,
        uidvalidity,
        previous_bytes_in,
        has_modseq,
        held,
        selected: selected.mailbox,
    })
}

struct OpenedFolder {
    conn: super::PooledConn,
    uidvalidity: crate::types::UidValidity,
    previous_bytes_in: u64,
    has_modseq: bool,
    /// The retained selection the mutation runs in, if any.
    held: Option<super::envelope::HeldGeneration>,
    /// The selection's answer; an ordinary one reporting UIDNOTSTICKY
    /// admits no caller-held id.
    selected: crate::types::SelectedMailbox,
}

// Result callers defer the destroy record until their composed operation has
// collected earlier effects. The wire engine still decides what committed.
async fn run_folder_mutation_with(
    account: &ImapAccount,
    folder: &MailboxName,
    submissions: Vec<DecodedSubmission>,
    kind: &MutationKind,
    move_destination: Option<&MailboxName>,
    operation: AccountOperation,
    mut output: MutationOutput<'_>,
) -> Result<Vec<ItemOutcome<MutationSuccess>>, FolderMutationFailure> {
    let mut walk = account.begin_walk(folder);
    let destination = match kind {
        MutationKind::Copy(destination) => Some(destination),
        _ => move_destination,
    }
    .map(|folder| account.begin_walk(folder));
    let wanted = submissions.first().and_then(|(id, _)| id.held);
    let open = open_folder_for_mutation(account, &walk, wanted);
    let opened = match &output {
        MutationOutput::Bulk(stream) => {
            let fence = stream.fence(account);
            tokio::select! {
                biased;
                () = stream.tx.closed() => return Ok(Vec::new()),
                () = stream.stop.stopped() => None,
                result = fence.scope(false, open) => (!fence.rejected()).then_some(result),
            }
        }
        MutationOutput::Result(_) => Some(open.await),
    };
    let Some(opened) = opened else {
        output.stopped(submissions.into_iter().map(|(id, _)| id));
        return Ok(Vec::new());
    };
    let OpenedFolder {
        conn,
        uidvalidity,
        previous_bytes_in,
        has_modseq,
        held,
        selected,
    } = match opened {
        Ok(opened) => opened,
        Err(FolderOpenFailure { error, bytes_in }) => {
            return Err(FolderMutationFailure {
                error: Box::new(walk.error(
                    error.for_unsent_operation(),
                    super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
                )),
                unaccounted: submissions.into_iter().map(|(id, _)| id).collect(),
                bytes_in,
            });
        }
    };
    if held.is_some() {
        walk.without_modseq_cache();
    }
    // On a retained selection every command of this mutation runs in the
    // selection's mutation turn: the session is shared, and a destroy's
    // SEARCH-to-EXPUNGE must not let another lane's `\Deleted` in between.
    let _turn = match &output {
        MutationOutput::Bulk(stream) => tokio::select! {
            biased;
            () = stream.tx.closed() => return Ok(Vec::new()),
            () = stream.stop.stopped() => {
                output.stopped(submissions.into_iter().map(|(id, _)| id));
                return Ok(Vec::new());
            }
            turn = conn.mutation_turn() => turn,
        },
        // The turn is a lock wait before any command of this mutation, so an
        // operation deadline may drop it: nothing was sent.
        MutationOutput::Result(_) => match ImapAccount::operation_deadline() {
            None => conn.mutation_turn().await,
            Some(deadline) => match tokio::time::timeout_at(deadline, conn.mutation_turn()).await {
                Ok(turn) => turn,
                Err(_) => {
                    return Err(FolderMutationFailure {
                        error: Box::new(
                            walk.error(
                                crate::Error::timeout().for_unsent_operation(),
                                super::error::ImapErrorContext::operation(operation)
                                    .with_folder_scope(folder),
                            ),
                        ),
                        unaccounted: submissions.into_iter().map(|(id, _)| id).collect(),
                        bytes_in: 0,
                    });
                }
            },
        },
    };
    // While this mutation waited for its turn another lane may have left a
    // command abandoned on the shared session; nothing new is sent on it.
    if held.is_some()
        && let Some(error) = unusable_checkout_error(&conn, operation, folder)
    {
        return Err(FolderMutationFailure {
            error: Box::new(error),
            unaccounted: submissions.into_iter().map(|(id, _)| id).collect(),
            bytes_in: 0,
        });
    }
    // A retained selection made by EXAMINE (the account may read the folder
    // but not write it) refuses every write before its first command: an
    // ordinary checkout's read-write SELECT would have been refused here,
    // and a move's COPY must not land in its destination when the source
    // STORE that completes it cannot. An enterprise user moving mail from a
    // read-only folder expects a refusal, not a duplicate.
    if held.is_some() && selected.read_only {
        let refusal = crate::Error::no_with_code(
            "folder is open read-only".to_owned(),
            Some(crate::types::ResponseCode::ReadOnly),
        )
        .with_attempt(bifrost_types::TransmissionState::Unsent);
        return Err(FolderMutationFailure {
            error: Box::new(walk.error(
                refusal,
                super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
            )),
            unaccounted: submissions.into_iter().map(|(id, _)| id).collect(),
            bytes_in: 0,
        });
    }
    let (valid, stale): (Vec<_>, Vec<_>) = submissions
        .into_iter()
        .partition(|(id, _)| super::admits(held, account.wire_view(), &selected, uidvalidity, id));
    let mut results = Vec::new();
    let stale_results = failed_all(
        stale.into_iter().map(|(id, _)| id).collect(),
        uidvalidity_changed_error(operation, folder),
    );
    output.start_meter(previous_bytes_in);
    output.wire_outcomes(&mut results, stale_results, &conn);
    if let MutationKind::Flags(op) = kind {
        let mut unguarded = Vec::new();
        let mut caller_groups: Vec<(crate::types::ModSeq, Vec<DecodedObjectId>)> = Vec::new();
        let mut refused = Vec::new();
        for (id, guard) in valid {
            match guard {
                None => unguarded.push(id),
                // A NOMODSEQ mailbox cannot test a caller's MODSEQ at all.
                Some(_) if !has_modseq => refused.push(id),
                Some(modseq) => {
                    match caller_groups.iter_mut().find(|(value, _)| *value == modseq) {
                        Some((_, ids)) => ids.push(id),
                        None => caller_groups.push((modseq, vec![id])),
                    }
                }
            }
        }
        output.wire_outcomes(
            &mut results,
            failed_all(
                refused,
                AccountError::unsupported(AccountOperation::UpdateFlags, Protocol::Imap),
            ),
            &conn,
        );
        // Cache guards and caller guards never share a group: a caller guard
        // must never be advanced from a push, SELECT or read cache, and the
        // cache's opportunistic guard is not the caller's guarantee.
        let mut groups: Vec<FlagGroup> = partition_by_modseq(&walk, uidvalidity, unguarded)
            .into_iter()
            .map(|(guard, ids)| FlagGroup {
                unchanged_since: guard,
                caller_guard: false,
                ids,
            })
            .collect();
        groups.extend(caller_groups.into_iter().map(|(modseq, ids)| FlagGroup {
            unchanged_since: Some(modseq),
            caller_guard: true,
            ids,
        }));
        results.extend(
            run_flag_mutation_groups(
                account,
                &conn,
                &walk,
                uidvalidity,
                groups,
                op,
                operation,
                &mut output,
            )
            .await,
        );
        return Ok(results);
    }
    // Only flags can carry a caller guard.
    let valid: Vec<DecodedObjectId> = valid
        .into_iter()
        .map(|(id, guard)| {
            debug_assert!(guard.is_none(), "caller guard on a non-flag mutation");
            id
        })
        .collect();
    if matches!(kind, MutationKind::Destroy) {
        results.extend(
            run_destroy_mutation_groups(
                account,
                &conn,
                &walk,
                uidvalidity,
                valid,
                operation,
                held,
                &mut output,
            )
            .await,
        );
        return Ok(results);
    }
    if !output.ready().await {
        output.stopped(valid);
        return Ok(results);
    }
    let fence = output.fence(account);
    let target_batch = TargetBatch::new(valid);
    let uids: Vec<u32> = target_batch.uids().to_vec();
    let wire_set = target_batch.uid_set().cloned();

    // `None` means no id reached the operand, so no command is sent - but
    // the batch still owes an outcome for every id it holds, which `settle`
    // mints from the excluded lane.
    let outcome = first_leg(fence.as_ref(), async {
        match wire_set {
            None => None,
            Some(uid_set) => Some(match kind {
                MutationKind::Flags(_) => unreachable!("flags handled above"),
                MutationKind::Copy(destination) => conn
                    .connection()
                    .uid_copy(
                        uid_set.as_sequence_set(),
                        destination,
                        account.command_timeout(),
                    )
                    .await
                    .map(|_| StoreWireOutcome::Applied),
                MutationKind::Move(_) => {
                    let destination = move_destination
                        .expect("bulk-move destination validated before folder loop");
                    conn.connection()
                        .uid_move_messages(
                            uid_set.as_sequence_set(),
                            &destination,
                            account.command_timeout(),
                        )
                        .await
                        .map(|moved| {
                            // Removals the server reported inside the MOVE that
                            // it did not cause are another client's, as are
                            // FETCH rows the no-MOVE fallback's STORE returned
                            // for a message outside the operand.
                            let observer = account.observer(folder, conn.connection());
                            observer.removals(&moved.expunged, uid_set.as_sequence_set());
                            observer.fetches(&moved.fetches, uid_set.as_sequence_set());
                            StoreWireOutcome::Applied
                        })
                }
                MutationKind::Destroy => unreachable!("destroy handled above"),
            }),
        }
    })
    .await;
    if fence.is_some_and(|fence| fence.rejected()) {
        output.stopped(target_batch.into_ids());
        return Ok(results);
    }

    // Local deletion is not evidence that this command failed or committed.
    // Enterprise users expect the server's outcome and transmission evidence;
    // retaining the old entry isolates caches without inventing a new verdict.
    // The wire answer and its folder-level side effect are resolved before
    // the settle: the classifier runs once per target and must decide only
    // that target's lane.
    let classified = match outcome {
        None => None,
        Some(Ok(outcome)) => {
            if !matches!(kind, MutationKind::Copy(_)) {
                walk.clear_modseqs(uidvalidity, &uids);
            }
            Some(Ok(outcome))
        }
        Some(Err(err)) => {
            let progress = match &err {
                crate::Error::MoveFallbackIncomplete {
                    copy,
                    stored_deleted,
                    fetches,
                    ..
                } => {
                    // The STORE succeeded before the move failed: its rows for
                    // a message outside the move are another client's change,
                    // whatever the move's own outcome.
                    if let Some(uid_set) = target_batch.uid_set() {
                        account
                            .observer(folder, conn.connection())
                            .fetches(fetches, uid_set.as_sequence_set());
                    }
                    let mut copy = copy.clone();
                    // A destination whose UIDs are not sticky names no
                    // message a later selection could find (RFC 4315
                    // Section 3 has the server omit COPYUID there); the
                    // folder target alone reports the copy.
                    if move_destination
                        .and_then(|destination| account.folders.get(destination))
                        .is_some_and(|entry| {
                            entry.uid_stickiness()
                                == super::folder_registry::UidStickiness::NotSticky
                        })
                    {
                        copy.copy_uid = None;
                    }
                    Some((copy, *stored_deleted))
                }
                _ => None,
            };
            let leaf = walk.pair_error(
                err,
                if progress.is_some() {
                    None
                } else {
                    destination.as_ref()
                },
                super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
            );
            Some(Err(if let Some((copy, stored_deleted)) = progress {
                move_fallback_record(
                    leaf,
                    &copy,
                    stored_deleted,
                    folder,
                    move_destination.expect("move destination validated"),
                    account.wire_view(),
                )
            } else {
                leaf
            }))
        }
    };

    match classified {
        None => results.extend(target_batch.settle_unsent(operation, folder)),
        Some(Ok(outcome)) => {
            results.extend(target_batch.settle(operation, folder, |target| {
                let verdict = mutation_verdict(target.uid(), &outcome, operation, folder);
                target.seal(verdict)
            }));
        }
        Some(Err(error)) => {
            results.extend(target_batch.settle(operation, folder, |target| {
                let verdict = mutation_error_verdict(&error);
                target.seal(verdict)
            }));
        }
    }
    let items = std::mem::take(&mut results);
    output.wire_outcomes(&mut results, items, &conn);
    Ok(results)
}

/// The error for a MODSEQ group whose checkout is no longer reusable: an
/// earlier group's command abandoned it (its caller timed out with the driver
/// still inside the exchange), or its driver is gone. The group's command
/// would only queue behind that exchange and withdraw unsent at its own
/// deadline, so the group settles at once with the same `Unsent` evidence
/// instead of spending a full timeout per remaining group.
///
/// No replacement checkout is taken. Under the session cap it would wait for
/// capacity the abandoned member holds until its driver exits, and at
/// `pool_cap = 1` that never happens while this checkout is held.
fn unusable_checkout_error(
    conn: &super::PooledConn,
    operation: AccountOperation,
    folder: &MailboxName,
) -> Option<AccountError> {
    (!conn.connection().is_reusable()).then(|| {
        super::account_error_with(
            crate::Error::closed().with_attempt(bifrost_types::TransmissionState::Unsent),
            super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
        )
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_destroy_mutation_groups(
    account: &ImapAccount,
    conn: &super::PooledConn,
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    ids: Vec<DecodedObjectId>,
    operation: AccountOperation,
    held: Option<super::envelope::HeldGeneration>,
    output: &mut MutationOutput<'_>,
) -> Vec<ItemOutcome<MutationSuccess>> {
    let mut results = Vec::new();
    for (unchanged_since, ids) in partition_by_modseq(walk, uidvalidity, ids) {
        if !output.ready().await {
            output.stopped(ids);
            continue;
        }
        let items = run_destroy_mutation_group(
            account,
            conn,
            walk,
            uidvalidity,
            ids,
            operation,
            unchanged_since,
            held,
            output,
        )
        .await;
        output.wire_outcomes(&mut results, items, conn);
    }
    results
}

#[allow(clippy::too_many_arguments)]
async fn run_destroy_mutation_group(
    account: &ImapAccount,
    conn: &super::PooledConn,
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    ids: Vec<DecodedObjectId>,
    operation: AccountOperation,
    unchanged_since: Option<crate::types::ModSeq>,
    held: Option<super::envelope::HeldGeneration>,
    output: &mut MutationOutput<'_>,
) -> Vec<ItemOutcome<MutationSuccess>> {
    let folder = &walk.name;
    let target_batch = TargetBatch::new(ids);
    let uids: Vec<u32> = target_batch.uids().to_vec();
    let Some(uid_set) = target_batch.uid_set().cloned() else {
        return target_batch.settle_unsent(operation, folder);
    };
    if let Some(error) = unusable_checkout_error(conn, operation, folder) {
        return target_batch.settle(operation, folder, |target| {
            target.seal(mutation_error_verdict(&error))
        });
    }
    let fence = output.fence(account);
    let store = first_leg(
        fence.as_ref(),
        conn.connection().uid_store(
            uid_set.as_sequence_set(),
            StoreOperation::AddSilent,
            &[Flag::Deleted],
            unchanged_since.map(Into::into),
            account.command_timeout(),
        ),
    )
    .await;
    if fence.is_some_and(|fence| fence.rejected()) {
        output.stopped(target_batch.into_ids());
        return Vec::new();
    }
    let outcome = match store {
        Ok(result) => {
            account
                .observer(folder, conn.connection())
                .fetches(&result.fetches, uid_set.as_sequence_set());
            if let Some(error) = store_permission_error(&result, operation) {
                let error = walk.error(error, super::error::ImapErrorContext::operation(operation));
                return target_batch.settle(operation, folder, |target| {
                    target.seal(mutation_error_verdict(&error))
                });
            }
            StoreWireOutcome::from_store_result(&result)
        }
        Err(err) => {
            let error = walk.error(
                err,
                super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
            );
            return target_batch.settle(operation, folder, |target| {
                let verdict = mutation_error_verdict(&error);
                target.seal(verdict)
            });
        }
    };
    let expunge_uids = applied_uids_after_store(&uids, &outcome);
    walk.clear_modseqs(uidvalidity, &expunge_uids);
    let target_batch =
        output.publish_store_refusals(target_batch, &expunge_uids, &outcome, operation, folder);
    let expunged = match target_batch.subset_uid_set(&expunge_uids) {
        Some(expunge_set) => {
            expunge_uids_or_fall_back(
                account,
                conn,
                folder,
                expunge_set.as_sequence_set(),
                &expunge_uids,
            )
            .await
        }
        None => Ok(std::collections::HashSet::new()),
    };
    let survivors = match expunged {
        Ok(survivors) => survivors,
        Err(err) => {
            // The expunge failure applies only to the UIDs this round
            // actually marked `\Deleted`; the rest keep the STORE's own
            // verdict.
            let leaf = walk.error(err, super::error::ImapErrorContext::operation(operation));
            let expunge_error = if let MutationOutput::Result(records) = output {
                records.push(((held, uidvalidity), expunge_uids.clone()));
                leaf
            } else {
                destroy_expunge_record(folder, leaf)
            };
            return target_batch.settle(operation, folder, |target| {
                let verdict = if expunge_uids.contains(&target.uid()) {
                    mutation_error_verdict(&expunge_error)
                } else {
                    mutation_verdict(target.uid(), &outcome, operation, folder)
                };
                target.seal(verdict)
            });
        }
    };
    // A target a plain EXPUNGE left behind: another client cleared its
    // `\Deleted` in the race window, so the delete did not happen.
    target_batch.settle(operation, folder, |target| {
        let verdict = if survivors.contains(&target.uid()) {
            Verdict::Failed(concurrency_conflict_error(operation, folder))
        } else {
            mutation_verdict(target.uid(), &outcome, operation, folder)
        };
        target.seal(verdict)
    })
}

/// One flag STORE's worth of targets: the single `UNCHANGEDSINCE` value the
/// command carries and where it came from. `caller_guard` is provenance, not
/// a reading of `unchanged_since`: both a caller version and the MODSEQ cache
/// produce a value, and only the caller's makes a half-applied two-sided
/// patch a blocking partial commit.
struct FlagGroup {
    unchanged_since: Option<crate::types::ModSeq>,
    caller_guard: bool,
    ids: Vec<DecodedObjectId>,
}

#[allow(clippy::too_many_arguments)]
async fn run_flag_mutation_groups(
    account: &ImapAccount,
    conn: &super::PooledConn,
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    groups: Vec<FlagGroup>,
    op: &FlagOp,
    operation: AccountOperation,
    output: &mut MutationOutput<'_>,
) -> Vec<ItemOutcome<MutationSuccess>> {
    let mut results = Vec::new();
    for group in groups {
        if !output.ready().await {
            output.stopped(group.ids);
            continue;
        }
        let items = run_flag_mutation_group(
            account,
            conn,
            walk,
            uidvalidity,
            group,
            op,
            operation,
            output,
        )
        .await;
        output.wire_outcomes(&mut results, items, conn);
    }
    results
}

#[allow(clippy::too_many_arguments)]
async fn run_flag_mutation_group(
    account: &ImapAccount,
    conn: &super::PooledConn,
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    group: FlagGroup,
    op: &FlagOp,
    operation: AccountOperation,
    output: &mut MutationOutput<'_>,
) -> Vec<ItemOutcome<MutationSuccess>> {
    let FlagGroup {
        unchanged_since,
        caller_guard,
        ids,
    } = group;
    let folder = &walk.name;
    let target_batch = TargetBatch::new(ids);
    let uids: Vec<u32> = target_batch.uids().to_vec();
    let Some(uid_set) = target_batch.uid_set().cloned() else {
        return target_batch.settle_unsent(operation, folder);
    };
    if let Some(error) = unusable_checkout_error(conn, operation, folder) {
        return target_batch.settle(operation, folder, |target| {
            target.seal(mutation_error_verdict(&error))
        });
    }
    if let FlagOp::Patch { add, remove } = op
        && !add.is_empty()
        && !remove.is_empty()
    {
        return run_patch_mutation_group(
            account,
            conn,
            walk,
            uidvalidity,
            PatchMutationWork {
                targets: target_batch,
                add,
                remove,
                unchanged_since,
                caller_guard,
            },
            output,
        )
        .await;
    }
    let fence = output.fence(account);
    let outcome = first_leg(
        fence.as_ref(),
        apply_flag_op(
            conn,
            account.observer(folder, conn.connection()),
            uid_set.as_sequence_set(),
            op,
            unchanged_since,
            account.command_timeout(),
        ),
    )
    .await;
    if fence.is_some_and(|fence| fence.rejected()) {
        output.stopped(target_batch.into_ids());
        return Vec::new();
    }
    // Resolve the wire answer and the MODSEQ-cache side effect before the
    // settle, so the classifier is a pure per-target decision.
    let classified = match outcome {
        Ok(outcome) => {
            let changed_uids = applied_uids_after_store(&uids, &outcome);
            walk.clear_modseqs(uidvalidity, &changed_uids);
            Ok(outcome)
        }
        Err(err) => {
            if matches!(op, FlagOp::Patch { .. }) {
                walk.clear_modseqs(uidvalidity, &uids);
            }
            Err(walk.error(
                err,
                super::error::ImapErrorContext::operation(operation).with_folder_scope(folder),
            ))
        }
    };
    match classified {
        Ok(outcome) => target_batch.settle(operation, folder, |target| {
            let verdict = mutation_verdict(target.uid(), &outcome, operation, folder);
            target.seal(verdict)
        }),
        Err(error) => target_batch.settle(operation, folder, |target| {
            let verdict = mutation_error_verdict(&error);
            target.seal(verdict)
        }),
    }
}

/// Apply the two halves of a flag patch with exact per-item accounting.
/// A guarded add can apply to the non-conflicting subset, so its successful
/// UIDs must receive the unguarded remove before they can be reported as
/// `Succeeded(Applied)`.
struct PatchMutationWork<'a> {
    targets: TargetBatch,
    add: &'a FlagSet,
    remove: &'a FlagSet,
    unchanged_since: Option<crate::types::ModSeq>,
    caller_guard: bool,
}

async fn run_patch_mutation_group(
    account: &ImapAccount,
    conn: &super::PooledConn,
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    work: PatchMutationWork<'_>,
    output: &mut MutationOutput<'_>,
) -> Vec<ItemOutcome<MutationSuccess>> {
    let folder = &walk.name;
    let target_batch = work.targets;
    let uids: Vec<u32> = target_batch.uids().to_vec();
    let set = target_batch
        .uid_set()
        .cloned()
        .expect("a two-sided patch group always has at least one target");
    let observer = account.observer(folder, conn.connection());
    let fence = output.fence(account);
    let first = first_leg(
        fence.as_ref(),
        store_flags(
            conn,
            observer,
            set.as_sequence_set(),
            StoreOperation::AddSilent,
            work.add,
            work.unchanged_since,
            account.command_timeout(),
        ),
    )
    .await;
    if fence.is_some_and(|fence| fence.rejected()) {
        output.stopped(target_batch.into_ids());
        return Vec::new();
    }
    let first = match first {
        Ok(first) => first,
        // A failure of the first STORE decides only this MODSEQ group. It
        // must not escape the group loop: outcomes already established for
        // earlier groups are known truth and may never be downgraded to the
        // folder-wide uncertain lane.
        Err(err) => {
            walk.clear_modseqs(uidvalidity, &uids);
            let error = walk.error(
                err,
                super::error::ImapErrorContext::operation(AccountOperation::UpdateFlags),
            );
            return target_batch.settle(AccountOperation::UpdateFlags, folder, |target| {
                let verdict = mutation_error_verdict(&error);
                target.seal(verdict)
            });
        }
    };
    let applied = applied_uids_after_store(&uids, &first);
    walk.clear_modseqs(uidvalidity, &applied);
    let target_batch = output.publish_store_refusals(
        target_batch,
        &applied,
        &first,
        AccountOperation::UpdateFlags,
        folder,
    );

    let second = match target_batch.subset_uid_set(&applied) {
        Some(set) => store_flags(
            conn,
            observer,
            set.as_sequence_set(),
            StoreOperation::RemoveSilent,
            work.remove,
            None,
            account.command_timeout(),
        )
        .await
        .map_err(|err| {
            walk.error(
                err,
                super::error::ImapErrorContext::operation(AccountOperation::UpdateFlags)
                    .with_folder_scope(folder),
            )
        }),
        None => Ok(StoreWireOutcome::Applied),
    };
    target_batch.settle(AccountOperation::UpdateFlags, folder, |target| {
        let verdict =
            patch_mutation_verdict(target.uid(), &first, &second, folder, work.caller_guard);
        target.seal(verdict)
    })
}

/// The verdict for one UID of a two-sided patch group.
///
/// A UID the guarded add did not apply to is decided entirely by that first
/// STORE (a `MODIFIED` conflict, or the whole-command rejection that
/// `PendingRetry`/`Failed` carry). Only a UID the add did apply to reaches
/// the unguarded remove, and only there can the second STORE's answer make
/// it `Succeeded(Applied)`. Any other answer there fails a leg after the add
/// half committed, so the failure carries that add half as a record
/// (`patch_second_store_error`).
fn patch_mutation_verdict(
    uid: u32,
    first: &StoreWireOutcome,
    second: &Result<StoreWireOutcome, AccountError>,
    folder: &MailboxName,
    caller_guard: bool,
) -> Verdict<MutationSuccess> {
    if !store_applied_uid(uid, first) {
        return mutation_verdict(uid, first, AccountOperation::UpdateFlags, folder);
    }
    let leaf = match second {
        Ok(StoreWireOutcome::Applied) => return Verdict::Succeeded(MutationSuccess::Applied),
        Ok(_) => store_failed_error(AccountOperation::UpdateFlags, folder),
        Err(error) => error.clone(),
    };
    mutation_error_verdict(&patch_second_store_error(leaf, folder, caller_guard))
}

/// The single predicate for "the STORE applied to this UID".
fn store_applied_uid(uid: u32, outcome: &StoreWireOutcome) -> bool {
    match outcome {
        StoreWireOutcome::Applied => true,
        StoreWireOutcome::Modified(modified) => !modified.contains(uid),
        StoreWireOutcome::PendingRetry(_) | StoreWireOutcome::Failed => false,
    }
}

fn applied_uids_after_store(requested_uids: &[u32], outcome: &StoreWireOutcome) -> Vec<u32> {
    requested_uids
        .iter()
        .copied()
        .filter(|uid| store_applied_uid(*uid, outcome))
        .collect()
}

fn partition_by_modseq(
    walk: &super::FolderWalk,
    uidvalidity: crate::types::UidValidity,
    ids: Vec<DecodedObjectId>,
) -> Vec<(Option<crate::types::ModSeq>, Vec<DecodedObjectId>)> {
    let mut protected: BTreeMap<crate::types::ModSeq, Vec<DecodedObjectId>> = BTreeMap::new();
    let mut unprotected = Vec::new();
    for id in ids {
        if let Some(modseq) = walk.modseq(uidvalidity, id.uid.get()) {
            protected.entry(modseq).or_default().push(id);
        } else {
            unprotected.push(id);
        }
    }
    let mut groups = protected
        .into_iter()
        .map(|(modseq, ids)| (Some(modseq), ids))
        .collect::<Vec<_>>();
    if !unprotected.is_empty() {
        groups.push((None, unprotected));
    }
    groups
}

async fn apply_flag_op(
    conn: &super::PooledConn,
    observer: super::wakes::Observer<'_>,
    set: &crate::types::SequenceSet,
    op: &FlagOp,
    unchanged_since: Option<crate::types::ModSeq>,
    timeout: std::time::Duration,
) -> Result<StoreWireOutcome, crate::Error> {
    match op {
        FlagOp::Add(flags) => {
            store_flags(
                conn,
                observer,
                set,
                StoreOperation::AddSilent,
                flags,
                unchanged_since,
                timeout,
            )
            .await
        }
        FlagOp::Remove(flags) => {
            store_flags(
                conn,
                observer,
                set,
                StoreOperation::RemoveSilent,
                flags,
                unchanged_since,
                timeout,
            )
            .await
        }
        FlagOp::Set(flags) => {
            store_flags(
                conn,
                observer,
                set,
                StoreOperation::ReplaceSilent,
                flags,
                unchanged_since,
                timeout,
            )
            .await
        }
        FlagOp::Patch { add, remove } if add.is_empty() && remove.is_empty() => {
            Ok(StoreWireOutcome::Applied)
        }
        FlagOp::Patch { add, remove } if add.is_empty() => {
            store_flags(
                conn,
                observer,
                set,
                StoreOperation::RemoveSilent,
                remove,
                unchanged_since,
                timeout,
            )
            .await
        }
        FlagOp::Patch { add, remove } if remove.is_empty() => {
            store_flags(
                conn,
                observer,
                set,
                StoreOperation::AddSilent,
                add,
                unchanged_since,
                timeout,
            )
            .await
        }
        FlagOp::Patch { .. } => {
            unreachable!("two-sided patches are handled with per-UID accounting before this call")
        }
        // `FlagOp` is published and `#[non_exhaustive]`: this arm is a variant
        // added upstream that this crate has not learned, not a server gap.
        _ => Err(crate::Error::LocalRefusal(
            crate::error::LocalRefusal::UnsupportedOperation(
                "flag operation not implemented by bifrost-imap".into(),
            ),
        )),
    }
}

fn store_flag_atoms(flags: &FlagSet) -> Vec<Flag> {
    flags
        .iter()
        .map(|flag| Flag::from_neutral_keyword(flag))
        .collect()
}

async fn store_flags(
    conn: &super::PooledConn,
    observer: super::wakes::Observer<'_>,
    set: &crate::types::SequenceSet,
    operation: StoreOperation,
    flags: &FlagSet,
    unchanged_since: Option<crate::types::ModSeq>,
    timeout: std::time::Duration,
) -> Result<StoreWireOutcome, crate::Error> {
    let flags = store_flag_atoms(flags);
    let result = conn
        .connection()
        .uid_store(
            set,
            operation,
            &flags,
            unchanged_since.map(Into::into),
            timeout,
        )
        .await?;
    // Before any refusal exits: a row for a message outside this operand is
    // another client's change the server announced here once.
    observer.fetches(&result.fetches, set);
    // Every `store_flags` caller is a flag mutation.
    if let Some(error) = store_permission_error(&result, AccountOperation::UpdateFlags) {
        return Err(error);
    }
    Ok(StoreWireOutcome::from_store_result(&result))
}

// Guarded STORE preserves tagged NO as a result for MODIFIED handling.
// Do not flatten an access refusal into the generic Failed outcome: that
// would bypass shared-folder quarantine and discard its wire evidence.
// The error carries the server's own text and code plus the acknowledged
// attempt.
// `operation` is the caller's own: STORE serves both flag updates and the
// `\Deleted` leg of a destroy, and the check classifies under that caller.
fn store_permission_error(
    result: &crate::types::StoreResult,
    operation: AccountOperation,
) -> Option<crate::Error> {
    if matches!(result.status, crate::types::response::StatusKind::Ok) {
        return None;
    }
    let error = crate::Error::no_with_code(result.text.clone(), result.code.clone())
        .with_attempt(bifrost_types::TransmissionState::Acknowledged);
    super::error::permission_denied(
        &error,
        &super::error::ImapErrorContext::operation(operation),
    )
    .then_some(error)
}

// protocol-specific: IMAP STORE can return MODIFIED before it maps to shared MutationOutcome.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StoreWireOutcome {
    Applied,
    Modified(UidSet),
    PendingRetry(UidSet),
    Failed,
}

impl StoreWireOutcome {
    /// Classify a completed STORE.
    ///
    /// Takes the whole [`StoreResult`] rather than a `(code, tagged_ok)` pair
    /// on purpose: the tagged status is the half a caller silently drops, and
    /// dropping it turns a refusal into `Applied`. There is no constructor
    /// that lets a caller supply the code without the status.
    fn from_store_result(result: &crate::types::StoreResult) -> Self {
        let tagged_ok = matches!(result.status, crate::types::response::StatusKind::Ok);
        match (tagged_ok, modified_uids(result.code.as_ref())) {
            (true, None) => Self::Applied,
            (true, Some(modified)) => Self::Modified(modified),
            (false, Some(modified)) => Self::PendingRetry(modified),
            (false, None) => Self::Failed,
        }
    }
}

fn modified_uids(code: Option<&ResponseCode>) -> Option<UidSet> {
    match code {
        // Keep the server's set compact: classification asks membership only
        // for submitted targets, never expands unsolicited numeric spans.
        Some(ResponseCode::Modified(ranges)) => Some(UidSet::from_ranges(
            ranges
                .iter()
                .map(|range| match (range.start_bound(), range.end_bound()) {
                    (crate::types::SeqBound::Number(start), None) => {
                        crate::types::UidRange::single(start)
                    }
                    (
                        crate::types::SeqBound::Number(start),
                        Some(crate::types::SeqBound::Number(end)),
                    ) => crate::types::UidRange::range(start, end),
                    // MODIFIED does not carry the mailbox maximum or the
                    // original endpoint order. Any `*` range therefore maps
                    // to the whole possible UID space instead of being
                    // mistaken for the one concrete UID u32::MAX.
                    (_, Some(crate::types::SeqBound::Star)) | (crate::types::SeqBound::Star, _) => {
                        crate::types::UidRange::range(1, u32::MAX)
                    }
                })
                .collect(),
        )),
        _ => None,
    }
}

// AccountOperation::skips_absent_target requires confirmed subject absence.
// IMAP ignores nonexistent UIDs in successful UID STORE/COPY/MOVE commands;
// neither tagged OK nor omission from MODIFIED proves which UID was present.
// Keep the acknowledged command verdict here rather than inventing Skipped
// from a stale cache. A missing folder/destination and a changed UIDVALIDITY
// also do not establish subject absence and retain their errors. Outlook users
// must not lose a real move failure because the destination disappeared.
/// The verdict for one UID under one STORE answer.
fn mutation_verdict(
    uid: u32,
    outcome: &StoreWireOutcome,
    operation: AccountOperation,
    folder: &MailboxName,
) -> Verdict<MutationSuccess> {
    match outcome {
        StoreWireOutcome::Applied => Verdict::Succeeded(MutationSuccess::Applied),
        StoreWireOutcome::Modified(modified) => {
            if modified.contains(uid) {
                Verdict::Failed(concurrency_conflict_error(operation, folder))
            } else {
                Verdict::Succeeded(MutationSuccess::Applied)
            }
        }
        // Tagged-NO STORE carrying `[MODIFIED ...]`: the server
        // explicitly rejected the command and named the conflicting
        // UIDs. This is a *server-acknowledged* conflict - a complete
        // response crossed the wire, so there is no transmission
        // ambiguity. Per the error model the conflicting UIDs are
        // therefore `Failed(ConcurrencyConflict)` (deriving
        // `Retry::AfterStateRefresh`), NOT `Uncertain` (which is the
        // analogue of an in-flight transport drop and queues for
        // read-back). The remaining UIDs were not committed because the
        // whole STORE was rejected.
        StoreWireOutcome::PendingRetry(modified) => {
            if modified.contains(uid) {
                Verdict::Failed(concurrency_conflict_error(operation, folder))
            } else {
                Verdict::Failed(store_failed_error(operation, folder))
            }
        }
        StoreWireOutcome::Failed => Verdict::Failed(store_failed_error(operation, folder)),
    }
}

fn failed_all(ids: Vec<DecodedObjectId>, error: AccountError) -> Vec<ItemOutcome<MutationSuccess>> {
    ids.into_iter()
        .map(|id| {
            let item = id.id;
            ItemOutcome::Failed(BatchFailure::new(item, error.clone()))
        })
        .collect()
}

/// Defer lane selection until the target permit supplies its item identity.
fn mutation_error_verdict(error: &AccountError) -> Verdict<MutationSuccess> {
    Verdict::SubmissionError(error.clone())
}

/// Remove the just-marked messages, with a bounded fallback for servers
/// that have neither UIDPLUS nor IMAP4rev2.
///
/// `UID EXPUNGE` (RFC 4315 Section 2) is the only command that names the
/// messages to remove. Plain `EXPUNGE` (RFC 3501 Section 6.4.3) removes
/// *every* `\Deleted` message in the mailbox, including ones another
/// client marked and has not committed to removing - so it is only run
/// when `UID SEARCH DELETED` shows the mailbox's `\Deleted` set is
/// a subset of the set this batch marked. This is a check at SEARCH time,
/// not an atomic guarantee: another client can mark a message `\Deleted`
/// before the following plain `EXPUNGE`, and IMAP has no command to close
/// that race without UIDPLUS. When a foreign `\Deleted` message is already
/// present at SEARCH time, return the original `MissingCapability` and leave
/// this batch's messages flagged rather than knowingly expunging foreign mail.
///
/// The race cannot be closed: without UIDPLUS, IMAP has no expunge scoped to
/// named messages (`CLOSE` removes the same set), and pipelining does not make
/// the EXPUNGE conditional on the SEARCH. Keep best-effort permanent delete
/// on these servers because an Outlook user who permanently deletes a
/// message expects it gone. The fallback handles the race in two ways:
/// - Another client may clear `\Deleted` on one of ours (and set it on
///   another) in the window. So the plain EXPUNGE is followed by a `UID
///   SEARCH UID` of the targets: a survivor fails with `ConcurrencyConflict`
///   rather than reporting a permanent delete that did not happen (whether it
///   still carries `\Deleted` is not known), and a probe that fails is an
///   `OperationUnverified` error: every target's removal is uncertain (in
///   flight), never reported as refused.
/// - A message another client marked `\Deleted` in the window is removed with
///   ours. Its owner had asked for exactly that at the next expunge (RFC 3501
///   Section 2.3.2), but the removal is not this mutation's to report, and a
///   frame count need not show it (another of ours may have vanished
///   independently), so every acknowledged plain EXPUNGE wakes `folder` and
///   the next changes pass reads the removal.
///
/// `conn` has `folder` selected by the caller's own walk, so a removal either
/// command reports beyond `expunge_set` (a live VANISHED outside it, or more
/// EXPUNGE frames than it has UIDs) wakes `folder`: another client removed or
/// marked mail there.
///
/// Returns the targets the plain-EXPUNGE path proved still present (always
/// empty after `UID EXPUNGE`).
pub(super) async fn expunge_uids_or_fall_back(
    account: &ImapAccount,
    conn: &super::PooledConn,
    folder: &MailboxName,
    expunge_set: &crate::types::SequenceSet,
    expunge_uids: &[u32],
) -> Result<std::collections::HashSet<u32>, crate::Error> {
    // Read per command: under an operation deadline each command gets only
    // what is left when it is sent (`ImapAccount::within_deadline`).
    let timeout = || account.command_timeout();
    let observer = account.observer(folder, conn.connection());
    match conn.connection().uid_expunge(expunge_set, timeout()).await {
        Ok(removed) => {
            observer.removals(&removed, expunge_set);
            return Ok(std::collections::HashSet::new());
        }
        Err(crate::Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(_))) => {}
        Err(err) => return Err(err),
    }
    // An omitted foreign `\Deleted` UID would pass the subset test, so the
    // answer must be complete membership.
    let deleted = conn
        .connection()
        .uid_search("DELETED", timeout())
        .await?
        .into_membership()?;
    let marked: std::collections::BTreeSet<u32> = expunge_uids.iter().copied().collect();
    let found: std::collections::BTreeSet<u32> = deleted.into_iter().collect();
    if !found.is_subset(&marked) {
        return Err(crate::Error::LocalRefusal(
            crate::error::LocalRefusal::MissingCapability("UIDPLUS".into()),
        ));
    }
    conn.connection().expunge(timeout()).await?;
    account.wakes.observed(folder);
    super::get::still_present(conn.connection(), expunge_uids, timeout())
        .await
        .map_err(|err| crate::Error::OperationUnverified(Box::new(err)))
}
pub(super) fn folder_targets(folder: &MailboxName, role: TargetRole) -> StepTargets {
    StepTargets::complete(vec![TargetRef::new(
        role,
        ErrorScope::Cursor(super::folder_scope(folder)),
    )])
}

/// The selection a deferred destroy record's UIDs belong to: the retained
/// selection's generation, if any, and the wire UIDVALIDITY. Both are
/// needed, since two generations of one folder can share a UIDVALIDITY.
pub(super) type DestroyEpoch = (
    Option<super::envelope::HeldGeneration>,
    crate::types::UidValidity,
);

/// Run one bounded Result-lane window through the bulk folder engine. No task
/// is spawned, so dropping the public future retains its existing cancellation
/// behavior. Records are deferred only for composition, never re-decided here.
pub(super) async fn result_folder_mutation(
    account: &ImapAccount,
    folder: &MailboxName,
    ids: Vec<DecodedObjectId>,
    kind: &MutationKind,
    operation: AccountOperation,
) -> Result<
    (
        Vec<ItemOutcome<MutationSuccess>>,
        Vec<(DestroyEpoch, Vec<u32>)>,
    ),
    AccountError,
> {
    let mut marked_deleted = Vec::new();
    let mut items = Vec::new();
    let mut groups = super::by_generation(ids, |id| id.held).peekable();
    while let Some((_, ids)) = groups.next() {
        match run_folder_mutation_with(
            account,
            folder,
            ids.into_iter().map(|id| (id, None)).collect(),
            kind,
            None,
            operation,
            MutationOutput::Result(&mut marked_deleted),
        )
        .await
        {
            Ok(outcomes) => items.extend(outcomes),
            Err(failure)
                if items.is_empty()
                    && (groups.peek().is_none() || stream_terminating(&failure.error)) =>
            {
                return Err(*failure.error);
            }
            Err(failure) => {
                let stop = stream_terminating(&failure.error);
                items.extend(
                    failure.unaccounted.into_iter().map(|id| {
                        ItemOutcome::from_submission_error(id.id, (*failure.error).clone())
                    }),
                );
                if stop {
                    break;
                }
            }
        }
    }
    Ok((items, marked_deleted))
}

/// The partial-commit error for an EXPUNGE that failed after its STORE marked
/// UIDs `\Deleted`, classified through the shared folder-error rule.
#[cfg(test)]
fn destroy_expunge_error(
    folder: &MailboxName,
    shared_owner: Option<&bifrost_types::PrincipalId>,
    error: crate::Error,
) -> AccountError {
    let leaf = super::error::folder_error(
        error,
        folder,
        shared_owner,
        super::error::ImapErrorContext::operation(AccountOperation::BulkDestroy),
    );
    destroy_expunge_record(folder, leaf)
}
fn destroy_expunge_record(folder: &MailboxName, leaf: AccountError) -> AccountError {
    let targets = folder_targets(folder, TargetRole::Subject);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Deleted,
        targets.clone(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    record.committed(StepEffect::MarkedDeleted, targets, StepReplay::Repeatable);
    finish_partial(leaf, record)
}
fn patch_second_store_error(
    leaf: AccountError,
    folder: &MailboxName,
    caller_guard: bool,
) -> AccountError {
    let targets = folder_targets(folder, TargetRole::Subject);
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        targets.clone(),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    record.committed(
        StepEffect::Updated,
        targets,
        if caller_guard {
            StepReplay::Blocking
        } else {
            StepReplay::Repeatable
        },
    );
    finish_partial(leaf, record)
}
fn move_fallback_record(
    leaf: AccountError,
    copy: &crate::types::CopyResult,
    stored_deleted: bool,
    folder: &MailboxName,
    destination: &MailboxName,
    view: super::envelope::WireView,
) -> AccountError {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        if stored_deleted {
            StepEffect::Deleted
        } else {
            StepEffect::MarkedDeleted
        },
        folder_targets(folder, TargetRole::Subject),
        StepReplay::Repeatable,
        Application::from_leaf(&leaf),
    ));
    let mut refs = vec![
        TargetRef::new(
            TargetRole::Source,
            ErrorScope::Cursor(super::folder_scope(folder)),
        ),
        TargetRef::new(
            TargetRole::Destination,
            ErrorScope::Cursor(super::folder_scope(destination)),
        ),
    ];
    if let Some(mapping) = &copy.copy_uid
        && let Some(validity) = mapping.validity()
    {
        // A zero epoch cannot identify a message. Keep the known folder
        // effect but omit unusable message detail: users need truthful
        // reconciliation targets after a partially completed move.
        // Support detail must be bounded by local policy, never a server's
        // numeric span. The folder target still identifies every copied item
        // when message detail is truncated (StepTargets::at_least).
        let mut remaining = 256usize;
        for range in &mapping.dest_uids {
            for uid in (range.start()..=range.end().unwrap_or(range.start())).take(remaining) {
                remaining -= 1;
                if uid == 0 {
                    continue;
                }
                refs.push(TargetRef::new(
                    TargetRole::Destination,
                    ErrorScope::Message {
                        id: super::envelope::wire_object_id(
                            destination,
                            view,
                            validity,
                            crate::types::Uid::new(uid).expect("nonzero COPYUID UID"),
                        ),
                    },
                ));
            }
            if remaining == 0 {
                break;
            }
        }
    }
    record.committed(
        StepEffect::Copied,
        StepTargets::at_least(refs),
        StepReplay::Blocking,
    );
    if stored_deleted {
        record.committed(
            StepEffect::MarkedDeleted,
            folder_targets(folder, TargetRole::Subject),
            StepReplay::Repeatable,
        );
    }
    finish_partial(leaf, record)
}

fn split_by_uidvalidity(
    ids: Vec<DecodedObjectId>,
    uidvalidity: crate::types::UidValidity,
) -> (Vec<DecodedObjectId>, Vec<DecodedObjectId>) {
    let mut valid = Vec::new();
    let mut stale = Vec::new();
    for id in ids {
        if id.uidvalidity == uidvalidity {
            valid.push(id);
        } else {
            stale.push(id);
        }
    }
    (valid, stale)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::UidRange;

    #[test]
    fn bulk_store_folds_neutral_keywords() {
        let flags = FlagSet::from([
            "$SEEN".to_owned(),
            "$answered".to_owned(),
            "$flagged".to_owned(),
            "$Important".to_owned(),
        ]);
        let atoms: HashSet<_> = store_flag_atoms(&flags).into_iter().collect();
        assert_eq!(
            atoms,
            HashSet::from([
                Flag::Seen,
                Flag::Answered,
                Flag::Flagged,
                Flag::from_imap_str("$Important"),
            ])
        );
    }

    #[test]
    fn flag_op_maps_to_wire_atoms() {
        let flags = HashSet::from(["\\Seen".to_owned(), "$Important".to_owned()]);
        let atoms = flags
            .iter()
            .map(|flag| Flag::from(flag.as_str()).as_imap_str().to_owned())
            .collect::<HashSet<_>>();
        assert!(atoms.contains("\\Seen"));
        assert!(atoms.contains("$Important"));
    }

    #[test]
    fn mutation_groups_are_processed_in_mailbox_order() {
        let mut grouped = HashMap::new();
        for name in ["Zeta", "Archive", "INBOX"] {
            let folder = MailboxName::new(name).expect("valid mailbox");
            grouped.insert(name.to_owned(), (folder, Vec::new()));
        }
        let names: Vec<_> = sorted_mutation_groups(grouped)
            .into_iter()
            .map(|(folder, _)| folder.account_id())
            .collect();
        assert_eq!(names, ["Archive", "INBOX", "Zeta"]);
    }

    #[test]
    fn mutation_groups_with_equal_display_names_use_wire_identity_order() {
        let canonical = MailboxName::new("a").expect("valid mailbox");
        let noncanonical = MailboxName::from_wire("a".into(), b"&AGE-", false);
        let groups = || {
            vec![
                (canonical.clone(), Vec::<DecodedSubmission>::new()),
                (noncanonical.clone(), Vec::new()),
            ]
        };
        let expected = vec![noncanonical.account_id(), canonical.account_id()];
        let reversed: Vec<_> = groups().into_iter().rev().collect();
        for input in [groups(), reversed] {
            let names: Vec<_> = sort_mutation_group_entries(input)
                .into_iter()
                .map(|(folder, _)| folder.account_id())
                .collect();
            assert_eq!(names, expected);
        }
    }

    #[test]
    fn modified_code_maps_per_uid_outcomes() {
        let code = ResponseCode::Modified(vec![UidRange::range(2, 3)]);
        let result = |status, code: Option<ResponseCode>| crate::types::StoreResult {
            fetches: Vec::new(),
            status,
            text: String::new(),
            code,
        };
        assert_eq!(
            StoreWireOutcome::from_store_result(&result(
                crate::types::response::StatusKind::Ok,
                Some(code.clone())
            )),
            StoreWireOutcome::Modified(UidSet::from_numbers([2, 3]))
        );
        assert_eq!(
            StoreWireOutcome::from_store_result(&result(
                crate::types::response::StatusKind::No,
                Some(code)
            )),
            StoreWireOutcome::PendingRetry(UidSet::from_numbers([2, 3]))
        );
        assert_eq!(
            StoreWireOutcome::from_store_result(&result(
                crate::types::response::StatusKind::No,
                None
            )),
            StoreWireOutcome::Failed
        );
    }

    #[test]
    fn pending_retry_conflict_is_failed_not_uncertain() {
        // A tagged-NO STORE carrying `[MODIFIED ...]` is a
        // server-acknowledged conflict with no transmission ambiguity:
        // the conflicting UIDs must surface as `Failed(ConcurrencyConflict)`
        // (driving Retry::AfterStateRefresh), never `Uncertain` (the
        // in-flight-drop analogue that queues for read-back).
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let ids = vec![
            DecodedObjectId::canonical(
                folder.clone(),
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                crate::types::Uid::new(2).expect("valid protocol test value"),
            ),
            DecodedObjectId::canonical(
                folder.clone(),
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                crate::types::Uid::new(5).expect("valid protocol test value"),
            ),
        ];
        let outcome = StoreWireOutcome::PendingRetry(UidSet::from_numbers([2]));
        let outcomes =
            TargetBatch::new(ids).settle(AccountOperation::UpdateFlags, &folder, |target| {
                let verdict = mutation_verdict(
                    target.uid(),
                    &outcome,
                    AccountOperation::UpdateFlags,
                    &folder,
                );
                target.seal(verdict)
            });
        // Every item is Failed - none Uncertain, none Succeeded.
        assert!(
            outcomes.iter().all(|o| matches!(o, ItemOutcome::Failed(_))),
            "PendingRetry conflict must surface as Failed, never Uncertain"
        );
        // The conflicting UID (2) carries ConcurrencyConflict.
        let has_conflict = outcomes.iter().any(|o| {
            matches!(o, ItemOutcome::Failed(f) if matches!(
                f.error.kind(),
                AccountErrorKind::ConcurrencyConflict
            ))
        });
        assert!(
            has_conflict,
            "conflicting UID must surface ConcurrencyConflict"
        );
    }

    #[test]
    fn applied_uids_after_store_excludes_modified_conflicts() {
        assert_eq!(
            applied_uids_after_store(&[1, 2, 3, 4], &StoreWireOutcome::Applied),
            vec![1, 2, 3, 4]
        );
        assert_eq!(
            applied_uids_after_store(
                &[1, 2, 3, 4],
                &StoreWireOutcome::Modified(UidSet::from_numbers([2, 4])),
            ),
            vec![1, 3]
        );
        assert!(
            applied_uids_after_store(
                &[1, 2, 3, 4],
                &StoreWireOutcome::PendingRetry(UidSet::from_numbers([2, 4])),
            )
            .is_empty()
        );
        assert!(applied_uids_after_store(&[1], &StoreWireOutcome::Failed).is_empty());
    }

    #[test]
    fn concurrency_conflict_error_reports_callers_operation() {
        // concurrency_conflict_error / store_failed_error /
        // uidvalidity_changed_error must surface the caller's op so
        // recovery routes correctly for non-idempotent paths.
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        for op in [
            AccountOperation::UpdateFlags,
            AccountOperation::BulkMove,
            AccountOperation::BulkDestroy,
        ] {
            let err = concurrency_conflict_error(op, &folder);
            assert_eq!(err.operation(), Some(op));
            // Folder producers use the cursor-shaped folder scope.
            assert!(matches!(
                err.scope(),
                Some(bifrost_types::ErrorScope::Cursor(
                    bifrost_types::CursorScope::Folder(_)
                ))
            ));
        }
    }

    #[test]
    fn store_failed_error_reports_callers_operation() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let err = store_failed_error(AccountOperation::BulkDestroy, &folder);
        assert_eq!(err.operation(), Some(AccountOperation::BulkDestroy));
        assert!(matches!(
            err.scope(),
            Some(bifrost_types::ErrorScope::Cursor(
                bifrost_types::CursorScope::Folder(_)
            ))
        ));
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Server(ServerErrorKind::Error { status: None })
        ));
    }

    /// The partial-effect note must ride on the real error, not replace it.
    /// An ACL denial and a quota exhaustion derive different recovery, and
    /// an engine that saw only `Protocol(PartialResponse)` would reconcile
    /// (or retry) both identically.
    #[test]
    fn partial_commit_destroy_expunge_failure_marks_deleted() {
        let denied = destroy_expunge_error(
            &folder(),
            None,
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                text: "permission denied".to_owned(),
                code: Some(crate::types::ResponseCode::NoPerm),
            }),
        );
        assert!(
            matches!(
                denied.kind(),
                AccountErrorKind::Authorization(bifrost_types::AccessErrorKind::PermissionDenied)
            ),
            "ACL denial must not be laundered into a generic partial response: {:?}",
            denied.kind()
        );

        let over_quota = destroy_expunge_error(
            &folder(),
            None,
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                text: "over quota".to_owned(),
                code: Some(crate::types::ResponseCode::OverQuota),
            }),
        );
        assert!(matches!(
            over_quota.kind(),
            AccountErrorKind::Server(bifrost_types::ServerErrorKind::QuotaExhausted)
        ));
        assert_ne!(
            denied.recovery(),
            over_quota.recovery(),
            "distinct failures must keep deriving distinct recovery classes"
        );

        // On a shared folder the same denial quarantines only that folder,
        // and the partial-commit record still rides on it.
        let revoked = destroy_expunge_error(
            &folder(),
            Some(&bifrost_types::PrincipalId("alice".to_owned())),
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                text: "permission denied".to_owned(),
                code: Some(crate::types::ResponseCode::NoPerm),
            }),
        );
        assert!(matches!(
            revoked.kind(),
            AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::ScopeRevoked)
        ));

        for err in [&denied, &over_quota, &revoked] {
            assert_eq!(
                err.partial_commit().unwrap().steps()[0].effect(),
                Some(StepEffect::MarkedDeleted)
            );
            assert!(
                err.partial_commit()
                    .unwrap()
                    .steps()
                    .iter()
                    .all(|s| !matches!(s.outcome(), bifrost_types::StepOutcome::Failed { .. }))
            );
        }
    }

    #[test]
    fn uidvalidity_changed_error_reports_callers_operation() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let err = uidvalidity_changed_error(AccountOperation::BulkMove, &folder);
        assert_eq!(err.operation(), Some(AccountOperation::BulkMove));
    }

    #[test]
    fn stream_terminating_keeps_account_authz_and_schema_terminal() {
        use bifrost_types::{PrincipalId, SyncStateErrorKind};
        let auth = crate::account::error::test_support::expired_auth();
        assert!(stream_terminating(&auth));

        let schema = crate::account::error::test_support::incompatible_schema();
        assert!(stream_terminating(&schema));

        let personal_permission_denied =
            crate::account::error::test_support::personal_permission_denied();
        assert!(stream_terminating(&personal_permission_denied));

        // The same NO [NOPERM] on a shared folder, through the production
        // folder classification, is a scoped revocation that must not end
        // the stream.
        let shared_revoked = super::super::error::folder_error(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                text: "permission denied".to_owned(),
                code: Some(crate::types::ResponseCode::NoPerm),
            }),
            &folder(),
            Some(&PrincipalId("alice".to_owned())),
            super::super::error::ImapErrorContext::operation(AccountOperation::UpdateFlags),
        );
        assert!(matches!(
            shared_revoked.kind(),
            AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked)
        ));
        assert!(matches!(
            shared_revoked.recovery(),
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(_))
        ));
        assert!(!stream_terminating(&shared_revoked));

        let transient = crate::account::error::test_support::unavailable_update();
        assert!(!stream_terminating(&transient));
    }

    fn folder() -> MailboxName {
        MailboxName::new("INBOX").expect("valid mailbox")
    }

    fn ids(uids: &[u32]) -> Vec<DecodedObjectId> {
        uids.iter()
            .map(|uid| {
                DecodedObjectId::canonical(
                    folder(),
                    crate::types::UidValidity::new(7).expect("nonzero epoch"),
                    crate::types::Uid::new(*uid).expect("nonzero test UID"),
                )
            })
            .collect()
    }

    /// Settle a real `TargetBatch` over `uids`, classifying each target with
    /// `classify`. The per-item accounting tests drive the production
    /// `settle` rather than calling a verdict function directly, so what
    /// they assert is the accounting the mutation paths actually use.
    fn settled<F>(
        uids: &[u32],
        operation: AccountOperation,
        mut classify: F,
    ) -> Vec<ItemOutcome<MutationSuccess>>
    where
        F: FnMut(u32) -> Verdict<MutationSuccess>,
    {
        TargetBatch::new(ids(uids)).settle(operation, &folder(), |target| {
            let verdict = classify(target.uid());
            target.seal(verdict)
        })
    }

    #[test]
    fn huge_modified_span_stays_compact_and_classifies_only_submitted_targets() {
        let result = crate::types::StoreResult {
            fetches: Vec::new(),
            status: crate::types::response::StatusKind::Ok,
            text: String::new(),
            code: Some(ResponseCode::Modified(vec![UidRange::range(4000000000, 1)])),
        };
        let outcome = StoreWireOutcome::from_store_result(&result);
        let StoreWireOutcome::Modified(ref modified) = outcome else {
            panic!("expected conflicts");
        };
        assert_eq!(modified.ranges(), &[UidRange::range(1, 4000000000)]);
        assert_eq!(
            applied_uids_after_store(&[2, 7, u32::MAX], &outcome),
            vec![u32::MAX]
        );
    }

    #[test]
    fn only_the_modified_response_code_yields_conflicting_uids() {
        assert_eq!(modified_uids(None), None);
        assert_eq!(modified_uids(Some(&ResponseCode::Alert)), None);
        assert_eq!(
            modified_uids(Some(&ResponseCode::Modified(vec![
                UidRange::single(2),
                UidRange::range(5, 7),
            ]))),
            Some(UidSet::from_numbers([2, 5, 6, 7]))
        );
        // An empty MODIFIED list is still a MODIFIED response: the STORE
        // outcome must not silently degrade to "no conflict reported".
        assert_eq!(
            modified_uids(Some(&ResponseCode::Modified(Vec::new()))),
            Some(UidSet::default())
        );
    }

    #[test]
    fn modified_bare_star_is_not_treated_as_the_numeric_maximum() {
        let code = ResponseCode::Modified(vec![UidRange::from_sequence_bounds(
            crate::types::SeqBound::Star,
            None,
        )]);
        let modified = modified_uids(Some(&code)).expect("MODIFIED keeps its conflict set");

        assert!(modified.contains(1));
        assert!(modified.contains(42));
        assert!(modified.contains(u32::MAX));

        let reversed_star = modified_uids(Some(&ResponseCode::Modified(vec![
            UidRange::from_sequence_bounds(
                crate::types::SeqBound::Star,
                Some(crate::types::SeqBound::Number(u32::MAX)),
            ),
        ])))
        .expect("MODIFIED keeps its conflict set");
        assert!(reversed_star.contains(42));

        let numeric_max = modified_uids(Some(&ResponseCode::Modified(vec![UidRange::single(
            u32::MAX,
        )])))
        .expect("numeric UID maximum is concrete");
        assert!(!numeric_max.contains(42));
        assert!(numeric_max.contains(u32::MAX));
    }

    // A tagged-OK STORE carrying `[MODIFIED ...]` partially applied: the
    // named UIDs conflicted, everything else in the same command landed.
    #[test]
    fn modified_outcome_splits_conflicts_from_successes_per_uid() {
        let outcome = StoreWireOutcome::Modified(UidSet::from_numbers([2]));
        let outcomes = settled(&[1, 2, 3], AccountOperation::UpdateFlags, |uid| {
            mutation_verdict(uid, &outcome, AccountOperation::UpdateFlags, &folder())
        });
        assert_eq!(outcomes.len(), 3);
        let failed: Vec<&BatchFailure<bifrost_types::ObjectId>> = outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                ItemOutcome::Failed(failure) => Some(failure),
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1, "only the MODIFIED uid conflicts");
        assert!(
            failed[0].item.0.ends_with(":7:2"),
            "item: {}",
            failed[0].item.0
        );
        assert!(matches!(
            failed[0].error.kind(),
            AccountErrorKind::ConcurrencyConflict
        ));
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
                .count(),
            2,
        );
    }

    #[test]
    fn partially_conflicting_patch_only_succeeds_after_the_remove_lands() {
        let first = StoreWireOutcome::Modified(UidSet::from_numbers([2]));
        let second = Ok(StoreWireOutcome::Applied);
        let outcomes = settled(&[1, 2, 3], AccountOperation::UpdateFlags, |uid| {
            patch_mutation_verdict(uid, &first, &second, &folder(), false)
        });
        assert_eq!(outcomes.len(), 3);
        assert_eq!(
            outcomes
                .iter()
                .filter(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
                .count(),
            2,
            "only the add-applied subset may succeed after the remove does too",
        );
        assert!(outcomes.iter().any(|outcome| {
            matches!(outcome, ItemOutcome::Failed(failure) if matches!(
                failure.error.kind(),
                AccountErrorKind::ConcurrencyConflict
            ))
        }));
    }

    #[test]
    fn acknowledged_second_half_rejection_is_failed() {
        let first = StoreWireOutcome::Modified(UidSet::from_numbers([2]));
        let second = Err(store_failed_error(AccountOperation::UpdateFlags, &folder()));
        let outcomes = settled(&[1, 2], AccountOperation::UpdateFlags, |uid| {
            patch_mutation_verdict(uid, &first, &second, &folder(), false)
        });
        assert!(
            outcomes
                .iter()
                .all(|outcome| matches!(outcome, ItemOutcome::Failed(_)))
        );
        assert!(outcomes.iter().any(|outcome| {
            matches!(outcome, ItemOutcome::Failed(failure) if matches!(
                failure.error.kind(),
                AccountErrorKind::ConcurrencyConflict
            ))
        }));
        assert!(
            outcomes
                .iter()
                .all(|outcome| !matches!(outcome, ItemOutcome::Succeeded(_))),
            "a failed remove after a successful add must not claim a complete patch",
        );
        // The add-applied UID's failure carries the committed add half.
        assert!(outcomes.iter().any(|outcome| {
            matches!(outcome, ItemOutcome::Failed(failure) if failure
                .error
                .partial_commit()
                .is_some_and(|record| record.steps()[0].effect() == Some(StepEffect::Updated)))
        }));
    }

    // A wire error on the first STORE of a two-sided patch decides only the
    // MODSEQ group it belongs to. Earlier groups already carry known
    // outcomes, and known truth must never be downgraded by a later failure.
    #[test]
    fn first_store_error_in_a_patch_group_keeps_earlier_group_outcomes() {
        let first = StoreWireOutcome::Applied;
        let second = Ok(StoreWireOutcome::Applied);
        let mut results = settled(&[1, 2], AccountOperation::UpdateFlags, |uid| {
            patch_mutation_verdict(uid, &first, &second, &folder(), false)
        });
        assert_eq!(
            results
                .iter()
                .filter(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
                .count(),
            2,
        );
        // The same classification `run_patch_mutation_group` applies to a
        // first-STORE wire error, through the retained `FolderWalk::error`.
        let error = super::super::error::folder_error(
            crate::Error::Provider(crate::error::ProviderFailure::Protocol(
                "STORE never answered".into(),
            )),
            &folder(),
            None,
            super::super::error::ImapErrorContext::operation(AccountOperation::UpdateFlags),
        );
        results.extend(settled(&[5], AccountOperation::UpdateFlags, |_| {
            mutation_error_verdict(&error)
        }));
        assert_eq!(results.len(), 3);
        assert_eq!(
            results
                .iter()
                .filter(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
                .count(),
            2,
            "the failing group must not erase outcomes proven for other groups",
        );
        let failed: Vec<&BatchFailure<bifrost_types::ObjectId>> = results
            .iter()
            .filter_map(|outcome| match outcome {
                ItemOutcome::Failed(failure) => Some(failure),
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1);
        assert_eq!(
            failed[0].item,
            bifrost_types::ObjectId(
                super::super::encode_object_id(
                    &folder(),
                    crate::types::UidValidity::new(7).expect("nonzero epoch"),
                    crate::types::Uid::new(5).expect("valid protocol test value")
                )
                .0
            ),
            "only the failing group's id may carry the failure",
        );
    }

    #[test]
    fn dav_owned_bulk_move_destination_is_rejected_before_folder_work() {
        let destination = bifrost_types::FolderId("https://dav.example.test/books/".into());
        let (index, _) = super::super::DavScopeIndex::build(
            vec![destination.clone()],
            Vec::new(),
            &std::collections::HashSet::new(),
        );
        let kind = MutationKind::Move(MembershipScope::Folder(destination));
        let error = validated_move_destination(&index, &kind)
            .expect_err("mail cannot be moved into a DAV collection");
        assert_eq!(error.operation(), Some(AccountOperation::BulkMove));
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
    }

    #[test]
    fn invalid_bulk_move_destination_is_rejected_before_folder_work() {
        let kind = MutationKind::Move(MembershipScope::Folder(bifrost_types::FolderId(
            "IN\r\nBOX".to_owned(),
        )));
        let err = validated_move_destination(&super::super::DavScopeIndex::default(), &kind)
            .expect_err("CRLF cannot be sent as a mailbox");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
        assert_eq!(err.operation(), Some(AccountOperation::BulkMove));
    }

    #[test]
    fn applied_outcome_succeeds_every_target() {
        let outcome = StoreWireOutcome::Applied;
        let outcomes = settled(&[4, 5], AccountOperation::BulkMove, |uid| {
            mutation_verdict(uid, &outcome, AccountOperation::BulkMove, &folder())
        });
        assert!(
            outcomes
                .iter()
                .all(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
        );
    }

    // A tagged-NO STORE with no `[MODIFIED ...]` names no conflicting
    // UIDs, so every target fails - none may be reported Succeeded.
    #[test]
    fn failed_outcome_fails_every_target() {
        let outcome = StoreWireOutcome::Failed;
        let outcomes = settled(&[4, 5], AccountOperation::BulkDestroy, |uid| {
            mutation_verdict(uid, &outcome, AccountOperation::BulkDestroy, &folder())
        });
        assert_eq!(outcomes.len(), 2);
        for outcome in &outcomes {
            match outcome {
                ItemOutcome::Failed(failure) => assert_eq!(
                    failure.error.operation(),
                    Some(AccountOperation::BulkDestroy)
                ),
                other => panic!("expected Failed, got {other:?}"),
            }
        }
    }

    #[test]
    fn in_flight_mutation_error_is_uncertain_but_acknowledged_is_failed() {
        let build = |state| crate::account::error::test_support::unavailable_update_at(state);

        let in_flight = build(TransmissionState::InFlight);
        let uncertain = settled(&[4], AccountOperation::UpdateFlags, |_| {
            mutation_error_verdict(&in_flight)
        });
        assert!(matches!(uncertain.as_slice(), [ItemOutcome::Uncertain(_)]));

        let acknowledged = build(TransmissionState::Acknowledged);
        let failed = settled(&[4], AccountOperation::UpdateFlags, |_| {
            mutation_error_verdict(&acknowledged)
        });
        assert!(matches!(failed.as_slice(), [ItemOutcome::Failed(_)]));
    }

    // The destroy path's expunge-failure split is now a per-UID decision
    // inside one settle: the UIDs this round marked `\Deleted` carry the
    // expunge failure, everything else keeps the STORE's own verdict.
    #[test]
    fn an_expunge_failure_applies_only_to_the_uids_it_marked() {
        let expunge_uids = [2u32];
        let outcome = StoreWireOutcome::Modified(UidSet::from_numbers([3]));
        let expunge_error = destroy_expunge_error(
            &folder(),
            None,
            crate::Error::Provider(crate::error::ProviderFailure::Protocol(
                "EXPUNGE refused".into(),
            )),
        );
        let outcomes = settled(&[2, 3], AccountOperation::BulkDestroy, |uid| {
            if expunge_uids.contains(&uid) {
                mutation_error_verdict(&expunge_error)
            } else {
                mutation_verdict(uid, &outcome, AccountOperation::BulkDestroy, &folder())
            }
        });
        assert_eq!(outcomes.len(), 2);
        assert!(
            outcomes
                .iter()
                .all(|outcome| !matches!(outcome, ItemOutcome::Succeeded(_))),
            "neither the expunged nor the conflicting UID may claim success",
        );
        let conflicts = outcomes
            .iter()
            .filter(|outcome| {
                matches!(outcome, ItemOutcome::Failed(failure) if matches!(
                    failure.error.kind(),
                    AccountErrorKind::ConcurrencyConflict
                ))
            })
            .count();
        assert_eq!(conflicts, 1, "only the MODIFIED uid is a conflict");
    }

    // Every target handed to `failed_all` must come back as its own
    // `Failed` item carrying the encoded object id: a stale-UIDVALIDITY
    // batch must not collapse into one aggregate failure.
    #[test]
    fn failed_all_emits_one_outcome_per_target() {
        let error = uidvalidity_changed_error(AccountOperation::BulkMove, &folder());
        let outcomes = failed_all(ids(&[1, 2, 3]), error);
        assert_eq!(outcomes.len(), 3);
        let items: Vec<String> = outcomes
            .iter()
            .map(|outcome| match outcome {
                ItemOutcome::Failed(failure) => failure.item.0.clone(),
                other => panic!("expected Failed, got {other:?}"),
            })
            .collect();
        assert!(items[0].ends_with(":7:1"), "item: {}", items[0]);
        assert!(items[2].ends_with(":7:3"), "item: {}", items[2]);
    }

    #[test]
    fn stale_uidvalidity_targets_are_kept_for_failed_results() {
        let folder = MailboxName::new("INBOX").expect("valid mailbox");
        let ids = vec![
            DecodedObjectId::canonical(
                folder.clone(),
                crate::types::UidValidity::new(9).expect("nonzero epoch"),
                crate::types::Uid::new(1).expect("valid protocol test value"),
            ),
            DecodedObjectId::canonical(
                folder,
                crate::types::UidValidity::new(10).expect("nonzero epoch"),
                crate::types::Uid::new(2).expect("valid protocol test value"),
            ),
        ];

        let (valid, stale) = split_by_uidvalidity(
            ids,
            crate::types::UidValidity::new(10).expect("valid protocol test value"),
        );
        assert_eq!(valid.len(), 1);
        assert_eq!(
            valid[0].uid,
            crate::types::Uid::new(2).expect("valid protocol test value")
        );
        assert_eq!(stale.len(), 1);
        assert_eq!(
            stale[0].uid,
            crate::types::Uid::new(1).expect("valid protocol test value")
        );
    }
    fn partial_retry() -> AccountError {
        crate::account::error::test_support::retryable_move()
    }
    #[test]
    fn copyuid_diagnostics_omit_invalid_message_identities() {
        // A zero destination UID cannot be built: `UidRange::single` rejects
        // it (RFC 3501 nz-number), so only the invalid UIDVALIDITY is testable.
        for (uid_validity, uid, expected_refs) in [(0, 1, 2), (9, 1, 3)] {
            let copy = crate::types::CopyResult {
                code: None,
                copy_uid: Some(crate::types::response::CopyUid {
                    uid_validity,
                    source_uids: vec![crate::types::UidRange::single(1)],
                    dest_uids: vec![crate::types::UidRange::single(uid)],
                }),
            };
            let error = move_fallback_record(
                partial_retry(),
                &copy,
                false,
                &folder(),
                &MailboxName::new("Archive").unwrap(),
                crate::account::envelope::WireView::Legacy,
            );
            let steps = error.partial_commit().unwrap().steps();
            assert_eq!(steps[0].effect(), Some(StepEffect::Copied));
            assert_eq!(steps[0].targets().refs.len(), expected_refs);
            assert!(!steps[0].targets().complete);
            for target in &steps[0].targets().refs {
                if let ErrorScope::Message { id } = &target.scope {
                    assert!(decode_object_id(id, AccountOperation::BulkMove).is_ok());
                }
            }
        }
    }

    #[test]
    fn copyuid_diagnostic_detail_is_bounded_across_ranges() {
        let copy = crate::types::CopyResult {
            code: None,
            copy_uid: Some(crate::types::response::CopyUid {
                uid_validity: 9,
                source_uids: vec![crate::types::UidRange::single(1)],
                dest_uids: vec![
                    crate::types::UidRange::range(1, 200),
                    crate::types::UidRange::range(u32::MAX, 201),
                    crate::types::UidRange::single(7),
                ],
            }),
        };
        let error = move_fallback_record(
            partial_retry(),
            &copy,
            false,
            &folder(),
            &MailboxName::new("Archive").unwrap(),
            crate::account::envelope::WireView::Legacy,
        );
        let steps = error.partial_commit().unwrap().steps();
        let targets = steps[0].targets();
        assert_eq!(targets.refs.len(), 258);
        assert!(!targets.complete);
    }

    #[test]
    fn guarded_store_permission_denial_keeps_wire_and_attempt_evidence() {
        let result = crate::types::StoreResult {
            fetches: Vec::new(),
            status: crate::types::response::StatusKind::No,
            text: String::new(),
            code: Some(ResponseCode::NoPerm),
        };
        let error = store_permission_error(&result, AccountOperation::BulkDestroy)
            .expect("access refusal survives STORE result");
        assert_eq!(
            error.attempt(),
            Some(bifrost_types::TransmissionState::Acknowledged)
        );
        assert!(matches!(
            error,
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(ResponseCode::NoPerm),
                ..
            })
        ));
    }

    #[test]
    fn partial_commit_move_fallback_retryable_store_refusal_is_protected() {
        let error = move_fallback_record(
            partial_retry(),
            &crate::types::CopyResult::default(),
            false,
            &folder(),
            &MailboxName::new("Archive").unwrap(),
            crate::account::envelope::WireView::Legacy,
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget,bifrost_types::ReconcileAction::ObserveOnly])
        );
        let outcomes = settled(&[4], AccountOperation::BulkMove, |_| {
            mutation_error_verdict(&error)
        });
        assert!(matches!(outcomes.as_slice(), [ItemOutcome::Failed(_)]));
        assert!(
            error
                .partial_commit()
                .unwrap()
                .steps()
                .iter()
                .all(|s| !matches!(s.outcome(), bifrost_types::StepOutcome::Failed { .. }))
        );
    }
    #[test]
    fn partial_commit_move_fallback_expunge_missing_capability_keeps_copy() {
        let leaf = super::super::account_error_with(
            crate::Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(
                "UIDPLUS".into(),
            )),
            super::super::error::ImapErrorContext::operation(AccountOperation::BulkMove)
                .with_folder_scope(&folder()),
        );
        let error = move_fallback_record(
            leaf,
            &crate::types::CopyResult::default(),
            true,
            &folder(),
            &MailboxName::new("Archive").unwrap(),
            crate::account::envelope::WireView::Legacy,
        );
        assert_eq!(error.partial_commit().unwrap().steps().len(), 2);
        assert!(error.recovery().requires_reconciliation());
    }
    #[test]
    fn partial_commit_move_fallback_state_changed_before_send_keeps_copy() {
        let leaf = super::super::account_error_with(
            crate::Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(
                "changed".into(),
            )),
            super::super::error::ImapErrorContext::operation(AccountOperation::BulkMove)
                .with_folder_scope(&folder()),
        );
        let error = move_fallback_record(
            leaf,
            &crate::types::CopyResult::default(),
            false,
            &folder(),
            &MailboxName::new("Archive").unwrap(),
            crate::account::envelope::WireView::Legacy,
        );
        assert_eq!(
            error.partial_commit().unwrap().primary().application,
            Application::NotApplied
        );
        assert!(error.recovery().requires_reconciliation());
    }
    #[test]
    fn partial_commit_patch_second_store_failure_keeps_add_half() {
        let error = patch_second_store_error(partial_retry(), &folder(), false);
        assert!(error.recovery().is_retryable());
        assert_eq!(
            error.partial_commit().unwrap().steps()[0].replay(),
            StepReplay::Repeatable
        );
    }
    #[test]
    fn partial_commit_conditional_patch_add_half_is_blocking() {
        let error = patch_second_store_error(partial_retry(), &folder(), true);
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget,bifrost_types::ReconcileAction::ObserveOnly])
        );
    }
    #[test]
    fn partial_commit_bulk_item_never_carries_siblings() {
        let error = patch_second_store_error(partial_retry(), &folder(), true);
        assert!(
            error
                .partial_commit()
                .unwrap()
                .steps()
                .iter()
                .all(|s| matches!(s.outcome(), bifrost_types::StepOutcome::Committed))
        );
    }
}
