use bifrost_types::FlagSet;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use bifrost_types::{
    AccountOperation, AccountStream, Batch, BatchFailure, BatchUncertain, BulkMutationOutcome,
    BulkMutationStream, BulkStop, Checkpoint, ErrorScope, FlagOp, ItemOutcome, MembershipScope,
    MutationSuccess, ObjectId, PageBoundary, ProtocolErrorKind, SyncEvent,
};
use futures::StreamExt;
use serde_json::{Value, json};

use crate::client::Resource;
use crate::etag::GraphETag;
use crate::types::{BatchRequest, BatchRequestItem};

use super::GraphAccount;
use super::bulk_fence::BulkFence;
use super::get::folder_destination;
use super::graph_error::{
    GraphErrorContext, into_account_error, mutation_item_outcome, protocol_violation,
    unsupported_account_error,
};
use super::inventory::graph_etag;

enum MutationKind {
    SetFlags(FlagOp),
    Move(MembershipScope),
    Destroy,
}

pub(crate) fn bulk_set_flags_stoppable(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
    stop: BulkStop,
    op: FlagOp,
) -> BulkMutationStream {
    if let Err(error) = op.validate_for_account(bifrost_types::Protocol::Graph) {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    bulk_mutation_stream(account, targets, stop, MutationKind::SetFlags(op))
}

pub(crate) fn bulk_move_stoppable(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
    stop: BulkStop,
    destination: MembershipScope,
) -> BulkMutationStream {
    bulk_mutation_stream(account, targets, stop, MutationKind::Move(destination))
}

pub(crate) fn bulk_destroy_stoppable(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
    stop: BulkStop,
) -> BulkMutationStream {
    bulk_mutation_stream(account, targets, stop, MutationKind::Destroy)
}

pub(super) fn bulk_move_if_version_stoppable(
    account: GraphAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
    destination: MembershipScope,
) -> BulkMutationStream {
    individually_versioned(account, targets, stop, MutationKind::Move(destination))
}

pub(super) fn bulk_destroy_if_version_stoppable(
    account: GraphAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
) -> BulkMutationStream {
    individually_versioned(account, targets, stop, MutationKind::Destroy)
}

fn individually_versioned(
    account: GraphAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    account.bulk_admission.register(&stop);
    let kind = std::sync::Arc::new(kind);
    bifrost_types::mutation::versioned_mail_stream(targets, stop, move |target, stop| {
        let account = account.clone();
        let kind = std::sync::Arc::clone(&kind);
        Box::pin(async_stream::stream! {
            // The outer adapter already took this target. Keep it in this
            // active stream so stop between the two polls has a verdict.
            let operation = operation_for_kind(&kind);
            if stop.is_stopped() {
                yield stopped_batch([target.id], 0);
            } else if target.expected_version.is_some() {
                let mut events = bifrost_types::mutation::refused_mail_target(
                    target.id,
                    bifrost_types::AccountError::unsupported(operation, bifrost_types::Protocol::Graph),
                );
                while let Some(event) = events.next().await {
                    yield event;
                }
            } else {
                let fence = BulkFence { gate: &account.bulk_admission, stop: &stop };
                let ids = [target.id];
                let events = chunk_events(&account, &ids, &kind, None, &fence);
                futures::pin_mut!(events);
                while let Some(event) = events.next().await {
                    yield event;
                }
            }
        })
    })
}

pub(crate) fn bulk_set_flags_if_version_stoppable(
    account: GraphAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    stop: BulkStop,
    op: FlagOp,
) -> BulkMutationStream {
    account.bulk_admission.register(&stop);
    Box::pin(async_stream::stream! {
        // Graph JSON batching carries headers on each subrequest, so one
        // envelope can preserve distinct caller ETags. This is not an atomic
        // transaction: a stale target's 412 does not reject its siblings.
        // https://learn.microsoft.com/en-us/graph/json-batching
        let fence = BulkFence { gate: &account.bulk_admission, stop: &stop };
        let chunks = targets
            .take_until(stop.stopped())
            .ready_chunks(super::batch::width(account.capabilities.batching_policy.max_items));
        futures::pin_mut!(chunks);
        while let Some(chunk) = chunks.next().await {
            // ready_chunks can emit a partial chunk when input stops.
            if stop.is_stopped() {
                yield stopped_batch(chunk.into_iter().map(|target| target.id), 0);
                break;
            }
            let mut groups: Vec<(Vec<ObjectId>, HashMap<String, GraphETag>)> =
                vec![(Vec::new(), HashMap::new())];
            let mut rejected = Vec::new();
            for target in chunk {
                let version = op.validate_for_account(bifrost_types::Protocol::Graph).and_then(|()| {
                    refuse_message_write(&target.id, AccountOperation::UpdateFlags)?;
                    account.capabilities.mutation.concurrency.gate_version(
                        AccountOperation::UpdateFlags,
                        target.expected_version.as_ref(),
                        bifrost_types::Protocol::Graph,
                    ).map_err(|error| {
                        error.into_builder()
                            .context(super::graph_error::GraphErrorContext::graph(AccountOperation::UpdateFlags).identity())
                            .try_build()
                            .expect("valid Graph version refusal")
                    })?;
                    target.expected_version.as_ref().map(|version| {
                        version.expected_etag(
                            bifrost_types::Protocol::Graph, AccountOperation::UpdateFlags, false,
                        ).map(GraphETag::from_odata_annotation)
                    }).transpose()
                });
                match version {
                    Ok(version) => {
                        // A repeated ID may carry a different caller version.
                        // Submit it in a later envelope so a map keyed by ID
                        // can never replace the earlier target's precondition.
                        if groups.last().is_some_and(|(ids, _)| ids.contains(&target.id)) {
                            groups.push((Vec::new(), HashMap::new()));
                        }
                        let (ids, expected) = groups.last_mut().expect("one group exists");
                        if let Some(etag) = version {
                            expected.insert(target.id.0.clone(), etag);
                        }
                        ids.push(target.id);
                    }
                    Err(error) => rejected.push(BulkMutationOutcome::Outcome(ItemOutcome::Failed(
                        BatchFailure::new(target.id, error),
                    ))),
                }
            }
            if !rejected.is_empty() {
                yield SyncEvent::Batch(Batch {
                    items: rejected,
                    page_boundary: PageBoundary::Page,
                    server_latency: Duration::ZERO,
                    bytes_in: 0,
                    checkpoint: None,
                });
            }
            let kind = MutationKind::SetFlags(op.clone());
            for (ids, expected) in groups {
                let events = chunk_events(&account, &ids, &kind, Some(&expected), &fence);
                futures::pin_mut!(events);
                while let Some(event) = events.next().await {
                    yield event;
                }
            }
        }
        yield SyncEvent::Done(None);
    })
}

#[cfg(test)]
pub(crate) fn bulk_set_flags_stream(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
    op: FlagOp,
) -> AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>> {
    Box::pin(test_item_stream(bulk_set_flags_stoppable(
        account,
        targets,
        BulkStop::default(),
        op,
    )))
}

#[cfg(test)]
pub(crate) fn bulk_move_stream(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
    destination: MembershipScope,
) -> AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>> {
    Box::pin(test_item_stream(bulk_move_stoppable(
        account,
        targets,
        BulkStop::default(),
        destination,
    )))
}

#[cfg(test)]
pub(crate) fn bulk_destroy_stream(
    account: GraphAccount,
    targets: AccountStream<ObjectId>,
) -> AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>> {
    Box::pin(test_item_stream(bulk_destroy_stoppable(
        account,
        targets,
        BulkStop::default(),
    )))
}

#[cfg(test)]
pub(crate) fn bulk_set_flags_if_version_stream(
    account: GraphAccount,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    op: FlagOp,
) -> AccountStream<SyncEvent<ItemOutcome<MutationSuccess>>> {
    Box::pin(test_item_stream(bulk_set_flags_if_version_stoppable(
        account,
        targets,
        BulkStop::default(),
        op,
    )))
}

/// Chunk the target stream and submit one `$batch` per chunk.
///
/// Every batch is tagged `PageBoundary::Page`, including the last one, and
/// the stream ends with `Done(None)`. That asymmetry with the hydration and
/// inventory lanes - which had to be reworked to tag their terminal chunk
/// `Final` - is deliberate, and it is a fact about the engine rather than a
/// preference: the mutation consumer in `bifrost-sync` loops on
/// `stream.next()` and matches only `Batch` and `Terminated`, treating the
/// END OF THE STREAM as the terminus. It never reads `batch.page_boundary`
/// on this lane, so there is no boundary to hold a final chunk back for.
///
/// The hydration lane is different because a cursor-advancing / checkpointed
/// reader needs to know which chunk closes the stream before the stream
/// itself ends. A mutation batch carries `checkpoint: None` by construction
/// and advances nothing. Tagging the last chunk `Final` here would mean
/// buffering a chunk to discover it is last, which buys the consumer
/// nothing.
///
/// A chunk is not one `Batch`: see `chunk_events` for when its outcomes are
/// released.
fn bulk_mutation_stream(
    account: GraphAccount,
    mut targets: AccountStream<ObjectId>,
    stop: BulkStop,
    kind: MutationKind,
) -> BulkMutationStream {
    account.bulk_admission.register(&stop);
    Box::pin(async_stream::stream! {
        let fence = BulkFence { gate: &account.bulk_admission, stop: &stop };
        let max_items = super::batch::width(account.capabilities.batching_policy.max_items);
        let mut chunk = Vec::with_capacity(max_items);
        loop {
            let next = tokio::select! {
                biased;
                () = stop.stopped() => None,
                next = targets.next() => next,
            };
            let last = next.is_none();
            if let Some(id) = next {
                chunk.push(id);
            }
            if chunk.len() >= max_items || (last && !chunk.is_empty()) {
                let ids = std::mem::replace(&mut chunk, Vec::with_capacity(max_items));
                let events = chunk_events(&account, &ids, &kind, None, &fence);
                futures::pin_mut!(events);
                while let Some(event) = events.next().await {
                    yield event;
                }
            }
            if last {
                break;
            }
        }

        yield SyncEvent::Done(None);
    })
}

fn operation_for_kind(kind: &MutationKind) -> AccountOperation {
    match kind {
        MutationKind::SetFlags(_) => AccountOperation::UpdateFlags,
        MutationKind::Move(_) => AccountOperation::BulkMove,
        MutationKind::Destroy => AccountOperation::BulkDestroy,
    }
}

/// Every event of one chunk, collected. Test support for the chunk-level
/// tests, which pin outcomes rather than how the chunk was cut into batches.
#[cfg(test)]
async fn submit_batch(
    account: &GraphAccount,
    ids: &[ObjectId],
    kind: &MutationKind,
) -> Result<Vec<SyncEvent<ItemOutcome<MutationSuccess>>>, crate::error::GraphError> {
    let stop = BulkStop::default();
    let fence = BulkFence {
        gate: &account.bulk_admission,
        stop: &stop,
    };
    Ok(
        test_item_stream(chunk_events(account, ids, kind, None, &fence))
            .collect()
            .await,
    )
}

#[cfg(test)]
fn test_item_stream(
    stream: impl futures::Stream<Item = SyncEvent<BulkMutationOutcome>>,
) -> impl futures::Stream<Item = SyncEvent<ItemOutcome<MutationSuccess>>> {
    stream.map(|event| match event {
        SyncEvent::Batch(batch) => SyncEvent::Batch(Batch {
            items: batch
                .items
                .into_iter()
                .map(|item| match item {
                    BulkMutationOutcome::Outcome(outcome) => outcome,
                    _ => panic!("unexpected stopped outcome"),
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
        _ => panic!("unexpected bulk event"),
    })
}

/// Adjacent `Batch` events folded into one, bytes summed. Test support for
/// assertions about a chunk's outcomes that do not care how the chunk was
/// released; the release points themselves are pinned separately.
#[cfg(test)]
pub(crate) fn merged_batches(
    events: Vec<SyncEvent<ItemOutcome<MutationSuccess>>>,
) -> Vec<SyncEvent<ItemOutcome<MutationSuccess>>> {
    let mut out: Vec<SyncEvent<ItemOutcome<MutationSuccess>>> = Vec::new();
    for event in events {
        match (out.last_mut(), event) {
            (Some(SyncEvent::Batch(previous)), SyncEvent::Batch(next)) => {
                previous.items.extend(next.items);
                previous.bytes_in += next.bytes_in;
            }
            (_, event) => out.push(event),
        }
    }
    out
}

/// The outcomes still waiting to be released, as one `Batch` carrying the
/// bytes read since the previous release. `None` when nothing is pending.
fn release(
    pending: &mut Vec<ItemOutcome<MutationSuccess>>,
    tally: &crate::client::ByteTally,
    unsupported: &[String],
) -> Option<SyncEvent<BulkMutationOutcome>> {
    if pending.is_empty() {
        return None;
    }
    let mut items = std::mem::take(pending);
    // Graph models only read, flagged and categories. A token outside that
    // vocabulary (`\answered`, `$Junk`, any keyword) is absent from the
    // PATCH body, so an acknowledged write carried only the projection:
    // report it `Downgraded { FlagsPartiallyApplied }` naming the dropped
    // tokens, never `Applied`, which would let the caller believe a keyword
    // is set that Graph never stored. An op whose projection is EMPTY was
    // already refused as `Unsupported`.
    if !unsupported.is_empty() {
        for outcome in &mut items {
            if let ItemOutcome::Succeeded(success) = outcome
                && success.output == MutationSuccess::Applied
            {
                success.output = MutationSuccess::Downgraded {
                    actual: bifrost_types::MutationEffect::FlagsPartiallyApplied {
                        unsupported: unsupported.to_vec(),
                    },
                };
            }
        }
    }
    Some(SyncEvent::Batch(Batch {
        items: items
            .into_iter()
            .map(BulkMutationOutcome::Outcome)
            .collect(),
        page_boundary: PageBoundary::Page,
        server_latency: Duration::default(),
        bytes_in: tally.take(),
        checkpoint: None::<Checkpoint>,
    }))
}

fn stopped_batch(
    ids: impl IntoIterator<Item = ObjectId>,
    bytes_in: u64,
) -> SyncEvent<BulkMutationOutcome> {
    SyncEvent::Batch(Batch {
        items: ids
            .into_iter()
            .map(BulkMutationOutcome::StoppedBeforeDispatch)
            .collect(),
        page_boundary: PageBoundary::Page,
        server_latency: Duration::ZERO,
        bytes_in,
        checkpoint: None,
    })
}

/// Submit one chunk, releasing each outcome as soon as it is decided.
///
/// The rule is that no decided outcome is held across a network await: the
/// pending outcomes go out as a `Batch` before every request the chunk makes
/// and at its end. A released batch has reached the consumer before the
/// next request starts, so a drop - mid-request or right after taking a
/// batch - never takes a decided verdict with it. Each EWS write (public flags, destroy,
/// moves) is released alone right after its acknowledgment; a decoded REST
/// `$batch` envelope releases every final answer and every omitted leg in one
/// `Batch` before any source-absence probe starts, and each probe's verdict
/// goes out before the next probe. An enterprise user whose sync is
/// cancelled mid-chunk expects the changes the server already committed to
/// be reported as committed, not as unconfirmed. Batch shape carries no
/// meaning downstream, so cutting a chunk into several batches costs the
/// consumer nothing; the byte tally is taken per release, so the batches
/// still sum to the chunk's traffic.
///
/// What remains is a request still in flight, whose verdict is not yet
/// decoded and is honestly unconfirmed. An EWS move landing in a Graph
/// mailbox keeps its destination correlation without reopening that window:
/// the returned EWS id is converted to the REST id locally, with no request
/// between the acknowledgment and the release.
fn chunk_events<'a>(
    account: &'a GraphAccount,
    ids: &'a [ObjectId],
    kind: &'a MutationKind,
    expected: Option<&'a HashMap<String, GraphETag>>,
    fence: &'a BulkFence<'_>,
) -> impl futures::Stream<Item = SyncEvent<BulkMutationOutcome>> + Send + 'a {
    async_stream::stream! {
    if ids.is_empty() {
        return;
    }

    if fence.stop.is_stopped() {
        yield stopped_batch(ids.iter().cloned(), 0);
        return;
    }

    // Graph only accepts a full replacement for `categories`; its PATCH
    // surface has no add/remove member operation. Sending the partial flag
    // patch below would omit category tokens entirely, and a category-only
    // request would become `{}` and falsely report Applied on a 2xx. A
    // read-modify-write implementation can replace this rejection later,
    // but it must never silently claim the incremental category change.
    //
    // The same reasoning covers every flag Graph does not model at all
    // (`\answered`, `\draft`, arbitrary keywords): the built body is empty,
    // Graph answers 200 to it, and the caller would be told a flag change
    // landed that was never expressed on the wire. So the test is on the
    // body, not on the token namespace.
    if let MutationKind::SetFlags(op) = kind
        && let Some(error) = invalid_flag_op_error(op)
    {
        yield SyncEvent::Batch(Batch {
            items: ids
                .iter()
                .map(|id| BulkMutationOutcome::Outcome(ItemOutcome::Failed(
                    BatchFailure::new(id.clone(), error.clone()),
                )))
                .collect(),
            page_boundary: PageBoundary::Page,
            server_latency: Duration::default(),
            // Rejected locally, before the chunk reached the wire: the
            // flag op is not expressible against Graph's PATCH surface,
            // so no request was made and nothing was read.
            bytes_in: 0,
            checkpoint: None::<Checkpoint>,
        });
        return;
    }

    let unsupported = match kind {
        MutationKind::SetFlags(op) => unsupported_flag_tokens(op),
        _ => Vec::new(),
    };
    if !unsupported.is_empty() {
        // Per chunk, before its outcomes and before any request. The chunk
        // may hold only preflight failures or 412s, and the stream may be
        // dropped right after this event, so the text claims nothing landed.
        yield SyncEvent::Warning(bifrost_types::Warning::support_only(
            bifrost_types::WarningKind::StrategyDowngraded,
            format!(
                "Graph cannot express flags {}; only the supported flags can be sent",
                unsupported.join(", ")
            ),
        ));
    }

    // One destination proof per chunk, metered with the chunk it admits.
    let (metered, tally) = account.metered();
    let account = &metered;
    let mut pending: Vec<ItemOutcome<MutationSuccess>> = Vec::new();
    // Select the EWS destination before any REST proof. Public sources never
    // go to REST, whose 404 could look like absence. Every move touching a
    // public folder is one EWS MoveItem per item; a public destination takes
    // every source of the chunk, a mailbox destination only public sources.
    let mut admitted_kind = None;
    let mut public_move = None;
    let mut public_destination = false;
    let mut landing_error = None;
    let destination_error = match kind {
        MutationKind::Move(destination) => match folder_destination(destination.clone()) {
            Some(folder) if super::foreign::public_folder_native(&folder.0).is_some() => {
                public_destination = true;
                match super::public_write::admit_move(account, &folder, operation_for_kind(kind))
                    .await
                {
                    Ok(write) => {
                        public_move = Some(write);
                        None
                    }
                    Err(error) => Some(error),
                }
            }
            Some(folder) => {
                let Some(destination) = fence
                    .preflight(admit_move_destination(account, &folder, operation_for_kind(kind)))
                    .await
                else {
                    yield stopped_batch(ids.iter().cloned(), tally.take());
                    return;
                };
                match destination {
                    Ok(concrete) => {
                        // Only an unversioned chunk with a public source pays
                        // for the destination's EWS id.
                        if expected.is_none()
                            && ids.iter().any(|id| {
                                super::foreign::parse_message_id(id)
                                    .public_folder()
                                    .is_some()
                            })
                        {
                            let Some(landing) = fence.preflight(
                                super::public_write::admit_mailbox_landing(
                                    account, &concrete, operation_for_kind(kind),
                                )
                            ).await else {
                                yield stopped_batch(ids.iter().cloned(), tally.take());
                                return;
                            };
                            match landing {
                                Ok(write) => public_move = Some(write),
                                Err(error) => landing_error = Some(error),
                            }
                        }
                        admitted_kind = Some(MutationKind::Move(MembershipScope::Folder(concrete)));
                        None
                    }
                    Err(error) => Some(error),
                }
            }
            None => None,
        },
        _ => None,
    };
    let kind = admitted_kind.as_ref().unwrap_or(kind);
    let (supported, refused): (Vec<ObjectId>, Vec<ObjectId>) =
        ids.iter().cloned().partition(|id| {
            destination_error.is_none()
                && !public_destination
                && refuse_message_write(id, operation_for_kind(kind)).is_ok()
        });
    let ids = supported.as_slice();

    // One mutation chunk is the `$batch` submission plus whatever the
    // etag preflight had to re-read. `refresh_etag` issues one
    // GET per id whose etag was not cached, so leaving it out would
    // under-report a cold chunk by most of its traffic.
    let mut etags = expected.cloned().unwrap_or_default();
    {
        let mut cache = account.etag_index.lock();
        for id in ids {
            // A caller precondition is immutable. Only absent versions may
            // use the legacy observation-to-write guard from cache or GET.
            if !etags.contains_key(&id.0)
                && let Some(etag) = cache.get(&id.0)
            {
                etags.insert(id.0.clone(), etag);
            }
        }
    }
    let public_write = match (kind, expected) {
        (MutationKind::SetFlags(op), None) => {
            Some(super::public_write::Write::Flags(FlagPatch::from_op(op)))
        }
        (MutationKind::Destroy, None) => Some(super::public_write::Write::Destroy),
        (MutationKind::Move(_), None) => public_move,
        _ => None,
    };
    // Mailbox sources moving into a public folder need EWS ids, converted
    // per owning mailbox before the first MoveItem of the chunk.
    let mut translated_sources = HashMap::new();
    let mut settled_sources = HashSet::new();
    if destination_error.is_none()
        && public_write.as_ref().and_then(super::public_write::Write::public_landing).is_some()
    {
        let mailbox: Vec<ObjectId> = refused
            .iter()
            .filter(|id| super::foreign::parse_message_id(id).public_folder().is_none())
            .cloned()
            .collect();
        let groups = super::public_write::translate_source_groups(
            account, &mailbox, operation_for_kind(kind), Some(fence),
        );
        futures::pin_mut!(groups);
        while let Some((group, answers)) = groups.next().await {
            if let Some(answers) = answers {
                for id in group {
                    if let Some(Err(error)) = answers.get(&id) {
                        settled_sources.insert(id.clone());
                        pending.push(ItemOutcome::Failed(BatchFailure::new(id, error.clone())));
                    }
                }
                translated_sources.extend(answers);
                if let Some(event) = release(&mut pending, &tally, &unsupported) {
                    yield event;
                }
            } else {
                settled_sources.extend(group.iter().cloned());
                yield stopped_batch(group, tally.take());
            }
        }
    }
    for id in refused {
        if settled_sources.contains(&id) {
            continue;
        }
        let parsed = super::foreign::parse_message_id(&id);
        let landing = public_write
            .as_ref()
            .and_then(super::public_write::Write::public_landing);
        if let Some(write) = &public_write
            && matches!(kind, MutationKind::Move(_))
            && (parsed.public_folder().is_some() || landing.is_some())
        {
            let outcome = fence.write(
                super::public_write::submit_move(
                    account,
                    &id,
                    write,
                    &translated_sources,
                    operation_for_kind(kind),
                )
            ).await;
            if let Some(outcome) = outcome {
                pending.push(outcome);
            } else {
                yield stopped_batch([id], tally.take());
            }
        } else if let (Some(write), Some(folder)) = (&public_write, parsed.public_folder()) {
            let outcome = fence.write(
                super::public_write::submit(
                    account,
                    &id,
                    folder,
                    parsed.native_id(),
                    write,
                    operation_for_kind(kind),
                )
            ).await;
            if let Some(outcome) = outcome {
                pending.push(outcome);
            } else {
                yield stopped_batch([id], tally.take());
            }
        } else if let (Some(error), Some(_)) = (&landing_error, parsed.public_folder()) {
            pending.push(ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                error.clone(),
            )));
        } else {
            pending.push(ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                destination_error.clone().unwrap_or_else(|| {
                    if matches!(kind, MutationKind::Move(_)) {
                        return super::public_write::versioned_public_move_refusal(
                            ErrorScope::Message { id: id.clone() },
                        );
                    }
                    super::graph_error::unsupported_item_error(
                        operation_for_kind(kind),
                        ErrorScope::Message { id: id.0.into() },
                    )
                }),
            )));
        }
        if let Some(event) = release(&mut pending, &tally, &unsupported) {
            yield event;
        }
    }
    // Keep preflight eligibility per occurrence. A repeated id can reuse a
    // successful observation, but an earlier failure cannot re-enter the
    // batch just because a later occurrence acquired that id's validator.
    let mut eligible = Vec::with_capacity(ids.len());
    for id in ids {
        if requires_etag(kind) && !etags.contains_key(&id.0) {
            if let Some(event) = release(&mut pending, &tally, &unsupported) {
                yield event;
            }
            match fence.preflight(refresh_etag(account, id, kind)).await {
                Some(Ok(etag)) => {
                    etags.insert(id.0.clone(), etag);
                }
                Some(Err(outcome)) => {
                    pending.push(outcome);
                    continue;
                }
                None => {
                    yield stopped_batch([id.clone()], tally.take());
                    continue;
                }
            }
        }
        eligible.push(id);
    }
    let mut requests = Vec::new();
    let mut request_ids = Vec::new();
    for id in eligible {
        let built = match request_for_mutation(account, id, kind, &etags) {
            Ok(built) => built,
            Err(error) => {
                // The id has no endpoint: its shared mailbox is gone from
                // configuration. `SetFlags` / `Move` never reach here (the
                // etag preflight above already filed them), but `Destroy`
                // needs no etag, so this is the only place its stale ids
                // are caught - and propagating would leave every valid
                // sibling of the chunk with no outcome at all, which the
                // engine's mutation pipeline cannot sweep for read-back
                // either, since the terminal `Request(Malformed)` it would
                // raise names the whole request rather than the one id.
                pending.push(ItemOutcome::Failed(BatchFailure::new(
                    id.clone(),
                    into_account_error(
                        error,
                        GraphErrorContext::graph(operation_for_kind(kind)).with_scope(
                            ErrorScope::Message {
                                id: (id.0.clone()).into(),
                            },
                        ),
                    ),
                )));
                continue;
            }
        };
        let Some(request) = built else {
            // `request_for_mutation` returns `Ok(None)` when the
            // mutation cannot be built. For `Move` kinds the etag is
            // preflight-checked above, so this fires either because the
            // destination isn't a folder, or because the destination
            // folder belongs to a different mailbox than the source (a
            // cross-mailbox move is not expressible against one
            // `/users/{owner}` endpoint). Both are caller-side malformed
            // requests. Classify as `Request(Malformed)` so recovery
            // routes to `ClientBug` rather than the misleading
            // `Unsupported(BulkMove)` shape that suggests the protocol
            // doesn't support moves at all. (graph-F4 / F1b)
            pending.push(ItemOutcome::Failed(BatchFailure::new(
                id.clone(),
                super::graph_error::invalid_item_error(
                    operation_for_kind(kind),
                    bifrost_types::ErrorScope::Message {
                        id: (id.0.clone()).into(),
                    },
                    format!(
                        "Graph Move request for {} did not resolve to a same-mailbox folder destination",
                        id.0
                    ),
                ),
            )));
            continue;
        };
        request_ids.push(id.clone());
        requests.push(request);
    }

    if !requests.is_empty() {
        assign_batch_ids(&mut requests);
        let replayable: Vec<_> = requests
            .iter()
            .map(super::batch::subrequest_replayable)
            .collect();
        if let Some(event) = release(&mut pending, &tally, &unsupported) {
            yield event;
        }
        let request = BatchRequest { requests };
        match account.mailboxes.batch_owners(&request_ids) {
            Ok(owners) => {
                let operation = operation_for_kind(kind);
                // Partitions are handled as each completes: a committed
                // partition's verdicts are released before the next wait, so
                // a dropped stream cannot lose them.
                let mut partitions =
                    super::batch::submit(account.mailboxes.primary(), &owners, &request, Some(fence));
                let mut probes = VecDeque::<MoveProbe>::new();
                loop {
                    let partition = tokio::select! {
                        biased;
                        () = fence.stop.stopped(), if !probes.is_empty() => {
                            pending.extend(probes.drain(..).map(|probe| {
                                probe.outcome(&request_ids, kind, false)
                            }));
                            if let Some(event) = release(&mut pending, &tally, &unsupported) {
                                yield event;
                            }
                            continue;
                        }
                        partition = partitions.next() => partition,
                    };
                    let Some(partition) = partition else { break };

                    let budget = partition.budget.clone();
                    let legs = partition.legs.clone();
                    let Some(result) = partition.result else {
                        yield stopped_batch(legs.iter().map(|leg| request_ids[*leg].clone()), tally.take());
                        continue;
                    };
                    let answers = match result {
                        Ok(answers) => answers,
                        Err(error) => {
                            let ids: Vec<ObjectId> =
                                legs.iter().map(|leg| request_ids[*leg].clone()).collect();
                            append_batch_failure(&ids, kind, error, &mut pending);
                            if let Some(event) = release(&mut pending, &tally, &unsupported) {
                                yield event;
                            }
                            continue;
                        }
                    };
                    // Cache and outcome lanes must consume the same validated responses.
                    let resolved = super::batch_routing::resolve_answers(
                        legs.iter().copied(),
                        answers,
                    );
                    // Synchronous, so the cache consequence is recorded before
                    // any verdict is released and no suspension point separates
                    // the decoded envelope from its release.
                    update_etag_cache_from_responses(account, &request_ids, &resolved, kind);
                    // The partition's frozen budget, the one its hold used.
                    let budget_for = |_: &ObjectId| Some(budget.clone());
                    let answered: HashSet<usize> =
                        resolved.iter().map(|(index, _)| *index).collect();
                    for (index, item) in resolved {
                        if !fence.stop.is_stopped() && probes_move_source(operation, &item) {
                            probes.push_back(MoveProbe { index, item, budget: budget.clone() });
                        } else {
                            pending.push(response_outcome(
                                &request_ids[index], item, kind, &budget_for, false,
                            ));
                        }
                    }
                    // Only this partition's legs can be unanswered here.
                    let settled: HashSet<usize> = (0..request_ids.len())
                        .filter(|index| !legs.contains(index) || answered.contains(index))
                        .collect();
                    pending.extend(unanswered_outcomes(&request_ids, &settled, kind, &replayable));
                    if let Some(event) = release(&mut pending, &tally, &unsupported) {
                        yield event;
                    }
                }
                // Every final answer and every omitted leg went out above,
                // before the first source-absence probe.
                while let Some(probe) = probes.pop_front() {
                    // A stopped probe leaves the original move refusal
                    // intact. Publish other unprobed refusals while a read
                    // that already crossed the fence is still settling.
                    let absent = {
                        let read = fence.preflight(confirm_move_source_absence(
                            account, &request_ids[probe.index], operation, &probe.item,
                        ));
                        futures::pin_mut!(read);
                        tokio::select! {
                            biased;
                            () = fence.stop.stopped(), if !probes.is_empty() => {
                                pending.extend(probes.drain(..).map(|probe| {
                                    probe.outcome(&request_ids, kind, false)
                                }));
                                if let Some(event) = release(&mut pending, &tally, &unsupported) {
                                    yield event;
                                }
                                read.await
                            }
                            result = &mut read => result,
                        }.unwrap_or(false)
                    };
                    pending.push(probe.outcome(&request_ids, kind, absent));
                    if let Some(event) = release(&mut pending, &tally, &unsupported) {
                        yield event;
                    }
                }
            }
            Err(error) => append_batch_failure(&request_ids, kind, error, &mut pending),
        }
    }

    if let Some(event) = release(&mut pending, &tally, &unsupported) {
        yield event;
    }
    }
}

struct MoveProbe {
    index: usize,
    item: crate::types::BatchResponseItem,
    budget: bifrost_types::ThrottleBudget,
}

impl MoveProbe {
    fn outcome(
        self,
        request_ids: &[ObjectId],
        kind: &MutationKind,
        absent: bool,
    ) -> ItemOutcome<MutationSuccess> {
        response_outcome(
            &request_ids[self.index],
            self.item,
            kind,
            &|_| Some(self.budget.clone()),
            absent,
        )
    }
}

/// A failed envelope must not erase local decisions or abandon later chunks.
/// In-flight failures leave every submitted write unconfirmed. A successful
/// envelope that cannot be decoded proves no individual write's outcome either.
/// A rejected envelope or an unsent request instead fails each submitted id.
/// Account-wide errors retain their classification on every item; consuming the
/// remaining targets ensures even those ids receive an explicit outcome.
fn append_batch_failure(
    ids: &[ObjectId],
    kind: &MutationKind,
    error: crate::error::GraphError,
    outcomes: &mut Vec<ItemOutcome<MutationSuccess>>,
) {
    let error = into_account_error(error, GraphErrorContext::graph(operation_for_kind(kind)));
    for id in ids {
        let scoped = super::batch::scope_envelope_error(&error, id);
        let item = id.clone();
        outcomes.push(ItemOutcome::from_submission_error(item, scoped));
    }
}

/// Validate `$batch` subresponses against the submitted request ids.
///
/// A response whose id does not parse as a submitted index, parses out of
/// range, or repeats an index already answered is DISCARDED; the first
/// response for an index wins. Both consumers of the wire data - the etag
/// cache and the outcome projection - read this one resolved list, because
/// they used to walk the raw subresponses independently and disagreed on
/// malformed input: a `412` followed by a duplicate `200` for the same
/// request left an etag installed while the accepted outcome was a
/// concurrency conflict, so the retry re-sent against a version the caller
/// had already been told was stale. The chunk stream applies the same rule
/// per partition (`batch_routing::resolve_answers` over the partition's legs).
#[cfg(test)]
fn resolve_batch_responses(
    request_ids: &[ObjectId],
    responses: Vec<crate::types::BatchResponseItem>,
) -> Vec<(usize, crate::types::BatchResponseItem)> {
    super::batch_routing::resolve_answers(0..request_ids.len(), responses)
}

fn update_etag_cache_from_responses(
    account: &GraphAccount,
    request_ids: &[ObjectId],
    responses: &[(usize, crate::types::BatchResponseItem)],
    kind: &MutationKind,
) {
    let mut cache = account.etag_index.lock();
    for (index, response) in responses {
        let Some(id) = request_ids.get(*index) else {
            continue;
        };
        // A 404 means there is no object version left to condition a future
        // write on. Destroy maps that response to Skipped, but it still has
        // to evict the cached etag for the same id.
        if response.status == 412
            || response.status == 404
            || ((200..300).contains(&response.status)
                && matches!(kind, MutationKind::Move(_) | MutationKind::Destroy))
        {
            cache.observe(&id.0, super::EtagObservation::Invalidated);
            continue;
        }
        if (200..300).contains(&response.status) {
            let etag = response
                .headers
                .as_ref()
                .and_then(|headers| {
                    headers
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case("etag"))
                        .map(|(_, value)| GraphETag::from_odata_annotation(value))
                })
                .or_else(|| response.body.as_ref().and_then(graph_etag));
            cache.observe(&id.0, super::EtagObservation::Written(etag));
        }
    }
}

/// Project the `$batch` responses onto the submitted request ids,
/// appending exactly one `ItemOutcome` per id to `item_outcomes`.
///
/// Pure over the RESOLVED response list produced by
/// `resolve_batch_responses`, which is where invalid and duplicate response
/// ids are discarded - fabricating an id the caller never submitted would
/// put a stranger on the lane while the real id stays unanswered. Taking
/// the resolved list rather than the raw one is what keeps the etag cache
/// and the outcome lanes reading the same subresponse for an id.
///
/// An id Graph never answered lands on the UNCERTAIN lane. The `$batch`
/// envelope decoded, which is evidence about the envelope and nothing
/// else: a `move` or `permanentDelete` that committed and then lost its
/// subresponse is byte-identical to one that never ran. The uncertain lane is exactly
/// the lane for "this write may have landed, read it back rather than
/// replay it". Reporting `Failed(ContractViolation)` instead classified
/// terminal, so the engine recorded `failed_terminal` with no read-back
/// and permanently mis-stated an applied mutation as a lost one.
///
/// The chunk stream composes `response_outcome` and `unanswered_outcomes`
/// itself, because it releases the answers before the source-absence
/// probes; this whole-envelope projection is the tests' view of the same two
/// functions.
#[cfg(test)]
fn reconcile_mutation_responses(
    request_ids: &[ObjectId],
    responses: Vec<(usize, crate::types::BatchResponseItem)>,
    kind: &MutationKind,
    item_outcomes: &mut Vec<ItemOutcome<MutationSuccess>>,
    // The mailbox budget each id's sub-request was charged to
    // (`GraphAccount::budget_for_object`), stamped on a throttled item.
    budget_for: &dyn Fn(&ObjectId) -> Option<bifrost_types::ThrottleBudget>,
    replayable: &[bool],
    absent_sources: &HashSet<usize>,
) {
    let answered: HashSet<usize> = responses.iter().map(|(index, _)| *index).collect();
    for (index, item) in responses {
        item_outcomes.push(response_outcome(
            &request_ids[index],
            item,
            kind,
            budget_for,
            absent_sources.contains(&index),
        ));
    }
    item_outcomes.extend(unanswered_outcomes(
        request_ids,
        &answered,
        kind,
        replayable,
    ));
}

/// One resolved `$batch` answer projected onto its submitted id.
/// `absent_source` is the source-absence probe's verdict for a move `404`.
fn response_outcome(
    id: &ObjectId,
    item: crate::types::BatchResponseItem,
    kind: &MutationKind,
    budget_for: &dyn Fn(&ObjectId) -> Option<bifrost_types::ThrottleBudget>,
    absent_source: bool,
) -> ItemOutcome<MutationSuccess> {
    let scope = ErrorScope::Message {
        id: (id.0.clone()).into(),
    };
    let (headers, body, retry_after) = super::batch::response_parts(&item);
    mutation_item_outcome(
        item.status,
        headers,
        body,
        retry_after,
        if skips_absent_write(operation_for_kind(kind), absent_source) {
            crate::account::batch::AbsentMeans::Success
        } else {
            crate::account::batch::AbsentMeans::Failure
        },
        id.clone(),
        operation_for_kind(kind),
        scope,
        budget_for(id),
    )
}

/// The uncertain outcome of every submitted id the decoded envelope never
/// answered.
fn unanswered_outcomes(
    request_ids: &[ObjectId],
    answered: &HashSet<usize>,
    kind: &MutationKind,
    replayable: &[bool],
) -> Vec<ItemOutcome<MutationSuccess>> {
    request_ids
        .iter()
        .enumerate()
        .filter(|(index, _)| !answered.contains(index))
        .map(|(index, id)| {
            ItemOutcome::Uncertain(BatchUncertain::new(
                id.clone(),
                super::graph_error::batch_response_missing(
                    operation_for_kind(kind),
                    Some(ErrorScope::Message {
                        id: (id.0.clone()).into(),
                    }),
                    format!(
                        "Graph $batch returned no response for {}; the item's fate is unknown",
                        id.0
                    ),
                    replayable.get(index).copied().unwrap_or(false),
                ),
            ))
        })
        .collect()
}

/// Fetch the etag of one id that requires one and has no cached value.
/// Returns its outcome instead when the fetch fails (`Failed`) or proves the
/// subject absent (`Skipped`).
async fn refresh_etag(
    account: &GraphAccount,
    id: &ObjectId,
    kind: &MutationKind,
) -> Result<GraphETag, ItemOutcome<MutationSuccess>> {
    let id = id.clone();
    match fetch_message_observation(account, &id, "id", operation_for_kind(kind)).await {
        Ok(value) => {
            if let Some(etag) = graph_etag(&value) {
                Ok(etag)
            } else {
                // Missing etag after a refresh is a Graph
                // contract violation (`Protocol(MissingField)`),
                // not an `Unsupported` op. Surface it on the
                // failed lane so the consumer sees structured
                // evidence rather than a misclassified terminal.
                Err(ItemOutcome::Failed(BatchFailure::new(
                    id.clone(),
                    protocol_violation(
                        ProtocolErrorKind::MissingField,
                        operation_for_kind(kind),
                        Some(ErrorScope::Message {
                            id: (id.0.clone()).into(),
                        }),
                        // The refresh was answered; this item's write is
                        // left out of the batch, so it was never sent.
                        bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                        format!(
                            "Graph message {} did not expose an etag after refresh",
                            id.0
                        ),
                    ),
                )))
            }
        }
        Err(error) if skips_absent_message(&error, operation_for_kind(kind)) => {
            Err(ItemOutcome::Succeeded(bifrost_types::BatchSuccess::new(
                id,
                MutationSuccess::Skipped,
            )))
        }
        Err(error) => Err(ItemOutcome::Failed(BatchFailure::new(id, error))),
    }
}

/// Whether a resolved `$batch` answer is a move `404` that only a probe of
/// the source can classify: `ErrorItemNotFound` (or no code) can name either
/// end of the move.
fn probes_move_source(operation: AccountOperation, item: &crate::types::BatchResponseItem) -> bool {
    if !is_move_operation(operation) || item.status != 404 {
        return false;
    }
    let code = item
        .body
        .as_ref()
        .and_then(|body| body["error"]["code"].as_str());
    !code.is_some_and(|code| code != "ErrorItemNotFound")
}

fn is_move_operation(operation: AccountOperation) -> bool {
    matches!(
        operation,
        AccountOperation::BulkMove
            | AccountOperation::MoveThread
            | AccountOperation::AddToContainer
    )
}

pub(crate) fn skips_absent_write(operation: AccountOperation, absent_source: bool) -> bool {
    operation.skips_absent_target() && (!is_move_operation(operation) || absent_source)
}

pub(crate) async fn confirm_move_source_absence(
    account: &GraphAccount,
    source: &ObjectId,
    operation: AccountOperation,
    item: &crate::types::BatchResponseItem,
) -> bool {
    // ErrorItemNotFound can name either end of the move. Outlook users
    // expect an error when the destination vanished and their mail remains.
    if !probes_move_source(operation, item) {
        return false;
    }
    fetch_message_observation(account, source, "id", operation)
        .await
        .is_err_and(|error| skips_absent_message(&error, operation))
}

/// Apply subject absence policy to a by-message observation, never a folder
/// lookup or an unsupported route. Outlook users expect vanished mail removed
/// from view even when it disappears before the write's validator preflight.
pub(crate) fn skips_absent_message(
    error: &bifrost_types::AccountError,
    operation: AccountOperation,
) -> bool {
    // An ambiguous not-found (Exchange's ErrorItemNotFound can mean denied
    // access) or a locally refused one proves nothing about the message.
    operation.skips_absent_target()
        && error.permits_absence_inference(bifrost_types::ResourceKind::Message)
        && matches!(error.scope(), Some(ErrorScope::Message { .. }))
}

fn requires_etag(kind: &MutationKind) -> bool {
    matches!(kind, MutationKind::SetFlags(_) | MutationKind::Move(_))
}

fn request_for_mutation(
    account: &GraphAccount,
    id: &ObjectId,
    kind: &MutationKind,
    etags: &HashMap<String, GraphETag>,
) -> Result<Option<BatchRequestItem>, crate::error::GraphError> {
    let effect = match kind {
        MutationKind::SetFlags(op) => MessageWrite::Patch(patch_for_flags(op)),
        MutationKind::Move(destination) => {
            let Some(folder) = folder_destination(destination.clone()) else {
                return Ok(None);
            };
            MessageWrite::Move(folder)
        }
        MutationKind::Destroy => MessageWrite::Destroy,
    };
    plan_message_write(account, id, effect, etags.get(&id.0))
}

/// Admit a caller-supplied move destination and return the concrete,
/// owner-qualified folder id the move names on the wire.
///
/// A bare `FolderId` cannot say whether it is a primary Graph folder or a
/// legacy (pre-tagging) public EWS folder id, and a queued move may still
/// carry the latter. Discovery cannot prove a bare id is not public, so the
/// proof runs the other way: the destination must resolve as a mail folder on
/// its owning mailbox through Graph, which has no public-folder surface. An
/// unresolvable destination fails every target before any move is sent. An
/// Outlook user expects a move to an unavailable folder to fail and leave the
/// message where it is, never to see it reported as vanished because Graph
/// answered the move with an item-not-found. Sending the returned id rather
/// than the caller's spelling makes the move target the folder just observed,
/// well-known names included.
pub(crate) async fn admit_move_destination(
    account: &GraphAccount,
    folder: &bifrost_types::FolderId,
    operation: AccountOperation,
) -> Result<bifrost_types::FolderId, bifrost_types::AccountError> {
    if let Some(error) = public_move_refusal(account, folder, operation).await {
        return Err(error);
    }
    // A read preflight under a mutating operation: safe to repeat, and no
    // move was dispatched whatever happened to it.
    let context = GraphErrorContext::graph(operation)
        .with_scope(ErrorScope::Mailbox {
            id: folder.0.clone().into(),
        })
        .idempotent();
    let parsed = super::foreign::parse_folder(folder);
    let owner = parsed.foreign().map(|f| f.mailbox.as_str());
    let client = account
        .mailboxes
        .client_for_owner(owner)
        .map_err(|error| into_account_error(error, context.clone()))?;
    let path = format!(
        "{}/mailFolders/{}?$select=id",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(parsed.native_id()),
    );
    let value: Value = client
        .get_json(Resource::Outlook, &path)
        .await
        .map_err(|error| into_account_error(error, context.clone()))?;
    let native = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty() && !id.contains(['\u{1e}', '\u{1f}']))
        .ok_or_else(|| {
            into_account_error(
                crate::error::GraphError::ContractViolation {
                    message: "Graph move destination lookup returned no usable folder id".into(),
                },
                context,
            )
        })?;
    Ok(bifrost_types::FolderId(super::foreign::qualify_with_owner(
        owner, native,
    )))
}

async fn public_move_refusal(
    account: &GraphAccount,
    folder: &bifrost_types::FolderId,
    operation: AccountOperation,
) -> Option<bifrost_types::AccountError> {
    if super::foreign::public_folder_native(&folder.0).is_some() {
        let scope = ErrorScope::Mailbox {
            id: folder.0.clone().into(),
        };
        let Some(native) = super::foreign::valid_public_folder_native(&folder.0) else {
            return Some(super::graph_error::invalid_item_error(
                operation,
                scope,
                "invalid public folder id",
            ));
        };
        if account
            .public_folders
            .public_folder_routing(&bifrost_types::FolderId(native.into()))
            .await
            .is_none()
        {
            // An Outlook user expects an unavailable destination to fail the move
            // without sending the message to a different mailbox. A browse
            // cannot establish destination absence for a public folder.
            return Some(super::graph_error::stale_local_state_error(
                operation,
                scope,
                "public move destination has no EWS routing entry",
            ));
        }
        return Some(super::graph_error::unsupported_item_error(operation, scope));
    }

    // Preserve the refusal for legacy public destination ids we can identify.
    account
        .public_folders
        .is_known_public_folder(folder)
        .await
        .then(|| super::graph_error::unsupported_account_error(operation))
}

/// Admission is shared by both write doors before any preflight request.
pub(crate) fn refuse_message_write(
    id: &ObjectId,
    operation: AccountOperation,
) -> Result<(), bifrost_types::AccountError> {
    if super::pim::ews_read_folder(id).is_some() {
        return Err(super::graph_error::unsupported_item_error(
            operation,
            ErrorScope::Message { id: id.clone() },
        ));
    }
    Ok(())
}

/// A shared routed observation, cached under the durable owner-qualified id.
/// Bulk preflight may use a prior cache observation; typed read-modify-write
/// must fetch the fields it edits. Collapsing those policies would either add
/// reads or let category edits overwrite changes since a stale cached body.
pub(crate) async fn fetch_message_observation(
    account: &GraphAccount,
    id: &ObjectId,
    select: &str,
    operation: AccountOperation,
) -> Result<Value, bifrost_types::AccountError> {
    let context =
        GraphErrorContext::graph(operation).with_scope(ErrorScope::Message { id: id.clone() });
    let parsed = super::foreign::parse_message_id(id);
    let client = account
        .mailboxes
        .client_for_owner(parsed.owner())
        .map_err(|error| into_account_error(error, context.clone()))?;
    let query = super::pim::select_query(select);
    let path = format!(
        "{}/messages/{}?{query}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(parsed.native_id()),
    );
    let value: Value = match client.get_json(Resource::Outlook, &path).await {
        Ok(value) => value,
        Err(error) => {
            if error.response_status() == Some(reqwest::StatusCode::NOT_FOUND) {
                account
                    .etag_index
                    .lock()
                    .observe(&id.0, super::EtagObservation::Invalidated);
            }
            return Err(into_account_error(error, context));
        }
    };
    // Outlook users expect to open the requested message and guard edits
    // with its own version. Correlate before exposing either body or etag.
    let native_id = parsed.native_id();
    if !super::foreign::valid_rest_mail_native(native_id)
        || value.get("id").and_then(Value::as_str) != Some(native_id)
    {
        let transmission = if operation == AccountOperation::Hydrate {
            bifrost_types::TransmissionState::Acknowledged
        } else {
            bifrost_types::TransmissionState::Unsent
        };
        return Err(protocol_violation(
            ProtocolErrorKind::ContractViolation,
            operation,
            Some(ErrorScope::Message { id: id.clone() }),
            bifrost_types::AttemptCause::new(transmission),
            "Graph by-id message response did not identify the requested message",
        ));
    }
    if let Some(etag) = graph_etag(&value) {
        account.etag_index.lock().insert(id.0.clone(), etag);
    }
    Ok(value)
}

/// The shared mail write planner. Reporting and observation ownership stay at
/// the two public doors; wire routing and legacy observed guards do not.
pub(crate) enum MessageWrite {
    Patch(Value),
    Move(bifrost_types::FolderId),
    Destroy,
}

pub(crate) fn same_mailbox_destination(id: &ObjectId, folder: &bifrost_types::FolderId) -> bool {
    let source = super::foreign::parse_message_id(id);
    if source.public_folder().is_some() || super::foreign::public_folder_native(&folder.0).is_some()
    {
        return false;
    }
    let destination = super::foreign::parse_folder(folder);
    super::foreign::same_owner(
        destination.foreign().map(|f| f.mailbox.as_str()),
        source.owner(),
    )
}

pub(crate) fn plan_message_write(
    account: &GraphAccount,
    id: &ObjectId,
    effect: MessageWrite,
    etag: Option<&GraphETag>,
) -> Result<Option<BatchRequestItem>, crate::error::GraphError> {
    let parsed = super::foreign::parse_message_id(id);
    let prefix = account
        .mailboxes
        .client_for_owner(parsed.owner())?
        .api_path_prefix();
    let native = bifrost_net::url::encode_path_component(parsed.native_id());
    let (method, suffix, body) = match effect {
        MessageWrite::Patch(body) => {
            if etag.is_none() {
                return Ok(None);
            }
            ("PATCH", "", Some(body))
        }
        MessageWrite::Move(folder) => {
            if etag.is_none() || !same_mailbox_destination(id, &folder) {
                return Ok(None);
            }
            let destination = super::foreign::parse_folder(&folder);
            (
                "POST",
                "/move",
                Some(json!({"destinationId": destination.native_id()})),
            )
        }
        MessageWrite::Destroy => ("POST", "/permanentDelete", None),
    };
    // Move and permanentDelete do not document atomic If-Match enforcement.
    // Retain their legacy observed headers without advertising caller-version
    // support. An Outlook user must not be promised a guard the action lacks.
    let headers =
        etag.map(|etag| HashMap::from([("If-Match".to_string(), etag.clone().into_string())]));
    Ok(Some(BatchRequestItem {
        id: "0".to_string(),
        method: method.to_string(),
        url: format!("{prefix}/messages/{native}{suffix}"),
        body,
        headers,
    }))
}

pub(crate) fn assign_batch_ids(requests: &mut [BatchRequestItem]) {
    for (index, request) in requests.iter_mut().enumerate() {
        request.id = index.to_string();
    }
}

#[derive(Default)]
pub(super) struct FlagPatch {
    pub(super) read: Option<bool>,
    pub(super) flagged: Option<bool>,
    pub(super) categories: Option<Vec<String>>,
}

impl FlagPatch {
    fn from_op(op: &FlagOp) -> Self {
        let mut patch = Self::default();
        match op {
            FlagOp::Add(flags) => patch.apply(flags, true),
            FlagOp::Remove(flags) => patch.apply(flags, false),
            FlagOp::Set(flags) => {
                // Set replaces every field we own, including absent tokens.
                patch.read = Some(false);
                patch.flagged = Some(false);
                patch.categories = Some(categories_from_flags(flags));
                patch.apply(flags, true);
            }
            FlagOp::Patch { add, remove } => {
                patch.apply(add, true);
                patch.apply(remove, false);
            }
            _ => {}
        }
        patch
    }

    fn apply(&mut self, flags: &FlagSet, value: bool) {
        for flag in flags {
            match graph_flag_field(flag) {
                Some(GraphFlagField::Read) => self.read = Some(value),
                Some(GraphFlagField::Flagged) => self.flagged = Some(value),
                None => {}
            }
        }
    }
}

fn patch_for_flags(op: &FlagOp) -> Value {
    let patch = FlagPatch::from_op(op);
    let mut body = serde_json::Map::new();
    if let Some(read) = patch.read {
        body.insert("isRead".to_string(), json!(read));
    }
    if let Some(flagged) = patch.flagged {
        body.insert(
            "flag".to_string(),
            json!({
                "flagStatus": if flagged { "flagged" } else { "notFlagged" }
            }),
        );
    }
    if let Some(categories) = patch.categories {
        body.insert("categories".to_string(), json!(categories));
    }
    Value::Object(body)
}

fn categories_from_flags(flags: &FlagSet) -> Vec<String> {
    let mut categories: Vec<String> = flags
        .iter()
        .filter_map(|flag| match super::flags::GraphFlag::parse(flag) {
            Some(super::flags::GraphFlag::Category(name)) => Some(name.to_string()),
            _ => None,
        })
        .collect();
    categories.sort();
    categories
}

/// The op's tokens Graph does not model, so `patch_for_flags` drops them:
/// neither a `graph_flag_field` alias nor a category token. Incremental category
/// ops never reach the wire (`flag_op_requires_category_rmw`), so a
/// `category:` token is only ever sent by `Set`, which expresses it. Sorted
/// and deduplicated for a deterministic report.
fn unsupported_flag_tokens(op: &FlagOp) -> Vec<String> {
    let sets: Vec<&FlagSet> = match op {
        FlagOp::Add(flags) | FlagOp::Remove(flags) | FlagOp::Set(flags) => vec![flags],
        FlagOp::Patch { add, remove } => vec![add, remove],
        _ => Vec::new(),
    };
    let mut tokens: Vec<String> = sets
        .into_iter()
        .flatten()
        .filter(|flag| super::flags::GraphFlag::parse(flag).is_none())
        .map(ToString::to_string)
        .collect();
    tokens.sort();
    tokens.dedup();
    tokens
}

/// A flag op that Graph cannot express as a PATCH: either it needs the
/// category read-modify-write Graph has no member operation for, or it
/// names only flags Graph does not model, leaving an empty body that
/// would 200 and be filed `Applied`.
fn flag_op_is_unexpressible(op: &FlagOp) -> bool {
    if flag_op_requires_category_rmw(op) {
        return true;
    }
    patch_for_flags(op)
        .as_object()
        .is_none_or(serde_json::Map::is_empty)
}

/// Reject a Patch that asks for contradictory state before it reaches the
/// provider. The same token is case-insensitive in every flag operation, and
/// Graph's two owned aliases (`\\Seen`/`read`, `\\Flagged`/`starred`) name
/// one field too, so those aliases are contradictions as well.
fn invalid_flag_op_error(op: &FlagOp) -> Option<bifrost_types::AccountError> {
    let FlagOp::Patch { add, remove } = op else {
        return flag_op_is_unexpressible(op)
            .then(|| unsupported_account_error(AccountOperation::UpdateFlags));
    };
    let overlaps = add.iter().any(|added| {
        remove
            .iter()
            .any(|removed| canonical_flag_name(added) == canonical_flag_name(removed))
    });
    if overlaps {
        Some(super::graph_error::invalid_account_error(
            AccountOperation::UpdateFlags,
            "FlagOp::Patch cannot add and remove the same flag",
        ))
    } else {
        flag_op_is_unexpressible(op)
            .then(|| unsupported_account_error(AccountOperation::UpdateFlags))
    }
}

fn canonical_flag_name(flag: &str) -> String {
    let normalized = flag.to_ascii_lowercase();
    match graph_flag_field(&normalized) {
        Some(GraphFlagField::Read) => super::flags::GraphFlag::Read.token(),
        Some(GraphFlagField::Flagged) => super::flags::GraphFlag::Flagged.token(),
        None => normalized,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GraphFlagField {
    Read,
    Flagged,
}

/// Project the shared vocabulary onto Graph's two scalar PATCH fields.
fn graph_flag_field(flag: &str) -> Option<GraphFlagField> {
    match super::flags::GraphFlag::parse(flag) {
        Some(super::flags::GraphFlag::Read) => Some(GraphFlagField::Read),
        Some(super::flags::GraphFlag::Flagged) => Some(GraphFlagField::Flagged),
        _ => None,
    }
}

fn flag_op_requires_category_rmw(op: &FlagOp) -> bool {
    let has_categories = |flags: &FlagSet| {
        flags.iter().any(|flag| {
            matches!(
                super::flags::GraphFlag::parse(flag),
                Some(super::flags::GraphFlag::Category(_))
            )
        })
    };
    match op {
        FlagOp::Add(flags) | FlagOp::Remove(flags) => has_categories(flags),
        FlagOp::Patch { add, remove } => has_categories(add) || has_categories(remove),
        _ => false,
    }
}

/// Decide the same logical target the REST and EWS bulk writers express.
pub(crate) fn graph_flag_target(
    target: &ObjectId,
    observed: &FlagSet,
    op: &FlagOp,
) -> bifrost_types::FlagTargetState {
    use bifrost_types::FlagTargetState;
    if super::pim::ews_read_folder(target).is_some() && flag_op_requires_category_rmw(op) {
        return FlagTargetState::Indeterminate;
    }
    let canonicalize = |flags: &FlagSet| -> Option<FlagSet> {
        flags
            .iter()
            .map(|flag| {
                let canonical = match graph_flag_field(flag) {
                    Some(GraphFlagField::Read) => super::flags::GraphFlag::Read.token(),
                    Some(GraphFlagField::Flagged) => super::flags::GraphFlag::Flagged.token(),
                    None if matches!(
                        super::flags::GraphFlag::parse(flag),
                        Some(super::flags::GraphFlag::Category(_))
                    ) =>
                    {
                        flag.to_string()
                    }
                    None => return None,
                };
                Some(canonical)
            })
            .collect()
    };
    let canonical = match op {
        FlagOp::Add(s) => canonicalize(s).map(FlagOp::Add),
        FlagOp::Remove(s) => canonicalize(s).map(FlagOp::Remove),
        FlagOp::Set(s) => canonicalize(s).map(FlagOp::Set),
        FlagOp::Patch { add, remove } => canonicalize(add)
            .zip(canonicalize(remove))
            .map(|(add, remove)| FlagOp::Patch { add, remove }),
        _ => None,
    };
    canonical.map_or(FlagTargetState::Indeterminate, |op| {
        bifrost_types::flag_target_state(observed, &op)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::PushMode;
    use crate::account::foreign::{encode_foreign, encode_message_id};
    use crate::client::GraphClient;
    use bifrost_types::{CursorScope, FolderId, ObjectType};

    fn target_set(flags: &[&str]) -> FlagSet {
        flags.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn graph_flag_target_canonicalizes_aliases() {
        for alias in ["read", "\\Seen"] {
            assert_eq!(
                graph_flag_target(
                    &ObjectId("m1".into()),
                    &target_set(&["\\seen"]),
                    &FlagOp::Add(target_set(&[alias]))
                ),
                bifrost_types::FlagTargetState::Satisfied
            );
        }
        for alias in ["starred", "flagged", "\\Flagged"] {
            assert_eq!(
                graph_flag_target(
                    &ObjectId("m1".into()),
                    &target_set(&["\\flagged"]),
                    &FlagOp::Add(target_set(&[alias]))
                ),
                bifrost_types::FlagTargetState::Satisfied
            );
        }
        // Category flag identity, including the prefix, compares case-insensitively.
        assert_eq!(
            graph_flag_target(
                &ObjectId("m1".into()),
                &target_set(&["category:work"]),
                &FlagOp::Add(target_set(&["category:Work"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
    }

    #[test]
    fn graph_flag_target_refuses_unmodeled_tokens() {
        for token in ["\\answered", "categories:Work"] {
            assert_eq!(
                graph_flag_target(
                    &ObjectId("m1".into()),
                    &target_set(&[]),
                    &FlagOp::Add(target_set(&[token]))
                ),
                bifrost_types::FlagTargetState::Indeterminate
            );
        }
        // A modeled token beside an unmodeled one does not make it decidable:
        // the write would silently drop the unmodeled half.
        assert_eq!(
            graph_flag_target(
                &ObjectId("m1".into()),
                &target_set(&["\\seen"]),
                &FlagOp::Add(target_set(&["\\Seen", "\\answered"]))
            ),
            bifrost_types::FlagTargetState::Indeterminate
        );
    }

    #[test]
    fn graph_flag_target_matches_public_bulk_flag_admission() {
        let id = super::super::foreign::encode_public_item_id(&FolderId("folder".into()), "item");
        assert_eq!(
            graph_flag_target(
                &id,
                &target_set(&[]),
                &FlagOp::Remove(target_set(&["read"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
        assert_eq!(
            graph_flag_target(
                &id,
                &target_set(&[]),
                &FlagOp::Remove(target_set(&["flagged"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
        assert_eq!(
            graph_flag_target(
                &id,
                &target_set(&["category:Work"]),
                &FlagOp::Add(target_set(&["category:Work"]))
            ),
            bifrost_types::FlagTargetState::Indeterminate
        );
    }

    #[tokio::test]
    async fn public_folder_flag_write_requires_routing_even_with_a_cached_etag() {
        let account = shared_account();
        let public = crate::account::foreign::encode_public_item_id(
            &FolderId("AAMkPF=".to_string()),
            "AAMkItem=",
        );
        {
            let mut cache = account.etag_index.lock();
            cache.insert(
                public.0.clone(),
                GraphETag::from_odata_annotation("W/\"pub\""),
            );
            cache.insert("m2".into(), GraphETag::from_odata_annotation("W/\"m2\""));
        }
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 200, "body": {"id": "m2"}}]}),
            )]);
        let events = bulk_set_flags_stream(
            account.clone(),
            Box::pin(futures::stream::iter([
                public.clone(),
                ObjectId("m2".into()),
            ])),
            FlagOp::Add(FlagSet::from(["\\seen".into()])),
        )
        .collect::<Vec<_>>()
        .await;
        let events = merged_batches(events);
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Failed(failure),
            ItemOutcome::Succeeded(success),
        ] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        assert_eq!(failure.item.0, public.0);
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(success.item.0, "m2");
        let requests = account.mailboxes.primary().take_rest_requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        let subrequests = requests[0].body.as_ref().unwrap()["requests"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(subrequests.len(), 1, "the public id must not reach $batch");
    }

    #[tokio::test]
    async fn public_folder_destroy_without_routing_fails() {
        let account = shared_account();
        let public = crate::account::foreign::encode_public_item_id(
            &FolderId("AAMkPF=".to_string()),
            "AAMkItem=",
        );
        account.mailboxes.primary().script_rest([]);
        let events = bulk_destroy_stream(
            account.clone(),
            Box::pin(futures::stream::iter([public.clone()])),
        )
        .collect::<Vec<_>>()
        .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
            panic!("{batch:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert!(account.mailboxes.primary().take_rest_requests().is_empty());
    }

    #[tokio::test]
    async fn move_into_a_discovered_public_folder_is_refused_before_any_request() {
        let account = shared_account();
        account
            .seed_public_folder_for_tests(
                FolderId("AAMkPF=".to_string()),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".to_string(),
                    public_folder_mailbox: Some("pf@contoso.com".to_string()),
                },
            )
            .await;
        account.mailboxes.primary().script_rest([]);
        let events = bulk_move_stream(
            account.clone(),
            Box::pin(futures::stream::iter([ObjectId("m1".into())])),
            MembershipScope::Folder(FolderId("AAMkPF=".to_string())),
        )
        .collect::<Vec<_>>()
        .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
            panic!("{batch:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::BulkMove)
        );
        assert!(account.mailboxes.primary().take_rest_requests().is_empty());
    }

    /// A legacy bare public destination that discovery never saw must not
    /// reach the REST move, whose item-not-found would report the message
    /// vanished. Graph cannot resolve it as a mailbox folder, so the move
    /// fails unsent and only the destination proof touches the wire.
    #[tokio::test]
    async fn unresolvable_bare_move_destination_fails_before_the_move() {
        let account = shared_account();
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::NOT_FOUND,
                json!({"error": {"code": "ErrorItemNotFound", "message": "gone"}}),
            )]);
        let events = bulk_move_stream(
            account.clone(),
            Box::pin(futures::stream::iter([ObjectId("m1".into())])),
            MembershipScope::Folder(FolderId("AQEuLegacyPF=".to_string())),
        )
        .collect::<Vec<_>>()
        .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
            panic!("{batch:?}");
        };
        assert_eq!(
            failure.error.scope(),
            Some(&ErrorScope::Mailbox {
                id: "AQEuLegacyPF=".to_string().into()
            })
        );
        let requests = account.mailboxes.primary().take_rest_requests();
        let [probe] = requests.as_slice() else {
            panic!("{requests:?}");
        };
        assert!(probe.url.contains("/mailFolders/"), "{}", probe.url);
    }

    /// The move names the folder the proof observed, not the caller spelling.
    #[tokio::test]
    async fn admitted_move_sends_the_resolved_destination_id() {
        let account = shared_account();
        account.mailboxes.primary().script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "AAMkArchive"}),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "m1", "@odata.etag": "v1"}),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 201, "body": {"id": "m2"}}]}),
            ),
        ]);
        let events = bulk_move_stream(
            account.clone(),
            Box::pin(futures::stream::iter([ObjectId("m1".into())])),
            MembershipScope::Folder(FolderId("archive".to_string())),
        )
        .collect::<Vec<_>>()
        .await;
        let requests = account.mailboxes.primary().take_rest_requests();
        let batch = requests.last().unwrap_or_else(|| panic!("{events:?}"));
        let body = batch.body.as_ref().expect("batch body");
        assert_eq!(
            body["requests"][0]["body"]["destinationId"], "AAMkArchive",
            "{events:?}"
        );
    }

    #[tokio::test]
    async fn bulk_move_404_checks_the_source_before_skipping() {
        use crate::client::ScriptedRestResponse;
        use reqwest::StatusCode;

        for source_missing in [false, true] {
            let account = shared_account();
            let client = account.mailboxes.primary();
            let missing = json!({"error": {"code": "ErrorItemNotFound"}});
            client.script_rest([
                ScriptedRestResponse::json(StatusCode::OK, json!({"id": "archive"})),
                ScriptedRestResponse::json(
                    StatusCode::OK,
                    json!({"id": "m1", "@odata.etag": "v1"}),
                ),
                ScriptedRestResponse::json(
                    StatusCode::OK,
                    json!({"responses": [{"id": "0", "status": 404, "body": missing.clone()}]}),
                ),
                if source_missing {
                    ScriptedRestResponse::json(StatusCode::NOT_FOUND, missing)
                } else {
                    ScriptedRestResponse::json(StatusCode::OK, json!({"id": "m1"}))
                },
            ]);
            let events = bulk_move_stream(
                account.clone(),
                Box::pin(futures::stream::iter([ObjectId("m1".into())])),
                MembershipScope::Folder(FolderId("archive".into())),
            )
            .collect::<Vec<_>>()
            .await;
            let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                panic!("{events:?}");
            };
            if source_missing {
                assert!(matches!(&batch.items[..], [ItemOutcome::Succeeded(success)]
                    if matches!(success.output, MutationSuccess::Skipped)));
            } else {
                assert!(matches!(&batch.items[..], [ItemOutcome::Failed(_)]));
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 4);
            assert!(requests[3].url.contains("/messages/m1?"));
        }
    }

    #[tokio::test]
    async fn tagged_move_destination_without_routing_fails_before_rest() {
        let account = shared_account();
        account.mailboxes.primary().script_rest([]);
        let folder = super::super::foreign::public_folder_id("AAMkPF=");
        let events = bulk_move_stream(
            account.clone(),
            Box::pin(futures::stream::iter([ObjectId("m1".into())])),
            MembershipScope::Folder(folder.clone()),
        )
        .collect::<Vec<_>>()
        .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
            panic!("{batch:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(
            failure.error.scope(),
            Some(&ErrorScope::Mailbox {
                id: folder.0.into()
            })
        );
        assert!(account.mailboxes.primary().take_rest_requests().is_empty());
    }

    #[tokio::test]
    async fn unadvertised_version_door_refuses_only_guarded_targets() {
        let mut account = shared_account();
        account.capabilities.mutation.concurrency =
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::NONE,
            );
        account.etag_index.lock().insert(
            "m2".into(),
            GraphETag::from_odata_annotation("W/\"observed\""),
        );
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 200, "body": {"id": "m2"}}]}),
            )]);
        let events = bulk_set_flags_if_version_stream(
            account.clone(),
            Box::pin(futures::stream::iter([
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m1".into()),
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Email,
                        "W/\"caller\"",
                    )),
                },
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m2".into()),
                    expected_version: None,
                },
            ])),
            FlagOp::Add(FlagSet::from(["\\seen".into()])),
        )
        .collect::<Vec<_>>()
        .await;
        let [
            SyncEvent::Batch(refused),
            SyncEvent::Batch(applied),
            SyncEvent::Done(None),
        ] = events.as_slice()
        else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(failure)] = refused.items.as_slice() else {
            panic!("{refused:?}");
        };
        assert_eq!(failure.item.0, "m1");
        assert_eq!(
            failure.error.provider(),
            Some(bifrost_types::Provider::Microsoft)
        );
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::UpdateFlags)
        );
        let [ItemOutcome::Succeeded(success)] = applied.items.as_slice() else {
            panic!("{applied:?}");
        };
        assert_eq!(success.item.0, "m2");
        let requests = account.mailboxes.primary().take_rest_requests();
        assert_eq!(
            requests.len(),
            1,
            "only the unguarded sibling reaches transport"
        );
        assert_eq!(
            requests[0].body.as_ref().unwrap()["requests"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(
            requests[0].body.as_ref().unwrap()["requests"][0]["url"]
                .as_str()
                .unwrap()
                .contains("m2")
        );
    }

    #[tokio::test]
    async fn caller_etag_bypasses_newer_cache_and_reports_conflict_without_get() {
        let account = shared_account();
        account
            .etag_index
            .lock()
            .insert("m1".into(), GraphETag::from_odata_annotation("W/\"new\""));
        account.mailboxes.primary().script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({"responses": [
                {"id": "0", "status": 412, "body": {"error": {"code": "ErrorIrresolvableConflict", "message": "stale"}}},
                {"id": "1", "status": 200, "body": {"id": "m2"}}
            ]}),
        )]);
        let events = bulk_set_flags_if_version_stream(
            account.clone(),
            Box::pin(futures::stream::iter([
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m1".into()),
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Email,
                        "W/\"old\"",
                    )),
                },
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m2".into()),
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Email,
                        "W/\"current\"",
                    )),
                },
            ])),
            FlagOp::Add(FlagSet::from(["\\seen".into()])),
        )
        .collect::<Vec<_>>()
        .await;
        let events = merged_batches(events);
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        let [
            ItemOutcome::Failed(failure),
            ItemOutcome::Succeeded(success),
        ] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(success.item.0, "m2");
        let requests = account.mailboxes.primary().take_rest_requests();
        assert_eq!(
            requests.len(),
            1,
            "caller ETags share one envelope and must not trigger refresh GETs"
        );
        assert_eq!(
            requests[0].body.as_ref().unwrap()["requests"][0]["headers"]["If-Match"],
            "W/\"old\""
        );
        assert_eq!(
            requests[0].body.as_ref().unwrap()["requests"][1]["headers"]["If-Match"],
            "W/\"current\""
        );
    }

    #[tokio::test]
    async fn repeated_targets_keep_distinct_guards_and_absent_versions_use_cache() {
        let account = shared_account();
        account.etag_index.lock().insert(
            "m2".into(),
            GraphETag::from_odata_annotation("W/\"cached\""),
        );
        account.mailboxes.primary().script_rest([
            crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({
                "responses": [{"id": "0", "status": 200, "body": {"id": "m1"}}]
            })),
            crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({
                "responses": [
                    {"id": "0", "status": 412, "body": {"error": {"code": "ErrorIrresolvableConflict", "message": "stale"}}},
                    {"id": "1", "status": 200, "body": {"id": "m2"}}
                ]
            })),
        ]);
        let events = bulk_set_flags_if_version_stream(
            account.clone(),
            Box::pin(futures::stream::iter([
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m1".into()),
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Email,
                        "W/\"first\"",
                    )),
                },
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m1".into()),
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Email,
                        "W/\"second\"",
                    )),
                },
                bifrost_types::MailMutationTarget {
                    id: ObjectId("m2".into()),
                    expected_version: None,
                },
            ])),
            FlagOp::Add(FlagSet::from(["\\seen".into()])),
        )
        .collect::<Vec<_>>()
        .await;
        let [
            SyncEvent::Batch(first),
            SyncEvent::Batch(second),
            SyncEvent::Done(None),
        ] = events.as_slice()
        else {
            panic!("{events:?}");
        };
        assert!(matches!(
            first.items.as_slice(),
            [ItemOutcome::Succeeded(_)]
        ));
        let [ItemOutcome::Failed(conflict), ItemOutcome::Succeeded(_)] = second.items.as_slice()
        else {
            panic!("{second:?}");
        };
        assert_eq!(
            *conflict.error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        let calls = account.mailboxes.primary().take_rest_requests();
        assert_eq!(
            calls.len(),
            2,
            "absent versions retain the cached guard without GETs"
        );
        assert_eq!(
            calls[0].body.as_ref().unwrap()["requests"][0]["headers"]["If-Match"],
            "W/\"first\""
        );
        assert_eq!(
            calls[1].body.as_ref().unwrap()["requests"][0]["headers"]["If-Match"],
            "W/\"second\""
        );
        assert_eq!(
            calls[1].body.as_ref().unwrap()["requests"][1]["headers"]["If-Match"],
            "W/\"cached\""
        );
    }

    #[tokio::test]
    async fn action_versions_are_refused_before_io() {
        let account = std::sync::Arc::new(shared_account());
        let target = || -> AccountStream<bifrost_types::MailMutationTarget> {
            Box::pin(futures::stream::iter([bifrost_types::MailMutationTarget {
                id: ObjectId("m1".into()),
                expected_version: Some(bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::Graph,
                    bifrost_types::ObjectType::Email,
                    "W/\"old\"",
                )),
            }]))
        };
        let streams = [
            bifrost_types::Account::bulk_move_if_version(
                std::sync::Arc::clone(&account),
                target(),
                bifrost_types::BulkStop::default(),
                MembershipScope::Mailbox(bifrost_types::MailboxId("archive".into())),
            ),
            bifrost_types::Account::bulk_destroy_if_version(
                std::sync::Arc::clone(&account),
                target(),
                bifrost_types::BulkStop::default(),
            ),
        ];
        for (stream, operation) in streams
            .into_iter()
            .zip([AccountOperation::BulkMove, AccountOperation::BulkDestroy])
        {
            let events = stream.collect::<Vec<_>>().await;
            let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                panic!("{events:?}");
            };
            let [bifrost_types::BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))] =
                batch.items.as_slice()
            else {
                panic!("{batch:?}");
            };
            assert_eq!(
                *failure.error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(operation)
            );
        }
        assert!(account.mailboxes.primary().take_rest_requests().is_empty());
    }

    #[tokio::test]
    async fn delta_and_refresh_produce_identical_if_match_bytes() {
        use crate::client::ScriptedRestResponse;
        use futures::StreamExt;
        use serde_json::json;
        let client = GraphClient::new("token");
        client.script_rest([
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id": "m1", "changeKey": "CK1"}],
                    "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta"
                }),
            ),
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "m1", "@odata.etag": "W/\"CK1\""}),
            ),
        ]);
        let account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".into()),
            ty: ObjectType::Email,
        };
        let payload = super::super::cursor::GraphCursorPayload::new(
            super::super::cursor::kind_for_scope(&scope).expect("kind"),
            &crate::origin::AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        let cursor = super::super::cursor::encode_cursor(scope, payload).expect("cursor");
        let events: Vec<_> = super::super::changes::changes_stream(account.clone(), cursor)
            .collect()
            .await;
        assert!(
            events
                .iter()
                .any(|event| matches!(event, bifrost_types::SyncEvent::Batch(_)))
        );
        let id = ObjectId("m1".into());
        let cached = account.etag_index.lock().get(&id.0).expect("delta etag");
        let kind = MutationKind::SetFlags(FlagOp::Set(FlagSet::new()));
        let before = request_for_mutation(
            &account,
            &id,
            &kind,
            &HashMap::from([(id.0.clone(), cached)]),
        )
        .expect("route")
        .expect("request");
        account.etag_index.lock().remove(&id.0);
        let refreshed = HashMap::from([(
            id.0.clone(),
            refresh_etag(&account, &id, &kind)
                .await
                .expect("the refresh reads the etag"),
        )]);
        let after = request_for_mutation(&account, &id, &kind, &refreshed)
            .expect("route")
            .expect("request");
        let before = before.headers.expect("headers");
        let after = after.headers.expect("headers");
        assert_eq!(before["If-Match"].as_bytes(), b"W/\"CK1\"");
        assert_eq!(before["If-Match"].as_bytes(), after["If-Match"].as_bytes());
    }

    fn shared_account() -> GraphAccount {
        GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        )
    }

    fn foreign_message_id(mailbox: &str, folder: &str, native: &str) -> ObjectId {
        let scope = CursorScope::FolderType {
            folder: encode_foreign(mailbox, folder),
            ty: ObjectType::Email,
        };
        encode_message_id(&scope, native)
    }

    fn etag_map(id: &ObjectId) -> HashMap<String, GraphETag> {
        let mut etags = HashMap::new();
        etags.insert(id.0.clone(), GraphETag::from_change_key("CK1"));
        etags
    }

    fn ok_response(id: &str) -> crate::types::BatchResponseItem {
        crate::types::BatchResponseItem {
            id: id.to_string(),
            status: 200,
            headers: None,
            body: None,
            received: tokio::time::Instant::now(),
        }
    }

    fn outcome_item(outcome: &ItemOutcome<MutationSuccess>) -> String {
        match outcome {
            ItemOutcome::Succeeded(success) => success.item.0.clone(),
            ItemOutcome::Failed(failure) => failure.item.0.clone(),
            ItemOutcome::Uncertain(uncertain) => uncertain.item.0.clone(),
        }
    }

    /// A `$batch` response that omits a `move` subresponse is NOT proof
    /// the move was skipped - a move that committed and then lost its
    /// subresponse is byte-identical on the wire. The id belongs on the
    /// uncertain lane so the engine reads it back; the terminal
    /// `Failed(ContractViolation)` this replaced made the engine record
    /// `failed_terminal` with no read-back at all, so a landed move was
    /// reported to the consumer as permanently lost.
    #[test]
    fn an_unanswered_move_lands_on_the_uncertain_lane_for_readback() {
        let request_ids = vec![ObjectId("m0".to_string()), ObjectId("m1".to_string())];
        let mut outcomes = Vec::new();
        reconcile_mutation_responses(
            &request_ids,
            resolve_batch_responses(&request_ids, vec![ok_response("0")]),
            &MutationKind::Move(MembershipScope::Folder(FolderId("archive".to_string()))),
            &mut outcomes,
            &|_| None,
            &[],
            &HashSet::new(),
        );

        assert_eq!(outcomes.len(), 2);
        let ItemOutcome::Uncertain(uncertain) = &outcomes[1] else {
            panic!("expected uncertain, got {:?}", outcomes[1]);
        };
        assert_eq!(uncertain.item.0, "m1");
        assert!(matches!(
            uncertain.error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        ));
        // Non-idempotent: probe the target rather than replaying the move.
        assert!(uncertain.error.recovery().requires_reconciliation());
        assert!(!uncertain.error.recovery().is_terminal());
    }

    /// A guarded absolute flag write must read back before reassertion.
    /// Its missing response still rides the uncertain lane,
    /// because the engine's read-back guard is what turns "may have
    /// landed" into a fact for either shape.
    #[test]
    fn an_unanswered_conditional_flag_write_is_uncertain_and_reconcilable() {
        let request_ids = vec![ObjectId("m0".to_string())];
        let mut outcomes = Vec::new();
        reconcile_mutation_responses(
            &request_ids,
            Vec::new(),
            &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
            &mut outcomes,
            &|_| None,
            &[false],
            &HashSet::new(),
        );

        let ItemOutcome::Uncertain(uncertain) = &outcomes[0] else {
            panic!("expected uncertain, got {:?}", outcomes[0]);
        };
        assert!(
            matches!(uncertain.error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget])
        );
    }

    /// A response id outside the submitted range, unparsable, or repeated
    /// is discarded rather than answered. Accepting one would put an id
    /// the caller never submitted on a lane (or two outcomes on one id)
    /// while the real id stays unanswered.
    #[test]
    fn invalid_and_duplicate_mutation_response_ids_are_discarded() {
        let request_ids = vec![ObjectId("m0".to_string())];
        let mut outcomes = Vec::new();
        reconcile_mutation_responses(
            &request_ids,
            resolve_batch_responses(
                &request_ids,
                vec![
                    ok_response("0"),
                    ok_response("0"),
                    ok_response("9"),
                    ok_response("nope"),
                ],
            ),
            &MutationKind::Destroy,
            &mut outcomes,
            &|_| None,
            &[],
            &HashSet::new(),
        );

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcome_item(&outcomes[0]), "m0");
        assert!(matches!(outcomes[0], ItemOutcome::Succeeded(_)));
    }

    #[test]
    fn vanished_flags_and_move_subjects_skip_but_missing_destinations_fail() {
        for (kind, body, absent_sources, skipped) in [
            (
                MutationKind::SetFlags(FlagOp::Set(FlagSet::new())),
                None,
                HashSet::new(),
                true,
            ),
            (
                MutationKind::Move(MembershipScope::Mailbox(bifrost_types::MailboxId(
                    "folder".into(),
                ))),
                Some(json!({"error": {"code": "ErrorItemNotFound"}})),
                HashSet::from([0]),
                true,
            ),
            (
                MutationKind::Move(MembershipScope::Mailbox(bifrost_types::MailboxId(
                    "folder".into(),
                ))),
                Some(json!({"error": {"code": "ErrorItemNotFound"}})),
                HashSet::new(),
                false,
            ),
            (
                MutationKind::Move(MembershipScope::Mailbox(bifrost_types::MailboxId(
                    "folder".into(),
                ))),
                Some(json!({"error": {"code": "ErrorFolderNotFound"}})),
                HashSet::new(),
                false,
            ),
            (
                MutationKind::Move(MembershipScope::Mailbox(bifrost_types::MailboxId(
                    "folder".into(),
                ))),
                None,
                HashSet::new(),
                false,
            ),
        ] {
            let ids = [ObjectId("message".into())];
            let mut outcomes = Vec::new();
            reconcile_mutation_responses(
                &ids,
                vec![(
                    0,
                    crate::types::BatchResponseItem {
                        id: "0".into(),
                        status: 404,
                        headers: None,
                        body,
                        received: tokio::time::Instant::now(),
                    },
                )],
                &kind,
                &mut outcomes,
                &|_| None,
                &[false],
                &absent_sources,
            );
            assert_eq!(outcomes.len(), 1);
            if skipped {
                assert!(matches!(&outcomes[0], ItemOutcome::Succeeded(success)
                    if matches!(success.output, MutationSuccess::Skipped)));
            } else {
                assert!(matches!(&outcomes[0], ItemOutcome::Failed(_)));
            }
        }
    }

    #[tokio::test]
    async fn mutation_responses_refresh_or_evict_consumed_etags() {
        let account = shared_account();
        account
            .etag_index
            .lock()
            .insert("m0".to_string(), GraphETag::from_odata_annotation("old"));
        let responses = vec![crate::types::BatchResponseItem {
            id: "0".to_string(),
            status: 200,
            headers: Some(HashMap::from([("ETag".to_string(), "new".to_string())])),
            body: None,
            received: tokio::time::Instant::now(),
        }];
        let ids = [ObjectId("m0".to_string())];
        update_etag_cache_from_responses(
            &account,
            &ids,
            &resolve_batch_responses(&ids, responses),
            &MutationKind::SetFlags(FlagOp::Set(FlagSet::new())),
        );
        assert_eq!(account.etag_index.lock().get("m0").as_deref(), Some("new"));

        let conflict = vec![crate::types::BatchResponseItem {
            id: "0".to_string(),
            status: 412,
            headers: None,
            body: None,
            received: tokio::time::Instant::now(),
        }];
        update_etag_cache_from_responses(
            &account,
            &ids,
            &resolve_batch_responses(&ids, conflict),
            &MutationKind::SetFlags(FlagOp::Set(FlagSet::new())),
        );
        assert_eq!(account.etag_index.lock().get("m0"), None);
    }

    #[tokio::test]
    async fn a_destroy_404_evicts_the_cached_etag_for_the_skipped_item() {
        let account = shared_account();
        account
            .etag_index
            .lock()
            .insert("m0".to_string(), GraphETag::from_odata_annotation("old"));
        let ids = [ObjectId("m0".to_string())];
        let responses = vec![crate::types::BatchResponseItem {
            id: "0".to_string(),
            status: 404,
            headers: None,
            body: None,
            received: tokio::time::Instant::now(),
        }];

        update_etag_cache_from_responses(
            &account,
            &ids,
            &resolve_batch_responses(&ids, responses),
            &MutationKind::Destroy,
        );

        assert_eq!(account.etag_index.lock().get("m0"), None);
    }

    /// A malformed `$batch` answering one request twice - a `412`
    /// concurrency conflict followed by a duplicate `200` - must not leave
    /// the etag cache and the outcome lanes disagreeing. The outcome
    /// projection has always taken the FIRST response, so the cache must
    /// too: installing the second response's etag would hand the retry a
    /// version the caller was simultaneously told was stale.
    #[tokio::test]
    async fn a_duplicate_success_after_a_conflict_cannot_reinstall_an_etag() {
        let account = shared_account();
        account
            .etag_index
            .lock()
            .insert("m0".to_string(), GraphETag::from_odata_annotation("old"));
        let ids = [ObjectId("m0".to_string())];
        let resolved = resolve_batch_responses(
            &ids,
            vec![
                crate::types::BatchResponseItem {
                    id: "0".to_string(),
                    status: 412,
                    headers: None,
                    body: None,
                    received: tokio::time::Instant::now(),
                },
                crate::types::BatchResponseItem {
                    id: "0".to_string(),
                    status: 200,
                    headers: Some(HashMap::from([("ETag".to_string(), "new".to_string())])),
                    body: None,
                    received: tokio::time::Instant::now(),
                },
            ],
        );
        let kind = MutationKind::SetFlags(FlagOp::Set(FlagSet::new()));
        update_etag_cache_from_responses(&account, &ids, &resolved, &kind);
        let mut outcomes = Vec::new();
        reconcile_mutation_responses(
            &ids,
            resolved,
            &kind,
            &mut outcomes,
            &|_| None,
            &vec![true; ids.len()],
            &HashSet::new(),
        );

        assert_eq!(
            account.etag_index.lock().get("m0"),
            None,
            "the conflict evicted the etag and the duplicate did not reinstall it"
        );
        assert_eq!(outcomes.len(), 1, "one outcome per submitted id");
        assert!(
            matches!(outcomes[0], ItemOutcome::Failed(_)),
            "the accepted outcome is the 412 conflict, got {:?}",
            outcomes[0]
        );
    }

    #[test]
    fn foreign_flag_mutation_routes_to_owner_with_native_id() {
        let account = shared_account();
        let id = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        let etags = etag_map(&id);
        let request = request_for_mutation(
            &account,
            &id,
            &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
            &etags,
        )
        .expect("builds")
        .expect("some request");
        assert_eq!(request.url, "/users/shared%40contoso.com/messages/AAMkmsg");
        assert!(!request.url.contains('\u{1f}'), "{}", request.url);
    }

    #[test]
    fn primary_flag_mutation_stays_on_me() {
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        let etags = etag_map(&id);
        let request = request_for_mutation(
            &account,
            &id,
            &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
            &etags,
        )
        .expect("builds")
        .expect("some request");
        assert_eq!(request.url, "/me/messages/AAMkmsg");
    }

    #[test]
    fn foreign_destroy_routes_to_owner() {
        let account = shared_account();
        let id = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        let request = request_for_mutation(&account, &id, &MutationKind::Destroy, &HashMap::new())
            .expect("builds")
            .expect("some request");
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url,
            "/users/shared%40contoso.com/messages/AAMkmsg/permanentDelete"
        );
        assert!(request.body.is_none());
    }

    #[test]
    fn bulk_move_routes_to_owner_with_native_destination_folder() {
        let account = shared_account();
        let id = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        let etags = etag_map(&id);
        // The destination folder belongs to the same shared mailbox.
        let destination = MembershipScope::Folder(encode_foreign("shared@contoso.com", "AAMkdest"));
        let request = request_for_mutation(&account, &id, &MutationKind::Move(destination), &etags)
            .expect("builds")
            .expect("some request");
        assert_eq!(
            request.url,
            "/users/shared%40contoso.com/messages/AAMkmsg/move"
        );
        // The move body's destinationId is the native folder id, not the
        // `\u{1f}`-encoded FolderId.
        assert_eq!(request.body, Some(json!({ "destinationId": "AAMkdest" })));
    }

    #[test]
    fn cross_mailbox_move_fails_cleanly() {
        let account = shared_account();
        // Source message in the shared mailbox, destination in the primary
        // mailbox: not expressible against one endpoint -> None (the caller
        // turns this into a Request(Malformed) failure).
        let id = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        let etags = etag_map(&id);
        let primary_dest = MembershipScope::Folder(FolderId("inbox".to_string()));
        assert!(
            request_for_mutation(&account, &id, &MutationKind::Move(primary_dest), &etags)
                .expect("builds")
                .is_none()
        );

        // The mirror: a primary source moving into a shared-mailbox folder
        // is equally inexpressible.
        let primary_id = ObjectId("AAMkmsg".to_string());
        let primary_etags = etag_map(&primary_id);
        let foreign_dest =
            MembershipScope::Folder(encode_foreign("shared@contoso.com", "AAMkdest"));
        assert!(
            request_for_mutation(
                &account,
                &primary_id,
                &MutationKind::Move(foreign_dest),
                &primary_etags,
            )
            .expect("builds")
            .is_none()
        );
    }

    /// A stale shared-mailbox id has no endpoint, and `Destroy` is the kind
    /// that reaches `request_for_mutation` with it: `SetFlags` / `Move` are
    /// filtered out earlier by the etag preflight, which already files them
    /// per item, while `Destroy` needs no etag at all. Propagating the
    /// routing error - what this path used to do - left every valid sibling
    /// of the chunk with no outcome in any lane, and the terminal
    /// `Request(Malformed)` it raised named the request rather than the id,
    /// so the engine's mutation pipeline could not sweep the unseen ids for
    /// read-back either.
    ///
    /// Wholly unroutable, hence hermetic: no chunk reaches `$batch`.
    #[tokio::test]
    async fn a_stale_destroy_chunk_answers_every_id_instead_of_aborting() {
        let account = shared_account();
        let ids = [
            foreign_message_id("gone@contoso.com", "AAMkfolder", "AAMkone"),
            foreign_message_id("gone@contoso.com", "AAMkfolder", "AAMktwo"),
        ];
        let events = submit_batch(&account, &ids, &MutationKind::Destroy)
            .await
            .expect("a stale id is a per-item failure, not a chunk failure");
        let [SyncEvent::Batch(batch)] = events.as_slice() else {
            panic!("expected exactly one Batch event, got {events:?}");
        };
        assert_eq!(batch.items.len(), 2);
        for (item, id) in batch.items.iter().zip(ids.iter()) {
            let ItemOutcome::Failed(failure) = item else {
                panic!("expected a failed outcome, got {item:?}");
            };
            assert_eq!(failure.item.0, id.0);
            assert!(matches!(
                failure.error.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ));
            assert_eq!(
                failure.error.scope(),
                Some(&ErrorScope::Message {
                    id: (id.0.clone()).into()
                })
            );
        }
    }

    /// The other half of the same rule: the routing decision is per id, so
    /// a live sibling of a stale id still builds its request. The `$batch`
    /// round trip that request then makes is exercised through the
    /// `GraphClient` REST seam by the wire-level batch tests.
    #[test]
    fn a_stale_id_rejects_while_its_live_sibling_still_builds() {
        let account = shared_account();
        let stale = foreign_message_id("gone@contoso.com", "AAMkfolder", "AAMkmsg");
        let live = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        assert!(
            request_for_mutation(&account, &stale, &MutationKind::Destroy, &HashMap::new())
                .is_err()
        );
        let request =
            request_for_mutation(&account, &live, &MutationKind::Destroy, &HashMap::new())
                .expect("the configured mailbox still routes")
                .expect("some request");
        assert_eq!(
            request.url,
            "/users/shared%40contoso.com/messages/AAMkmsg/permanentDelete"
        );
    }

    #[test]
    fn batch_ids_are_assigned_in_order() {
        let mut requests = vec![
            BatchRequestItem {
                id: String::new(),
                method: "DELETE".to_string(),
                url: "/me/messages/a".to_string(),
                body: None,
                headers: None,
            },
            BatchRequestItem {
                id: String::new(),
                method: "DELETE".to_string(),
                url: "/me/messages/b".to_string(),
                body: None,
                headers: None,
            },
        ];
        assign_batch_ids(&mut requests);
        assert_eq!(requests[0].id, "0");
        assert_eq!(requests[1].id, "1");
    }

    fn flag_set(items: &[&str]) -> FlagSet {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn set_clears_unflagged_owned_fields() {
        // `Set` with only a category present must still authoritatively
        // clear isRead and the flag: a previously-read/flagged message
        // becomes unread/unflagged. (Full-replace semantics.)
        let body = patch_for_flags(&FlagOp::Set(flag_set(&["category:Work"])));
        assert_eq!(body.get("isRead"), Some(&json!(false)));
        assert_eq!(
            body.get("flag"),
            Some(&json!({ "flagStatus": "notFlagged" }))
        );
        assert_eq!(body.get("categories"), Some(&json!(["Work"])));
    }

    #[test]
    fn set_empty_clears_all_owned_fields() {
        let body = patch_for_flags(&FlagOp::Set(FlagSet::new()));
        assert_eq!(body.get("isRead"), Some(&json!(false)));
        assert_eq!(
            body.get("flag"),
            Some(&json!({ "flagStatus": "notFlagged" }))
        );
        assert_eq!(body.get("categories"), Some(&json!([] as [&str; 0])));
    }

    #[test]
    fn set_with_read_and_flagged_writes_true() {
        let body = patch_for_flags(&FlagOp::Set(flag_set(&["\\Seen", "\\Flagged"])));
        assert_eq!(body.get("isRead"), Some(&json!(true)));
        assert_eq!(body.get("flag"), Some(&json!({ "flagStatus": "flagged" })));
    }

    #[test]
    fn add_does_not_clear_absent_fields() {
        // `Add` is incremental: only the present flag is written, others
        // are untouched.
        let body = patch_for_flags(&FlagOp::Add(flag_set(&["\\Seen"])));
        assert_eq!(body.get("isRead"), Some(&json!(true)));
        assert!(body.get("flag").is_none());
        assert!(body.get("categories").is_none());
    }

    #[test]
    fn remove_clears_the_named_fields() {
        let body = patch_for_flags(&FlagOp::Remove(flag_set(&["\\Seen", "starred"])));
        assert_eq!(body.get("isRead"), Some(&json!(false)));
        assert_eq!(
            body.get("flag"),
            Some(&json!({ "flagStatus": "notFlagged" }))
        );
    }

    #[test]
    fn patch_rejects_a_contested_flag_before_building_a_body() {
        let op = FlagOp::Patch {
            add: flag_set(&["\\Seen", "\\Flagged"]),
            remove: flag_set(&["\\Seen"]),
        };
        let error = invalid_flag_op_error(&op).expect("contested Patch is invalid");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(
            invalid_flag_op_error(&FlagOp::Patch {
                add: flag_set(&["read"]),
                remove: flag_set(&["\\Seen"]),
            })
            .is_some()
        );
    }

    #[test]
    fn every_graph_field_alias_is_a_patch_contradiction() {
        for aliases in [
            &["\\Seen", "read"][..],
            &["\\Flagged", "flagged", "starred"][..],
        ] {
            for added in aliases {
                for removed in aliases {
                    assert!(
                        invalid_flag_op_error(&FlagOp::Patch {
                            add: flag_set(&[added]),
                            remove: flag_set(&[removed]),
                        })
                        .is_some(),
                        "{added} and {removed} project to one Graph field"
                    );
                }
            }
        }
    }

    #[test]
    fn set_sorts_categories_for_a_deterministic_body() {
        let body = patch_for_flags(&FlagOp::Set(flag_set(&[
            "category:Zeta",
            "category:alpha",
            "category:Mid",
        ])));
        // Byte order, not locale order - the point is only that the same
        // input set always produces the same JSON.
        assert_eq!(
            body.get("categories"),
            Some(&json!(["Mid", "Zeta", "alpha"]))
        );
    }

    #[test]
    fn category_flag_identity_survives_deduplication_in_either_order() {
        for tokens in [
            ["category:Work", "Category:Work"],
            ["Category:Work", "category:Work"],
        ] {
            let flags = flag_set(&tokens);
            assert_eq!(flags.len(), 1);
            let op = FlagOp::Set(flags);
            assert!(unsupported_flag_tokens(&op).is_empty());
            assert_eq!(patch_for_flags(&op)["categories"], json!(["Work"]));
            assert_eq!(
                graph_flag_target(&ObjectId("m1".into()), &flag_set(&["category:work"]), &op),
                bifrost_types::FlagTargetState::Satisfied
            );
            assert!(flag_op_requires_category_rmw(&FlagOp::Add(flag_set(
                &tokens
            ))));
        }
    }

    #[test]
    fn flag_names_are_matched_case_insensitively() {
        for token in ["\\seen", "\\SEEN", "Read", "read"] {
            let body = patch_for_flags(&FlagOp::Add(flag_set(&[token])));
            assert_eq!(
                body.get("isRead"),
                Some(&json!(true)),
                "token {token} did not set isRead"
            );
        }
        for token in ["\\flagged", "\\FLAGGED", "Flagged", "Starred"] {
            let body = patch_for_flags(&FlagOp::Add(flag_set(&[token])));
            assert_eq!(
                body.get("flag"),
                Some(&json!({ "flagStatus": "flagged" })),
                "token {token} did not set the flag"
            );
        }
    }

    /// Incremental category changes need a category-array read-modify-write.
    /// Until that exists, every shape containing a category is rejected as a
    /// unit so a mixed flag/category request cannot partially apply either.
    #[test]
    fn category_incremental_ops_are_detected_before_building_a_patch() {
        assert!(flag_op_requires_category_rmw(&FlagOp::Add(flag_set(&[
            "category:Work"
        ]))));
        assert!(flag_op_requires_category_rmw(&FlagOp::Remove(flag_set(&[
            "category:Work"
        ]))));
        assert!(flag_op_requires_category_rmw(&FlagOp::Patch {
            add: flag_set(&["category:Work"]),
            remove: flag_set(&["category:Old"]),
        }));
        assert!(!flag_op_requires_category_rmw(&FlagOp::Set(flag_set(&[
            "category:Work"
        ]))));
        assert!(!flag_op_requires_category_rmw(&FlagOp::Add(flag_set(&[
            "\\Seen"
        ]))));
    }

    #[tokio::test]
    async fn category_incremental_ops_fail_without_emitting_an_empty_patch() {
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        let events = submit_batch(
            &account,
            std::slice::from_ref(&id),
            &MutationKind::SetFlags(FlagOp::Add(flag_set(&["category:Work"]))),
        )
        .await
        .expect("preflight category rejection is local");
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("expected a batch outcome");
        };
        let ItemOutcome::Failed(failure) = &batch.items[0] else {
            panic!("category operation must not be applied");
        };
        assert!(matches!(
            failure.error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::UpdateFlags)
        ));
    }

    /// Graph models only `isRead` and `flag.flagStatus`. An incremental op
    /// naming any other flag builds `{}`, which Graph answers 200 to, so it
    /// has to be refused before the wire rather than filed `Applied`.
    #[test]
    fn flags_graph_does_not_model_are_unexpressible() {
        for token in ["\\Answered", "\\Draft", "$Junk", "arbitrary-keyword"] {
            assert!(
                flag_op_is_unexpressible(&FlagOp::Add(flag_set(&[token]))),
                "add {token} built a non-empty patch"
            );
            assert!(
                flag_op_is_unexpressible(&FlagOp::Remove(flag_set(&[token]))),
                "remove {token} built a non-empty patch"
            );
        }
        assert!(flag_op_is_unexpressible(&FlagOp::Patch {
            add: flag_set(&["\\Answered"]),
            remove: flag_set(&["\\Draft"]),
        }));
        // A mixed op still carries an expressible half, so it is sent; its
        // acknowledgement is reported `Downgraded`, not `Applied` (pinned by
        // `mixed_flag_ops_report_the_dropped_tokens_as_downgraded`).
        assert!(!flag_op_is_unexpressible(&FlagOp::Add(flag_set(&[
            "\\Answered",
            "\\Seen"
        ]))));
        // `Set` is full-replace and always writes all three owned fields.
        assert!(!flag_op_is_unexpressible(&FlagOp::Set(FlagSet::new())));
    }

    #[test]
    fn unsupported_flag_tokens_name_only_what_the_patch_drops() {
        assert_eq!(
            unsupported_flag_tokens(&FlagOp::Patch {
                add: flag_set(&["\\Seen", "$Junk", "category:Work"]),
                remove: flag_set(&["starred", "\\Answered", "$Junk"]),
            }),
            vec!["$Junk".to_string(), "\\Answered".to_string()]
        );
        assert!(
            unsupported_flag_tokens(&FlagOp::Set(flag_set(&["read", "category:x"]))).is_empty()
        );
        // A differently spelled prefix is still an unmodeled token.
        assert_eq!(
            unsupported_flag_tokens(&FlagOp::Set(flag_set(&["categories:x"]))),
            vec!["categories:x".to_string()]
        );
    }

    /// Graph drops every token it does not model from the PATCH body. An
    /// acknowledged write therefore landed only the projection, and must say
    /// which tokens it dropped rather than claim the whole op was applied. A
    /// `Set` naming only unmodeled tokens still writes the three owned fields,
    /// so it is a downgrade too, not a refusal.
    #[tokio::test]
    async fn mixed_flag_ops_report_the_dropped_tokens_as_downgraded() {
        for (op, expected_body) in [
            (
                FlagOp::Add(flag_set(&["\\Seen", "$Junk"])),
                json!({"isRead": true}),
            ),
            (
                FlagOp::Set(flag_set(&["\\Answered"])),
                json!({"isRead": false, "flag": {"flagStatus": "notFlagged"}, "categories": []}),
            ),
        ] {
            let account = shared_account();
            let id = ObjectId("m1".to_string());
            account
                .etag_index
                .lock()
                .insert("m1".into(), GraphETag::from_odata_annotation("W/\"e\""));
            account
                .mailboxes
                .primary()
                .script_rest([crate::client::ScriptedRestResponse::json(
                    reqwest::StatusCode::OK,
                    json!({"responses": [{"id": "0", "status": 200, "body": {"id": "m1"}}]}),
                )]);
            let events = submit_batch(
                &account,
                std::slice::from_ref(&id),
                &MutationKind::SetFlags(op.clone()),
            )
            .await
            .expect("scripted batch");
            let [SyncEvent::Warning(warning), SyncEvent::Batch(batch)] = events.as_slice() else {
                panic!("{op:?}: {events:?}");
            };
            assert_eq!(warning.kind, bifrost_types::WarningKind::StrategyDowngraded);
            let unsupported = unsupported_flag_tokens(&op);
            assert!(
                matches!(batch.items.as_slice(), [ItemOutcome::Succeeded(success)]
                if success.output == MutationSuccess::Downgraded {
                    actual: bifrost_types::MutationEffect::FlagsPartiallyApplied { unsupported },
                }),
                "{op:?}: {batch:?}"
            );
            let requests = account.mailboxes.primary().take_rest_requests();
            assert_eq!(
                requests[0].body.as_ref().unwrap()["requests"][0]["body"],
                expected_body,
                "{op:?}"
            );
        }
    }

    /// A modeled-only op stays `Applied` with no warning.
    #[tokio::test]
    async fn modeled_flag_ops_stay_applied_without_a_warning() {
        let account = shared_account();
        let id = ObjectId("m1".to_string());
        account
            .etag_index
            .lock()
            .insert("m1".into(), GraphETag::from_odata_annotation("W/\"e\""));
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 200, "body": {"id": "m1"}}]}),
            )]);
        let events = submit_batch(
            &account,
            std::slice::from_ref(&id),
            &MutationKind::SetFlags(FlagOp::Add(flag_set(&["\\Seen"]))),
        )
        .await
        .expect("scripted batch");
        let [SyncEvent::Batch(batch)] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert!(
            matches!(batch.items.as_slice(), [ItemOutcome::Succeeded(success)]
            if success.output == MutationSuccess::Applied)
        );
    }

    #[tokio::test]
    async fn unmodelled_flag_ops_fail_rather_than_report_applied() {
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        let events = submit_batch(
            &account,
            std::slice::from_ref(&id),
            &MutationKind::SetFlags(FlagOp::Add(flag_set(&["\\Answered"]))),
        )
        .await
        .expect("preflight rejection is local");
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("expected a batch outcome");
        };
        let ItemOutcome::Failed(failure) = &batch.items[0] else {
            panic!("an empty patch must not be reported as applied");
        };
        assert!(matches!(
            failure.error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::UpdateFlags)
        ));
    }

    #[test]
    fn set_flags_without_an_etag_refuses_to_build_a_request() {
        // `If-Match` is mandatory for SetFlags/Move; without a cached or
        // refreshed etag the item must fail rather than write unconditioned.
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        assert!(
            request_for_mutation(
                &account,
                &id,
                &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
                &HashMap::new(),
            )
            .expect("builds")
            .is_none()
        );
        assert!(
            request_for_mutation(
                &account,
                &id,
                &MutationKind::Move(MembershipScope::Folder(FolderId("archive".to_string()))),
                &HashMap::new(),
            )
            .expect("builds")
            .is_none()
        );
    }

    #[test]
    fn destroy_attaches_if_match_opportunistically() {
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());

        let unconditioned =
            request_for_mutation(&account, &id, &MutationKind::Destroy, &HashMap::new())
                .expect("builds")
                .expect("destroy needs no etag");
        assert!(unconditioned.headers.is_none());
        assert_eq!(unconditioned.method, "POST");
        assert_eq!(unconditioned.url, "/me/messages/AAMkmsg/permanentDelete");
        assert!(unconditioned.body.is_none());

        let conditioned =
            request_for_mutation(&account, &id, &MutationKind::Destroy, &etag_map(&id))
                .expect("builds")
                .expect("some request");
        assert_eq!(
            conditioned
                .headers
                .as_ref()
                .and_then(|h| h.get("If-Match"))
                .map(String::as_str),
            Some("W/\"CK1\"")
        );
        assert!(conditioned.body.is_none());
    }

    #[test]
    fn move_to_a_non_folder_destination_is_rejected() {
        // Only `MembershipScope::Folder` names a Graph move target; a
        // mailbox-scoped destination is a caller error, surfaced by the
        // caller as `Request(Malformed)`.
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        let etags = etag_map(&id);
        assert!(
            request_for_mutation(
                &account,
                &id,
                &MutationKind::Move(MembershipScope::Mailbox(bifrost_types::MailboxId(
                    "shared@contoso.com".to_string()
                ))),
                &etags,
            )
            .expect("builds")
            .is_none()
        );
    }

    #[test]
    fn primary_move_uses_the_bare_destination_folder_id() {
        let account = shared_account();
        let id = ObjectId("AAMkmsg".to_string());
        let etags = etag_map(&id);
        let request = request_for_mutation(
            &account,
            &id,
            &MutationKind::Move(MembershipScope::Folder(FolderId("archive".to_string()))),
            &etags,
        )
        .expect("builds")
        .expect("some request");
        assert_eq!(request.method, "POST");
        assert_eq!(request.url, "/me/messages/AAMkmsg/move");
        assert_eq!(request.body, Some(json!({ "destinationId": "archive" })));
    }

    #[test]
    fn set_flags_conditions_on_the_cached_etag_keyed_by_the_encoded_id() {
        // The etag cache is keyed by the CALLER-facing (foreign-encoded) id
        // even though the URL carries the native one; a lookup by native id
        // would miss and drop the mutation.
        let account = shared_account();
        let id = foreign_message_id("shared@contoso.com", "AAMkfolder", "AAMkmsg");
        let mut native_keyed = HashMap::new();
        native_keyed.insert("AAMkmsg".to_string(), GraphETag::from_change_key("CK1"));
        assert!(
            request_for_mutation(
                &account,
                &id,
                &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
                &native_keyed,
            )
            .expect("builds")
            .is_none(),
            "a native-keyed etag must not satisfy an encoded-id lookup"
        );

        let request = request_for_mutation(
            &account,
            &id,
            &MutationKind::SetFlags(FlagOp::Add(FlagSet::from(["\\seen".to_string()]))),
            &etag_map(&id),
        )
        .expect("builds")
        .expect("some request");
        assert_eq!(
            request
                .headers
                .as_ref()
                .and_then(|h| h.get("If-Match"))
                .map(String::as_str),
            Some("W/\"CK1\"")
        );
    }

    #[test]
    fn operation_labels_match_the_mutation_kind() {
        assert_eq!(
            operation_for_kind(&MutationKind::SetFlags(FlagOp::Add(FlagSet::new()))),
            AccountOperation::UpdateFlags
        );
        assert_eq!(
            operation_for_kind(&MutationKind::Move(MembershipScope::Folder(FolderId(
                "archive".to_string()
            )))),
            AccountOperation::BulkMove
        );
        assert_eq!(
            operation_for_kind(&MutationKind::Destroy),
            AccountOperation::BulkDestroy
        );
    }

    #[test]
    fn only_flag_bearing_kinds_require_an_etag() {
        assert!(requires_etag(&MutationKind::SetFlags(FlagOp::Add(
            FlagSet::new()
        ))));
        assert!(requires_etag(&MutationKind::Move(MembershipScope::Folder(
            FolderId("archive".to_string())
        ))));
        assert!(!requires_etag(&MutationKind::Destroy));
    }

    /// The mutation lane's terminus is the end of the stream, not a
    /// `PageBoundary::Final` tag. `bifrost-sync`'s mutation consumer loops
    /// on `stream.next()` and matches only `Batch` / `Terminated`; it never
    /// reads `page_boundary` here, and a mutation batch carries no
    /// checkpoint to close. Pinned so the asymmetry with the hydration lane
    /// (which WAS reworked to tag its terminal chunk `Final`) is a recorded
    /// decision rather than a suspicious-looking gap - and so that a change
    /// to either half is made deliberately.
    #[tokio::test]
    async fn mutation_batches_are_paged_and_the_stream_end_is_the_terminus() {
        let account = shared_account();
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({ "responses": [{ "id": "0", "status": 204 }] }),
            )]);
        let targets: AccountStream<ObjectId> =
            Box::pin(futures::stream::iter([ObjectId("AAMk1".to_string())]));
        let mut stream = bulk_destroy_stream(account, targets);

        let mut boundaries = Vec::new();
        let mut saw_done = false;
        while let Some(event) = stream.next().await {
            match event {
                SyncEvent::Batch(batch) => boundaries.push(batch.page_boundary),
                SyncEvent::Done(checkpoint) => {
                    assert!(checkpoint.is_none(), "a mutation lane advances no cursor");
                    saw_done = true;
                }
                SyncEvent::Terminated(error) => panic!("unexpected termination: {error:?}"),
                _ => {}
            }
        }

        assert!(!boundaries.is_empty(), "the chunk must produce a batch");
        assert!(
            boundaries
                .iter()
                .all(|boundary| matches!(boundary, PageBoundary::Page)),
            "mutation batches are Page, never Final: {boundaries:?}"
        );
        assert!(saw_done, "the stream closes with Done(None)");
    }

    #[tokio::test]
    async fn failed_batch_envelopes_preserve_local_outcomes_and_drain_later_chunks() {
        use bifrost_net::test_support::Canned;
        use bifrost_types::TransmissionState;
        for (failure, uncertain) in [
            (
                Canned::Error(bifrost_net::Error::Network {
                    message: "reset after send".to_string(),
                    transmission_state: TransmissionState::InFlight,
                    source: None,
                }),
                true,
            ),
            (
                Canned::Error(bifrost_net::Error::Network {
                    message: "connect failed".to_string(),
                    transmission_state: TransmissionState::Unsent,
                    source: None,
                }),
                false,
            ),
            (
                Canned::Response {
                    status: reqwest::StatusCode::BAD_REQUEST,
                    headers: Default::default(),
                    body: bytes::Bytes::from_static(b"{}"),
                },
                false,
            ),
            (
                Canned::Response {
                    status: reqwest::StatusCode::FORBIDDEN,
                    headers: Default::default(),
                    body: bytes::Bytes::from_static(b"{}"),
                },
                false,
            ),
            (
                Canned::Response {
                    status: reqwest::StatusCode::OK,
                    headers: Default::default(),
                    body: bytes::Bytes::from_static(b"not JSON"),
                },
                true,
            ),
        ] {
            let mut account = shared_account();
            account.capabilities.batching_policy.max_items = 2;
            let client = account.mailboxes.primary().clone();
            client.script_wire(
                [
                    failure,
                    Canned::Response {
                        status: reqwest::StatusCode::OK,
                        headers: Default::default(),
                        body: bytes::Bytes::from_static(
                            b"{\"responses\":[{\"id\":\"0\",\"status\":204}]}",
                        ),
                    },
                ],
                bifrost_net::RetryPolicy::disabled(),
            );
            let stale = foreign_message_id("gone@contoso.com", "folder", "stale");
            let ids = [
                stale.clone(),
                ObjectId("submitted".to_string()),
                ObjectId("later".to_string()),
            ];
            let targets = Box::pin(futures::stream::iter(ids.clone()));
            let events: Vec<_> = bulk_destroy_stream(account, targets).collect().await;
            let mut outcomes = Vec::new();
            let mut done = 0;
            for event in events {
                match event {
                    SyncEvent::Batch(batch) => outcomes.extend(batch.items),
                    SyncEvent::Done(None) => done += 1,
                    SyncEvent::Terminated(error) => {
                        panic!("chunk failure terminated targets: {error:?}")
                    }
                    other => panic!("unexpected event: {other:?}"),
                }
            }
            assert_eq!(done, 1);
            assert_eq!(outcomes.len(), 3);
            assert_eq!(
                outcomes.iter().map(outcome_item).collect::<Vec<_>>(),
                ids.iter().map(|id| id.0.clone()).collect::<Vec<_>>()
            );
            assert!(matches!(&outcomes[0], ItemOutcome::Failed(_)));
            assert_eq!(matches!(&outcomes[1], ItemOutcome::Uncertain(_)), uncertain);
            assert_eq!(matches!(&outcomes[1], ItemOutcome::Failed(_)), !uncertain);
            let error = match &outcomes[1] {
                ItemOutcome::Failed(failure) => &failure.error,
                ItemOutcome::Uncertain(uncertain) => &uncertain.error,
                ItemOutcome::Succeeded(_) => panic!("failed envelope cannot confirm a write"),
            };
            assert_eq!(
                error.scope(),
                Some(&ErrorScope::Message {
                    id: "submitted".into()
                })
            );
            assert_eq!(error.operation(), Some(AccountOperation::BulkDestroy));
            assert!(matches!(&outcomes[2], ItemOutcome::Succeeded(success)
                if success.output == MutationSuccess::Applied));
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(
                requests[0].body.as_ref().unwrap()["requests"][0]["method"],
                "POST"
            );
            assert_eq!(
                requests[0].body.as_ref().unwrap()["requests"][0]["url"],
                "/me/messages/submitted/permanentDelete"
            );
        }
    }

    #[tokio::test]
    async fn rejected_batch_keeps_a_failed_etag_preflight() {
        let account = shared_account();
        account.etag_index.lock().insert(
            "cached".to_string(),
            GraphETag::from_odata_annotation("etag"),
        );
        account.mailboxes.primary().script_rest([
            // A 404 preflight now means the message vanished and is skipped, so
            // the preflight failure kept here must be a different refusal.
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::FORBIDDEN),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::BAD_REQUEST),
        ]);
        let events = submit_batch(
            &account,
            &[
                ObjectId("missing".to_string()),
                ObjectId("cached".to_string()),
            ],
            &MutationKind::SetFlags(FlagOp::Set(FlagSet::new())),
        )
        .await
        .expect("envelope failures are per item");
        let events = merged_batches(events);
        let [SyncEvent::Batch(batch)] = events.as_slice() else {
            panic!("expected batch")
        };
        assert_eq!(batch.items.len(), 2);
        assert_eq!(outcome_item(&batch.items[0]), "missing");
        assert_eq!(outcome_item(&batch.items[1]), "cached");
        assert!(
            batch
                .items
                .iter()
                .all(|item| matches!(item, ItemOutcome::Failed(_)))
        );
        let requests = account.mailboxes.primary().take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[1].body.as_ref().unwrap()["requests"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    /// A decoded `$batch` envelope releases every final answer and every
    /// omitted leg in one batch before the source-absence probe of an
    /// ambiguous move `404` starts. A consumer that stops there keeps the
    /// acknowledged move.
    #[tokio::test]
    async fn bulk_stop_keeps_envelope_verdicts_and_prevents_the_move_source_probe() {
        let account = shared_account();
        let ids = ["m0", "m1", "m2"].map(|id| ObjectId(id.to_string()));
        for id in &ids {
            account
                .etag_index
                .lock()
                .insert(id.0.clone(), GraphETag::from_odata_annotation("etag"));
        }
        account.mailboxes.primary().script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "archive"}),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [
                    {"id": "0", "status": 201, "body": {"id": "moved0"}},
                    {"id": "2", "status": 404, "body": {"error": {"code": "ErrorItemNotFound"}}},
                ]}),
            ),
            crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({"id": "m2"})),
        ]);
        let stop = BulkStop::default();
        let mut stream = bulk_move_stoppable(
            account.clone(),
            Box::pin(futures::stream::iter(ids.clone())),
            stop.clone(),
            MembershipScope::Folder(FolderId("archive".to_string())),
        );
        let Some(SyncEvent::Batch(batch)) = stream.next().await else {
            panic!("the first event is the envelope's answers");
        };
        stop.stop();
        let [
            BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(moved)),
            BulkMutationOutcome::Outcome(ItemOutcome::Uncertain(omitted)),
        ] = batch.items.as_slice()
        else {
            panic!("{:?}", batch.items);
        };
        assert_eq!(moved.item, ids[0]);
        assert_eq!(omitted.item, ids[1]);
        let Some(SyncEvent::Batch(refusals)) = stream.next().await else {
            panic!("expected the unprobed refusal");
        };
        assert!(matches!(refusals.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))] if failure.item == ids[2]));
        assert!(matches!(stream.next().await, Some(SyncEvent::Done(None))));
        assert_eq!(
            account.mailboxes.primary().take_rest_requests().len(),
            2,
            "the destination proof and the envelope, and no probe yet"
        );
    }

    #[tokio::test]
    async fn rejected_batch_keeps_a_cross_mailbox_move_refusal() {
        let account = shared_account();
        let foreign = foreign_message_id("shared@contoso.com", "folder", "foreign");
        let local = ObjectId("local".to_string());
        for id in [&foreign, &local] {
            account
                .etag_index
                .lock()
                .insert(id.0.clone(), GraphETag::from_odata_annotation("etag"));
        }
        account.mailboxes.primary().script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "archive"}),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::BAD_REQUEST),
        ]);
        let events = submit_batch(
            &account,
            &[foreign.clone(), local.clone()],
            &MutationKind::Move(MembershipScope::Folder(FolderId("archive".to_string()))),
        )
        .await
        .expect("envelope failures are per item");
        let events = merged_batches(events);
        let [SyncEvent::Batch(batch)] = events.as_slice() else {
            panic!("expected batch")
        };
        assert_eq!(batch.items.len(), 2);
        assert_eq!(outcome_item(&batch.items[0]), foreign.0);
        assert_eq!(outcome_item(&batch.items[1]), local.0);
        assert!(
            batch
                .items
                .iter()
                .all(|item| matches!(item, ItemOutcome::Failed(_)))
        );
        let requests = account.mailboxes.primary().take_rest_requests();
        // The destination proof, then the batch.
        assert_eq!(requests.len(), 2);
        let submitted = requests[1].body.as_ref().unwrap()["requests"]
            .as_array()
            .unwrap();
        assert_eq!(submitted.len(), 1);
        assert_eq!(submitted[0]["url"], "/me/messages/local/move");
    }

    #[tokio::test]
    async fn an_empty_target_stream_yields_only_done() {
        // No ids means no `$batch`; the stream must not emit an empty
        // `Batch` (which the engine would read as "0 of N applied").
        let account = shared_account();
        let targets: AccountStream<ObjectId> = Box::pin(futures::stream::empty());
        let mut stream = bulk_destroy_stream(account, targets);
        assert!(matches!(stream.next().await, Some(SyncEvent::Done(None))));
        assert!(stream.next().await.is_none());
    }
    #[tokio::test]
    async fn bulk_stop_during_partial_versioned_chunk_prevents_dispatch() {
        let account = shared_account();
        let id = ObjectId("pulled".into());
        account
            .etag_index
            .lock()
            .insert(id.0.clone(), GraphETag::from_odata_annotation("etag"));
        account
            .mailboxes
            .primary()
            .script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 204}]}),
            )]);
        let stop = BulkStop::default();
        let input_stop = stop.clone();
        let input_id = id.clone();
        let targets = async_stream::stream! {
            yield bifrost_types::MailMutationTarget { id: input_id, expected_version: None };
            input_stop.stop();
            std::future::pending::<()>().await;
        };
        let mut events = bulk_set_flags_if_version_stoppable(
            account.clone(),
            Box::pin(targets),
            stop,
            FlagOp::Add(flag_set(&["\\Seen"])),
        );
        let Some(SyncEvent::Batch(batch)) = events.next().await else {
            panic!("expected the pulled target's verdict");
        };
        assert!(matches!(batch.items.as_slice(),
            [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == &id));
        assert!(matches!(events.next().await, Some(SyncEvent::Done(None))));
        assert!(account.mailboxes.primary().rest_requests().is_empty());
    }
    #[tokio::test(start_paused = true)]
    async fn bulk_stop_releases_the_healthy_partition_and_wakes_the_held_partition() {
        let account = shared_account();
        let client = account.mailboxes.primary();
        let shared = account
            .mailboxes
            .client_for_owner(Some("shared@contoso.com"))
            .unwrap();
        let now = tokio::time::Instant::now();
        client.script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "0", "status": 204}]}),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"responses": [{"id": "1", "status": 204}]}),
            ),
        ]);
        // Scripting attaches the client used by the request path. Publish
        // the hold to that attached transport.
        client
            .mailbox_hold(&shared.mailbox_budget())
            .unwrap()
            .record(
                bifrost_net::HoldDeadline::from_instant(
                    now + Duration::from_secs(1),
                    std::time::SystemTime::now(),
                    now,
                ),
                bifrost_net::HoldKind::RateLimited,
            );
        let local = ObjectId("local".into());
        let foreign = foreign_message_id("shared@contoso.com", "f", "held");
        let stop = BulkStop::default();
        let mut events = bulk_destroy_stoppable(
            account.clone(),
            Box::pin(futures::stream::iter([local.clone(), foreign.clone()])),
            stop.clone(),
        );
        let Some(SyncEvent::Batch(batch)) = events.next().await else {
            panic!("expected the healthy partition's verdict");
        };
        assert!(matches!(batch.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))] if success.item == local));
        let next = events.next();
        futures::pin_mut!(next);
        assert!(
            futures::poll!(&mut next).is_pending(),
            "sibling is waiting at its hold"
        );
        stop.stop();
        let Some(SyncEvent::Batch(batch)) = next.await else {
            panic!("expected the held partition's stopped verdict");
        };
        assert!(matches!(batch.items.as_slice(),
            [BulkMutationOutcome::StoppedBeforeDispatch(id)] if id == &foreign));
        assert_eq!(client.wire_attempts(), 1);
        assert_eq!(tokio::time::Instant::now(), now);
    }
    #[tokio::test]
    async fn bulk_stop_after_versioned_handoff_reports_the_taken_target() {
        use bifrost_types::Account;
        let account = std::sync::Arc::new(shared_account());
        account.mailboxes.primary().script_rest([]);
        for moving in [false, true] {
            let stop = BulkStop::default();
            let input_stop = stop.clone();
            let id = ObjectId("taken".into());
            let target = bifrost_types::MailMutationTarget::from(id.clone());
            let targets = Box::pin(futures::stream::once(async move {
                input_stop.stop();
                target
            }));
            let mut events = if moving {
                std::sync::Arc::clone(&account).bulk_move_from_if_version(
                    targets,
                    stop,
                    MembershipScope::Folder(FolderId("archive".into())),
                    None,
                )
            } else {
                std::sync::Arc::clone(&account).bulk_destroy_if_version(targets, stop)
            };
            let Some(SyncEvent::Batch(batch)) = events.next().await else {
                panic!("expected a verdict for the target the adapter took");
            };
            assert!(matches!(batch.items.as_slice(),
                [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == &id));
            assert!(matches!(events.next().await, Some(SyncEvent::Done(None))));
        }
    }
}
