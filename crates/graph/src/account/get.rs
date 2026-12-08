use bifrost_types::FlagSet;
use std::collections::HashSet;

use bifrost_types::{
    AccountOperation, AccountStream, Batch, BatchFailure, BatchSuccess, Checkpoint, CursorScope,
    ErrorScope, FolderId, HydratedObject, HydratedObjectKind, ItemOutcome, MembershipScope,
    ObjectId, ObjectType, PageBoundary, Projection, ServerVersion, SyncEvent,
};
#[cfg(test)]
use bytes::Bytes;
use futures::StreamExt;
#[cfg(test)]
use reqwest::StatusCode;
#[cfg(test)]
use reqwest::header::HeaderMap;
use serde::Deserialize;
use serde_json::Value;

use crate::etag::GraphETag;
use crate::types::{BatchRequest, BatchRequestItem, MESSAGE_SELECT};

use super::GraphAccount;
use super::blob::blob_handle_from_graph_attachment;
use super::graph_error::{GraphErrorContext, into_account_error};
use super::inventory::{graph_etag, inventory_entry_from_value};

pub(crate) fn get_stream(
    account: GraphAccount,
    mut ids: AccountStream<ObjectId>,
    projection: Projection,
) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
    Box::pin(async_stream::stream! {
        // Also narrows chunks that turn out to hold EWS (public-folder) ids,
        // since the REST/EWS split happens per chunk.
        let max_items = super::batch::width(account.capabilities.batching_policy.max_items);
        let mut chunk = Vec::with_capacity(max_items);
        // The input is a stream, so "is this the last chunk" is only
        // known after the input ends. Hold a filled chunk back by one
        // step: once the stream is exhausted, the held chunk (if any) is
        // the final batch and carries `PageBoundary::Final`, matching the
        // inventory/changes streams (a hydration that fired chunks tagged
        // only `Page` never told the engine where the stream terminated).
        let mut pending: Option<Vec<ObjectId>> = None;
        while let Some(id) = ids.next().await {
            chunk.push(id);
            if chunk.len() >= max_items {
                if let Some(ready) = pending.take() {
                    let fetched = fetch_batch(&account, &ready, projection, false).await;
                    for event in fetched.events { yield event; }
                    if let Some(error) = fetched.terminal {
                        yield SyncEvent::Terminated(error);
                        yield SyncEvent::Done(None);
                        return;
                    }
                }
                pending = Some(std::mem::replace(&mut chunk, Vec::with_capacity(max_items)));
            }
        }

        // Flush the held-back full chunk (non-final iff a trailing
        // partial chunk follows) then the trailing partial chunk.
        let trailing_nonempty = !chunk.is_empty();
        let mut last = Vec::new();
        if let Some(ready) = pending.take() {
            last.push((ready, !trailing_nonempty));
        }
        if trailing_nonempty {
            last.push((std::mem::take(&mut chunk), true));
        }
        for (ready, is_final) in last {
            let fetched = fetch_batch(&account, &ready, projection, is_final).await;
            for event in fetched.events { yield event; }
            if let Some(error) = fetched.terminal {
                yield SyncEvent::Terminated(error);
                yield SyncEvent::Done(None);
                return;
            }
        }

        yield SyncEvent::Done(None);
    })
}

/// Split a hydration chunk into the ids that must be read over EWS
/// `GetItem` and the ids that go through the Graph REST `$batch`.
///
/// A public-folder item is a raw EWS `ItemId` carried inside a
/// folder-qualified `ObjectId`; Graph REST has no route that can address it
/// (`/me/messages/{ItemId}` 404s), so before this split every public-folder
/// item hydrated as `Failed`. The encoded identity is the discriminator,
/// even when discovery has not restored its routing yet. An Outlook user
/// expects a temporarily unroutable item to remain visible, not to be
/// declared deleted by a REST endpoint that cannot address it.
fn partition_ews_ids(ids: &[ObjectId]) -> (Vec<(ObjectId, FolderId)>, Vec<ObjectId>) {
    let mut ews = Vec::new();
    let mut rest = Vec::new();
    for id in ids {
        match super::pim::ews_read_folder(id) {
            Some(folder) => ews.push((id.clone(), folder)),
            None => rest.push(id.clone()),
        }
    }
    (ews, rest)
}

/// Hydrate the public-folder ids of a chunk through per-id EWS `GetItem`
/// requests. EWS accepts an id list, but each id can sit in a different
/// public folder with a different routing header pair.
///
/// ACCEPTED for now, with a known fix shape: ids that share a public folder
/// share a routing header pair, so they could be grouped and sent as a single
/// `<m:ItemIds>` list, cutting a 20-id chunk drawn from one folder to one
/// round trip. It is not done because it buys nothing at the sizes this lane
/// currently sees - public folders are opt-in and pinned explicitly, so a
/// chunk is typically a handful of items - and grouping costs a second
/// per-item reconciliation (EWS answers a multi-id `GetItem` with a response
/// message per id, which then has to be mapped back onto the submitted order
/// to keep the one-outcome-per-id contract this function already satisfies
/// trivially). Do it when a consumer pins a genuinely large public folder and
/// the per-item round trips show up as hydration latency.
async fn fetch_ews_outcomes(
    account: &GraphAccount,
    ids: &[(ObjectId, FolderId)],
    projection: Projection,
) -> Vec<ItemOutcome<HydratedObject>> {
    let mut outcomes = Vec::new();
    for (id, folder) in ids {
        let batch_id = id.clone();
        let Some(routing) = account.public_folders.public_folder_routing(folder).await else {
            // The routing map starts empty on every reopen and is filled by
            // public-folder discovery, which can skip a folder after a
            // per-folder failure, so a legitimately minted id can miss here.
            // Refused per item, before any EWS request, rather than poisoning
            // the rest of the chunk - and neither the caller's fault nor the
            // provider's: local state that no longer matches the id.
            // Once a complete discovery pass has run without finding the
            // folder, that retry would never end, so the item is reported
            // NotFound instead (ruling recorded on
            // `graph_error::unroutable_public_resource_error`).
            let error = account.public_folders.missing_public_route_error(
                AccountOperation::Hydrate,
                id,
                folder,
            );
            outcomes.push(ItemOutcome::Failed(BatchFailure::new(batch_id, error)));
            continue;
        };
        let ews = match super::public_folder::ews_client(account) {
            Ok(ews) => ews,
            Err(error) => {
                outcomes.push(ItemOutcome::Failed(BatchFailure::new(
                    batch_id,
                    super::graph_error::ews_error_to_account_error(
                        error,
                        GraphErrorContext::ews(AccountOperation::Hydrate).with_scope(
                            ErrorScope::Message {
                                id: (id.0.clone()).into(),
                            },
                        ),
                    ),
                )));
                continue;
            }
        };
        let native = super::foreign::parse_message_id(id).native_id().to_string();
        // Class-conditional property shape: a contact / calendar item in a
        // mixed public folder answers a message-shaped GetItem with
        // `ErrorInvalidPropertyRequest`.
        let shape = if projection == Projection::FlagsOnly {
            crate::ews::EwsItemShape::FlagsOnly
        } else {
            account.public_folders.public_item_shape(id, folder).await
        };
        let headers = routing.headers();
        let mut result = ews.get_item(&native, shape, &headers).await;
        // Once a neutral Metadata response identifies mail, ask for IsRead
        // explicitly if omitted. Outlook users expect subsequent observations
        // of unchanged flags to agree with the hydration they applied.
        if projection == Projection::Metadata
            && shape == crate::ews::EwsItemShape::NonMessage
            && let Ok(item) = &result
            && item.is_mail()
            && item.is_read == crate::ews::Observed::Absent
        {
            let mail_shape = crate::ews::EwsItemShape::from_item_class(&item.item_class);
            result = ews.get_item(&native, mail_shape, &headers).await;
        }
        match result {
            Ok(item) if !item.is_mail() => outcomes.push(ItemOutcome::Failed(BatchFailure::new(
                batch_id,
                super::graph_error::unsupported_item_error(
                    AccountOperation::Hydrate,
                    ErrorScope::Message {
                        id: id.0.clone().into(),
                    },
                ),
            ))),
            Ok(item) => outcomes.push(
                match hydrated_from_ews_item(
                    id.clone(),
                    &item,
                    folder,
                    &routing.anchor_mailbox,
                    projection,
                ) {
                    Ok(hydrated) => ItemOutcome::Succeeded(BatchSuccess::new(batch_id, hydrated)),
                    Err((kind, detail)) => ItemOutcome::Failed(BatchFailure::new(
                        batch_id,
                        super::graph_error::protocol_violation_on(
                            GraphErrorContext::ews(AccountOperation::Hydrate),
                            kind,
                            Some(ErrorScope::Message {
                                id: (id.0.clone()).into(),
                            }),
                            bifrost_types::AttemptCause::new(
                                bifrost_types::TransmissionState::Acknowledged,
                            ),
                            format!("EWS FlagsOnly hydration for {}: {detail}", id.0),
                        ),
                    )),
                },
            ),
            Err(error) => outcomes.push(ItemOutcome::Failed(BatchFailure::new(
                batch_id,
                super::graph_error::ews_error_to_account_error(
                    error,
                    GraphErrorContext::ews(AccountOperation::Hydrate).with_scope(
                        ErrorScope::Message {
                            id: (id.0.clone()).into(),
                        },
                    ),
                ),
            ))),
        }
    }
    outcomes
}

/// Project an EWS `GetItem` result into the SAME `HydratedObject` shape the
/// Graph REST arm returns.
///
/// `Metadata` reuses the public-folder inventory projection, so a hydrated
/// item is byte-identical to its inventory entry (same id, same memberships,
/// same change-key fingerprint). The body-bearing projections degrade to
/// `Metadata` for the same reason the REST arm does: `HydratedObjectKind` can
/// only carry assembled RFC822 in `RawMime`, and an EWS `GetItem` returns a
/// parsed HTML body, not MIME octets - minting it as `RawMime` would violate
/// that contract. Attachment DESCRIPTORS still ride out as blob handles, so
/// the consumer can pull the bytes through `open_blob`.
///
/// Pure over the already-fetched item, so the projection is unit-pinnable
/// without a live EWS server. Fails only for `FlagsOnly`, whose success
/// must be the item's whole flag state (see `ews_complete_flags`).
pub(crate) fn hydrated_from_ews_item(
    id: ObjectId,
    item: &crate::ews::EwsItem,
    folder: &FolderId,
    content_mailbox: &str,
    projection: Projection,
) -> Result<HydratedObject, (bifrost_types::ProtocolErrorKind, &'static str)> {
    let kind = match projection {
        // No caller-versioned flag door enforces a public-folder change key,
        // so none is reported: a token here would read as a guard nothing
        // honours.
        Projection::FlagsOnly => HydratedObjectKind::FlagsOnly {
            flags: ews_complete_flags(item)?,
            version: ServerVersion::Unavailable,
        },
        _ => HydratedObjectKind::Metadata(super::public_folder::item_to_inventory_entry(
            item,
            folder,
            content_mailbox,
        )),
    };
    let blobs = item
        .attachments
        .iter()
        .map(|attachment| super::blob::blob_handle_from_ews_attachment(&id, attachment))
        .collect();
    Ok(HydratedObject { id, kind, blobs })
}

/// The modeled flag tokens an EWS item's USABLE evidence carries, in the
/// same vocabulary the REST mapper (`flags_from_value`) writes: `\seen`
/// from a read bit, `\flagged` only for `FlagStatus` `Flagged` (`Complete`
/// is not flagged, as on REST), one `category:` token per category.
/// Lenient: unusable evidence contributes nothing. That matches the REST
/// typed message projection, which reads a missing `isRead` as unread; only
/// the `FlagsOnly` door is strict (`ews_complete_flags`).
pub(crate) fn ews_flag_tokens(item: &crate::ews::EwsItem) -> FlagSet {
    let mut flags = FlagSet::new();
    if item.is_read.value() == Some(&true) {
        flags.insert(crate::account::flags::GraphFlag::Read.token());
    }
    if item
        .flag_status
        .value()
        .is_some_and(|status| status.eq_ignore_ascii_case("flagged"))
    {
        flags.insert(crate::account::flags::GraphFlag::Flagged.token());
    }
    if let Some(categories) = item.categories.value() {
        flags.extend(
            categories
                .iter()
                .map(|category| crate::account::flags::GraphFlag::Category(category).token()),
        );
    }
    flags
}

/// The whole flag state of an EWS item, or why the answer cannot state it.
///
/// The EWS twin of the REST `FlagsOnly` rule (`decode_complete_flags`): a
/// read bit that is absent or unreadable is `MissingField` / `ParseFailed`,
/// never "unread"; a `Flag` that is present must carry one known status.
/// Adapted to the EWS wire, which omits a property that has no value rather
/// than sending an empty one: an absent `Flag` is "not flagged" and absent
/// `Categories` is "no categories". A repeated container is `ParseFailed`.
pub(crate) fn ews_complete_flags(
    item: &crate::ews::EwsItem,
) -> Result<FlagSet, (bifrost_types::ProtocolErrorKind, &'static str)> {
    use crate::ews::Observed;
    use bifrost_types::ProtocolErrorKind::{MissingField, ParseFailed};
    match item.is_read {
        Observed::Value(_) => {}
        Observed::Absent => return Err((MissingField, "missing IsRead")),
        Observed::Malformed => return Err((ParseFailed, "invalid IsRead")),
    }
    match &item.flag_status {
        Observed::Absent => {}
        Observed::Value(status)
            if ["Flagged", "NotFlagged", "Complete"]
                .iter()
                .any(|known| status.eq_ignore_ascii_case(known)) => {}
        Observed::Value(_) | Observed::Malformed => {
            return Err((ParseFailed, "invalid Flag/FlagStatus"));
        }
    }
    if item.categories == Observed::Malformed {
        return Err((ParseFailed, "invalid Categories"));
    }
    Ok(ews_flag_tokens(item))
}

/// Project a hydration chunk into `ItemOutcome` envelopes.
///
/// Public-folder ids are served by EWS `GetItem`, everything else by the
/// Graph `/$batch`; both arms land in ONE `Batch` so the consumer still sees
/// exactly one outcome per pulled id. Per-item 2xx hydrate; per-item 4xx/5xx
/// (or an EWS SOAP fault) emit `ItemOutcome::Failed` with a structured
/// `AccountError` (Protocol::Graph / Protocol::Ews, AttemptCause
/// Acknowledged, classified `RecoveryClass`). Locally-invalid items (no body
/// where one is required) also emit `Failed` rather than poisoning the rest
/// of the batch.
///
/// A `$batch` partition refused by its mailbox's hold (`LocalHold`, proven
/// unsent) files each of its ids in the failed lane and the stream goes on:
/// an Outlook user whose shared mailbox is throttled still sees the rest. Any
/// other envelope failure ends the stream (`terminal`), as an account-wide
/// barrier the stream owner must see; the chunk's outcomes already earned
/// (EWS, routing, answered partitions, held legs) are flushed first in a
/// non-final `Batch` with no checkpoint, and the failed partition's ids are
/// left unresolved. With several such failures the most severe recovery
/// class is the terminal one and the others are filed per item.
async fn fetch_batch(
    account: &GraphAccount,
    ids: &[ObjectId],
    projection: Projection,
    is_final: bool,
) -> FetchedChunk {
    if ids.is_empty() {
        return FetchedChunk {
            events: Vec::new(),
            terminal: None,
        };
    }
    let ChunkOutcomes {
        outcomes,
        bytes_in,
        terminal,
    } = fetch_chunk(account, ids, projection).await;
    let mut events = Vec::new();
    if terminal.is_none() {
        events.push(hydration_batch(outcomes, is_final, bytes_in));
    } else if !outcomes.is_empty() {
        events.push(hydration_batch(outcomes, false, bytes_in));
    }
    FetchedChunk { events, terminal }
}

/// One chunk's events, and the error that ends the stream after them.
struct FetchedChunk {
    events: Vec<SyncEvent<ItemOutcome<HydratedObject>>>,
    terminal: Option<bifrost_types::AccountError>,
}

struct ChunkOutcomes {
    outcomes: Vec<ItemOutcome<HydratedObject>>,
    bytes_in: u64,
    terminal: Option<bifrost_types::AccountError>,
}

async fn fetch_chunk(
    account: &GraphAccount,
    ids: &[ObjectId],
    projection: Projection,
) -> ChunkOutcomes {
    // One hydration chunk is one logical batch. Both its Graph REST and
    // buffered EWS responses enroll in this accumulator.
    let (metered, tally) = account.metered();
    let account = &metered;
    // Public-folder ids read over EWS; everything else over Graph REST.
    let (ews_ids, rest_ids) = partition_ews_ids(ids);
    // The EWS-hydrated items ride in the same batch as the REST ones: the
    // consumer sees one outcome per pulled id regardless of which arm served
    // it - or of whether its arm could build a request at all.
    let mut outcomes = fetch_ews_outcomes(account, &ews_ids, projection).await;

    let select = select_for_projection(projection);
    // Decode the (possibly foreign-encoded) id: a shared-mailbox item routes
    // to `/users/{owner}/messages/{native}`, a primary item to
    // `/me/messages/{id}`. The owning mailbox rides in the path prefix, the
    // native id in the `/messages/{id}` segment.
    //
    // An id whose shared mailbox is no longer configured has no endpoint at
    // all. That is ONE id's failure: propagating it would discard the valid
    // REST siblings of the same chunk AND the EWS outcomes already fetched
    // above, so it is filed on the failed lane and the chunk goes on.
    // Outlook users expect a failed refresh to require a fresh observation
    // before a conditional write, especially when the item is now absent.
    // Retire old validators before dispatch so transport failure cannot retain one.
    {
        let mut cache = account.etag_index.lock();
        for id in &rest_ids {
            cache.observe(&id.0, super::EtagObservation::Invalidated);
        }
    }
    let (routable, rejected) = super::batch_routing::partition_routable(&rest_ids, |id| {
        hydrate_url_for_id(account, id, select)
    });
    for (id, error) in rejected {
        let ctx =
            GraphErrorContext::graph(AccountOperation::Hydrate).with_scope(ErrorScope::Message {
                id: (id.0.clone()).into(),
            });
        outcomes.push(ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            into_account_error(error, ctx),
        )));
    }
    let (rest_ids, urls): (Vec<ObjectId>, Vec<String>) = routable.into_iter().unzip();
    if rest_ids.is_empty() {
        // Nothing left to ask Graph. An empty `requests` array is a 400,
        // and every id already holds an outcome.
        return ChunkOutcomes {
            outcomes,
            bytes_in: tally.take(),
            terminal: None,
        };
    }
    // The subrequest index is assigned AFTER the routing split, so it
    // indexes `rest_ids` and `reconcile_hydration_responses` can project
    // responses back onto exactly the ids that were sent.
    let requests: Vec<BatchRequestItem> = urls
        .into_iter()
        .enumerate()
        .map(|(index, url)| BatchRequestItem {
            id: index.to_string(),
            method: "GET".to_string(),
            url,
            body: None,
            headers: None,
        })
        .collect();
    let replayable: Vec<_> = requests
        .iter()
        .map(super::batch::subrequest_replayable)
        .collect();
    let request = BatchRequest { requests };
    let envelope_error = |error| {
        into_account_error(
            error,
            GraphErrorContext::graph(AccountOperation::Hydrate).with_scope(ErrorScope::Account),
        )
    };
    let owners = match account.mailboxes.batch_owners(&rest_ids) {
        Ok(owners) => owners,
        // Unreachable after `partition_routable`, which refused every
        // unconfigured owner; kept as a barrier rather than a panic.
        Err(error) => {
            return ChunkOutcomes {
                outcomes,
                bytes_in: tally.take(),
                terminal: Some(envelope_error(error)),
            };
        }
    };
    let partitions = super::batch::submit_all(account.mailboxes.primary(), &owners, &request).await;
    let budgets: std::collections::HashMap<usize, bifrost_types::ThrottleBudget> = partitions
        .iter()
        .flat_map(super::batch::Partition::budgets)
        .collect();
    let (answers, refused) = super::batch::split(partitions);
    let mut settled = HashSet::new();
    let mut barriers: Vec<(Vec<usize>, bifrost_types::AccountError)> = Vec::new();
    for (legs, error) in refused {
        let held = super::batch::is_local_hold(&error);
        let error = envelope_error(error);
        if held {
            file_envelope_failure(&rest_ids, &legs, &error, &mut outcomes);
            settled.extend(legs);
        } else {
            barriers.push((legs, error));
        }
    }
    // The most severe barrier ends the stream (first in leg order on a
    // tie); any other is filed on its own legs so its advice is not lost.
    let headline = barriers
        .iter()
        .enumerate()
        .max_by_key(|(index, (_, error))| (error.recovery().severity(), std::cmp::Reverse(*index)))
        .map(|(index, _)| index);
    let mut terminal = None;
    for (index, (legs, error)) in barriers.into_iter().enumerate() {
        settled.extend(legs.iter().copied());
        if Some(index) == headline {
            terminal = Some(error);
        } else {
            file_envelope_failure(&rest_ids, &legs, &error, &mut outcomes);
        }
    }
    let etags = reconcile_partitioned_responses(
        &rest_ids,
        answers,
        projection,
        &mut outcomes,
        &|index| budgets.get(&index).cloned(),
        &replayable,
        &settled,
    );

    {
        // A failed or validator-less body also supersedes any observation
        // installed while this request was in flight.
        let mut cache = account.etag_index.lock();
        for id in &rest_ids {
            cache.observe(&id.0, super::EtagObservation::Invalidated);
        }
        for (id, etag) in etags {
            cache.observe(&id, super::EtagObservation::Read(etag));
        }
    }

    ChunkOutcomes {
        outcomes,
        bytes_in: tally.take(),
        terminal,
    }
}

/// File one failed partition's legs: a read applies nothing, so every leg
/// is a failed observation carrying the envelope's error.
fn file_envelope_failure(
    rest_ids: &[ObjectId],
    legs: &[usize],
    error: &bifrost_types::AccountError,
    outcomes: &mut Vec<ItemOutcome<HydratedObject>>,
) {
    for leg in legs {
        let id = rest_ids[*leg].clone();
        let scoped = super::batch::scope_envelope_error(error, &id);
        outcomes.push(ItemOutcome::Failed(BatchFailure::new(id, scoped)));
    }
}

/// Wrap one chunk's accumulated outcomes in the `Batch` envelope, tagging
/// the boundary the streaming loop computed.
fn hydration_batch(
    items: Vec<ItemOutcome<HydratedObject>>,
    is_final: bool,
    bytes_in: u64,
) -> SyncEvent<ItemOutcome<HydratedObject>> {
    SyncEvent::Batch(Batch {
        items,
        page_boundary: if is_final {
            PageBoundary::Final
        } else {
            PageBoundary::Page
        },
        server_latency: std::time::Duration::default(),
        bytes_in,
        checkpoint: None::<Checkpoint>,
    })
}

/// Project the REST arm's `$batch` responses onto the submitted ids,
/// appending one `ItemOutcome` per id to `outcomes` and returning the
/// `(id, etag)` pairs harvested from successful bodies.
///
/// Pure over the decoded response, so the accounting rules below are
/// unit-pinnable without a live `$batch` endpoint. Three of them are
/// non-obvious:
///
/// - A response id that does not parse as a submitted index, or parses out
///   of range, is DISCARDED rather than turned into an outcome. Minting an
///   `ObjectId` from the response id would inject an id the caller never
///   asked for while the real one stays unanswered.
/// - A duplicate response id is discarded for the same reason: the first
///   answer already claimed that lane slot, and a second would break the
///   one-outcome-per-id contract.
/// - Any submitted id left unanswered gets `Protocol(PartialResponse)`,
///   not a terminal contract violation. Hydration is idempotent, so the
///   consumer re-reads; a terminal class would drop the id permanently for
///   a condition the next GET usually clears.
#[cfg(test)]
fn reconcile_hydration_responses(
    ids: &[ObjectId],
    responses: Vec<crate::types::BatchResponseItem>,
    projection: Projection,
    outcomes: &mut Vec<ItemOutcome<HydratedObject>>,
    budget_for: &dyn Fn(usize) -> Option<bifrost_types::ThrottleBudget>,
    replayable: &[bool],
) -> Vec<(String, GraphETag)> {
    reconcile_partitioned_responses(
        ids,
        responses,
        projection,
        outcomes,
        budget_for,
        replayable,
        &HashSet::new(),
    )
}

fn reconcile_partitioned_responses(
    ids: &[ObjectId],
    responses: Vec<crate::types::BatchResponseItem>,
    projection: Projection,
    outcomes: &mut Vec<ItemOutcome<HydratedObject>>,
    // The mailbox budget each leg's partition was gated on (by position in
    // `ids`), stamped on a throttled item: the same frozen identity its hold
    // was published under.
    budget_for: &dyn Fn(usize) -> Option<bifrost_types::ThrottleBudget>,
    replayable: &[bool],
    // Legs whose partition failed whole: already filed, or left unresolved
    // behind a stream termination. Neither correlated nor swept.
    settled: &HashSet<usize>,
) -> Vec<(String, GraphETag)> {
    let mut etags = Vec::new();
    let mut seen_indices = settled.clone();

    for (index, item) in super::batch_routing::resolve_answers(
        (0..ids.len()).filter(|index| !settled.contains(index)),
        responses,
    ) {
        seen_indices.insert(index);
        let id = ids[index].clone();
        let batch_id = id.clone();
        if !(200..=299).contains(&item.status) {
            // Per-item failure: build a structured AccountError via
            // the same response classifier the top-level boundary
            // uses. Headers and body flow through so retry-after,
            // throttle scope, and inner error envelope are preserved.
            let (headers, body, retry_after) = super::batch::response_parts(&item);
            let mut ctx = GraphErrorContext::graph(AccountOperation::Hydrate).with_scope(
                ErrorScope::Message {
                    id: (id.0.clone()).into(),
                },
            );
            ctx.budget = budget_for(index);
            let error = super::graph_error::batch_status_error(
                item.status,
                headers,
                body,
                retry_after,
                &ctx,
            );
            outcomes.push(ItemOutcome::Failed(BatchFailure::new(batch_id, error)));
            continue;
        }
        let Some(body) = item.body else {
            // 2xx with no body where a hydration was expected: the
            // provider promised a payload it did not ship. Surface
            // as a per-item failure so the consumer can decide
            // whether to retry or drop the id.
            let error = super::graph_error::protocol_violation(
                bifrost_types::ProtocolErrorKind::MissingField,
                AccountOperation::Hydrate,
                Some(ErrorScope::Message {
                    id: (id.0.clone()).into(),
                }),
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
                format!("Graph $batch GET for {} returned 2xx with no body", id.0),
            );
            outcomes.push(ItemOutcome::Failed(BatchFailure::new(batch_id, error)));
            continue;
        };
        // Only the requested message can supply flags, metadata or an
        // If-Match validator. The batch index identifies the leg, not its body.
        let requested = super::foreign::parse_message_id(&id);
        let body_id = super::wire_item::GraphItem::decode(&body).id;
        let validation = if !body_id.is_some_and(|native| {
            native == requested.native_id() && super::foreign::valid_rest_mail_native(native)
        }) {
            Err((
                bifrost_types::ProtocolErrorKind::ContractViolation,
                "batch body does not identify the requested message",
            ))
        } else if projection == Projection::FlagsOnly {
            // A FlagsOnly success must carry the whole flag state before
            // the validator can be used to guard a subsequent write.
            validate_flags_value(&body)
        } else {
            Ok(())
        };
        if let Err((kind, detail)) = validation {
            let error = super::graph_error::protocol_violation(
                kind,
                AccountOperation::Hydrate,
                Some(ErrorScope::Message {
                    id: (id.0.clone()).into(),
                }),
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
                detail,
            );
            outcomes.push(ItemOutcome::Failed(BatchFailure::new(batch_id, error)));
            continue;
        }
        if let Some(etag) = graph_etag(&body) {
            etags.push((id.0.clone(), etag));
        }
        let hydrated = hydrated_from_value(id, &body, projection);
        outcomes.push(ItemOutcome::Succeeded(BatchSuccess::new(
            batch_id, hydrated,
        )));
    }

    for (index, id) in ids.iter().enumerate() {
        if seen_indices.contains(&index) {
            continue;
        }
        outcomes.push(ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            super::graph_error::batch_response_missing(
                AccountOperation::Hydrate,
                Some(ErrorScope::Message {
                    id: (id.0.clone()).into(),
                }),
                format!("Graph $batch returned no response for {}", id.0),
                replayable.get(index).copied().unwrap_or(false),
            ),
        )));
    }

    etags
}

fn hydrated_from_value(id: ObjectId, value: &Value, projection: Projection) -> HydratedObject {
    let kind = match projection {
        // The validator comes from the same body as the flags, exactly as the
        // Metadata fingerprint takes it (`@odata.etag`, else the change key),
        // so it is an `If-Match` precondition for these flags. Only complete
        // flags carry it: the lenient fallback (unreachable behind
        // `validate_flags_value`, kept total) reports `Unavailable`, so a
        // partial read can never become the guard for a write.
        Projection::FlagsOnly => match decode_complete_flags(value) {
            Ok(flags) => HydratedObjectKind::FlagsOnly {
                flags: flags.tokens(),
                version: graph_flags_version(value),
            },
            Err(_) => HydratedObjectKind::FlagsOnly {
                flags: flags_from_value(value),
                version: ServerVersion::Unavailable,
            },
        },
        // Graph's JSON message resource is not assembled RFC822, so the
        // body-bearing projections cannot honestly produce `RawMime`
        // here (the prior code minted a JSON blob, violating the
        // RawMime = RFC822-bytes contract). A3 has no per-item `$value`
        // fetch in the hydration path (that N+1 is A1's call), so these
        // projections degrade to `Metadata` (falling back to `FlagsOnly`
        // when the inventory entry cannot be built). The assembled bytes
        // come exclusively through the dedicated `open_raw_rfc822` read.
        Projection::Metadata
        | Projection::Headers
        | Projection::Preview(_)
        | Projection::TextOnly
        | Projection::Full
        | Projection::FullWithBlobs => metadata_or_flags(&id, value),
        _ => lenient_flags(value),
    };
    let blobs = value
        .get("attachments")
        .and_then(Value::as_array)
        .map(|attachments| {
            attachments
                .iter()
                .filter_map(|attachment| blob_handle_from_graph_attachment(&id, attachment))
                .collect()
        })
        .unwrap_or_default();

    HydratedObject { id, kind, blobs }
}

/// Build a `Metadata` kind from the Graph message JSON, falling back to
/// `FlagsOnly` when an inventory entry cannot be constructed. Shared by
/// the `Metadata` projection and the body-bearing projections that A3
/// degrades to metadata (the real body path is `open_raw_rfc822`).
fn metadata_or_flags(id: &ObjectId, value: &Value) -> HydratedObjectKind {
    // Use the requested mailbox to qualify a validated native parent.
    // Outlook users expect a bad parent to withhold membership, never to
    // make the message or its conversation appear in a different mailbox.
    let Some(folder) = super::wire_item::GraphItem::decode(value)
        .parent_folder
        .filter(|folder| super::foreign::valid_rest_mail_native(folder))
    else {
        return lenient_flags(value);
    };
    let requested = super::foreign::parse_message_id(id);
    let scope = CursorScope::FolderType {
        folder: FolderId(super::foreign::qualify_with_owner(
            requested.owner(),
            folder,
        )),
        ty: ObjectType::Email,
    };
    inventory_entry_from_value(&scope, value).map_or_else(
        || lenient_flags(value),
        |mut entry| {
            if let Some(owner) = requested.owner() {
                entry
                    .memberships
                    .push(MembershipScope::Owner(bifrost_types::PrincipalId(
                        owner.to_string(),
                    )));
            }
            HydratedObjectKind::Metadata(entry)
        },
    )
}

/// The degrade arms' `FlagsOnly`: flags read leniently, without the
/// completeness validation the `FlagsOnly` projection applies, so they carry
/// `Unavailable`. A version beside a possibly partial flag set would let a
/// caller-versioned write be admitted against flags it never saw.
fn lenient_flags(value: &Value) -> HydratedObjectKind {
    HydratedObjectKind::FlagsOnly {
        flags: flags_from_value(value),
        version: ServerVersion::Unavailable,
    }
}

/// The REST message validator as the Metadata fingerprint mints it, but only
/// one the caller-versioned flag door accepts: the `@odata.etag` annotation,
/// else the change key when the annotation is absent or unusable (`*`,
/// unquoted). A token the door would refuse is reported `Unavailable`.
fn graph_flags_version(value: &Value) -> ServerVersion {
    let item = super::wire_item::GraphItem::decode(value);
    let candidates = [
        item.etag.map(GraphETag::from_odata_annotation),
        item.change_key.map(super::inventory::graph_change_key_etag),
    ];
    candidates
        .into_iter()
        .flatten()
        .map(|etag| {
            ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                ObjectType::Email,
                etag.into_entity_tag(),
            )
        })
        .find(|version| {
            version
                .expected_etag(
                    bifrost_types::Protocol::Graph,
                    AccountOperation::UpdateFlags,
                    false,
                )
                .is_ok()
        })
        .unwrap_or(ServerVersion::Unavailable)
}

fn flags_from_value(value: &Value) -> FlagSet {
    let observed = super::wire_item::GraphItem::decode(value).flags;
    let mut flags = FlagSet::new();
    if observed.read.unwrap_or(false) {
        flags.insert(crate::account::flags::GraphFlag::Read.token());
    }
    if observed
        .status
        .is_some_and(|status| status.eq_ignore_ascii_case("flagged"))
    {
        flags.insert(crate::account::flags::GraphFlag::Flagged.token());
    }
    flags.extend(
        observed
            .categories
            .into_iter()
            .map(|category| crate::account::flags::GraphFlag::Category(category).token()),
    );
    flags
}

/// `$select` list for a hydration projection. Message fields only - see
/// `hydrate_url_for_id` for why this lane is mail-shaped by contract.
fn select_for_projection(projection: Projection) -> &'static str {
    match projection {
        Projection::FlagsOnly => "id,isRead,categories,flag,changeKey,parentFolderId",
        Projection::Metadata | Projection::Headers | Projection::Preview(_) => MESSAGE_SELECT,
        Projection::TextOnly | Projection::Full | Projection::FullWithBlobs => {
            "id,body,uniqueBody,attachments,isRead,categories,flag,changeKey,parentFolderId"
        }
        _ => "id,isRead,categories,flag,changeKey,parentFolderId",
    }
}

pub(crate) fn folder_destination(destination: MembershipScope) -> Option<FolderId> {
    match destination {
        MembershipScope::Folder(folder) => Some(folder),
        _ => None,
    }
}

/// Build the per-id Graph `/$batch` GET URL for hydration, decoding the
/// (possibly foreign-encoded) id to route to `/users/{owner}` vs `/me`.
/// Extracted so the routing is unit-testable without a live `$batch`.
///
/// Deliberately message-shaped for every id, even though this account also
/// establishes `ObjectType::CalendarEvent` and `ObjectType::Contact` cursor scopes.
/// `get_stream` is the MAIL hydration lane across this workspace: the
/// standalone calendar and contact account crates answer it with
/// `unsupported_stream(AccountOperation::Hydrate)`, the sync engine's only
/// internal callers are the mutation read-back paths (which hydrate ids the
/// caller just put through the mail mutation API at `FlagsOnly` /
/// `Metadata`), and calendar events and contacts are read through their own
/// typed surfaces instead - `calendar::get` by `EventId`, the contacts API
/// by contact id - which address `/events/{id}` and `/contacts/{id}`
/// themselves. An `ObjectId` carries no object-type marker, so this function
/// could not route by kind even if it wanted to; the contract is that
/// non-mail ids do not arrive here.
fn hydrate_url_for_id(
    account: &GraphAccount,
    id: &ObjectId,
    select: &str,
) -> Result<String, crate::error::GraphError> {
    let parsed = super::foreign::parse_message_id(id);
    let prefix = account
        .mailboxes
        .client_for_owner(parsed.owner())?
        .api_path_prefix();
    let enc_id = bifrost_net::url::encode_path_component(parsed.native_id());
    Ok(format!("{prefix}/messages/{enc_id}?$select={select}"))
}

/// Strict serde decoding is local to a correlated hydration answer. A sparse
/// delta cannot use this schema: rejecting its page would discard siblings and
/// bypass the id-less-value checkpoint barrier.
fn validate_flags_value(
    value: &Value,
) -> Result<(), (bifrost_types::ProtocolErrorKind, &'static str)> {
    decode_complete_flags(value).map(|_| ())
}

fn decode_complete_flags(
    value: &Value,
) -> Result<super::wire_item::CompleteFlags, (bifrost_types::ProtocolErrorKind, &'static str)> {
    use bifrost_types::ProtocolErrorKind::{MissingField, ParseFailed};
    // Serde's derived structs also accept positional arrays. Graph resources
    // are JSON objects; preserve the stricter wire-shape contract here.
    if !value.is_object() || value.get("flag").is_some_and(|flag| !flag.is_object()) {
        return Err((ParseFailed, "invalid flag observation object"));
    }
    super::wire_item::CompleteFlags::deserialize(value).map_err(|error| {
        // serde's missing-field diagnostic is distinct from wrong types/null.
        // Keep the public recovery taxonomy without exporting provider values.
        if error.to_string().starts_with("missing field ") {
            (MissingField, "missing flag observation field")
        } else {
            (ParseFailed, "invalid flag observation field")
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::PushMode;
    use crate::client::GraphClient;
    use crate::types::BatchResponseItem;
    use serde_json::json;

    #[test]
    fn hydration_rejects_out_of_range_batch_statuses() {
        for status in [0, 99, 1000, u16::MAX] {
            let mut outcomes = Vec::new();
            let etags = reconcile_hydration_responses(
                &[ObjectId("m1".into())],
                vec![BatchResponseItem {
                    id: "0".into(),
                    status,
                    headers: None,
                    body: None,
                    received: tokio::time::Instant::now(),
                }],
                Projection::FlagsOnly,
                &mut outcomes,
                &|_| None,
                &[true],
            );
            assert!(etags.is_empty());
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(&outcomes[0], ItemOutcome::Failed(f)
            if f.error.kind() == &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation,
            )));
        }
    }

    // Lives beside `flags_from_value` rather than the judge so the vocabulary
    // it pins is the real REST mapper's, not a hand-written observation.
    #[test]
    fn graph_flag_target_reads_complete_as_unflagged() {
        let observed = flags_from_value(&json!({ "flag": { "flagStatus": "complete" } }));
        assert_eq!(
            super::super::mutate::graph_flag_target(
                &ObjectId("m1".into()),
                &observed,
                &bifrost_types::FlagOp::Remove(["\\Flagged".to_string()].into_iter().collect())
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
    }

    /// A REST `FlagsOnly` success carries the validator from the same body,
    /// minted exactly as the Metadata fingerprint mints it, so it is the
    /// `If-Match` the caller-versioned flag door accepts; the change key
    /// stands in when the annotation is absent.
    #[test]
    fn rest_flags_only_carries_the_validator_from_its_body() {
        let id = ObjectId("m1".into());
        let annotated = json!({"id":"m1", "isRead":true, "flag":{"flagStatus":"notFlagged"}, "categories":[], "@odata.etag":"W/\"etag1\"", "changeKey":"CK1"});
        let change_key_only = json!({"id":"m1", "isRead":true, "flag":{"flagStatus":"notFlagged"}, "categories":[], "changeKey":"CK1"});
        for value in [annotated, change_key_only] {
            let HydratedObjectKind::FlagsOnly { version, .. } =
                hydrated_from_value(id.clone(), &value, Projection::FlagsOnly).kind
            else {
                panic!("expected FlagsOnly");
            };
            let scope = CursorScope::FolderType {
                folder: FolderId("inbox".into()),
                ty: ObjectType::Email,
            };
            let entry = inventory_entry_from_value(&scope, &value).expect("entry");
            assert_ne!(version, ServerVersion::Unavailable);
            assert_eq!(version, entry.fingerprint.server_version);
            assert!(
                version
                    .expected_etag(
                        bifrost_types::Protocol::Graph,
                        AccountOperation::UpdateFlags,
                        false
                    )
                    .is_ok()
            );
        }

        // An annotation the door refuses does not mask a usable change key,
        // and with no usable validator at all the version is `Unavailable`.
        let star = json!({"id":"m1", "isRead":true, "flag":{"flagStatus":"notFlagged"}, "categories":[], "@odata.etag":"*", "changeKey":"CK1"});
        let HydratedObjectKind::FlagsOnly { version, .. } =
            hydrated_from_value(id.clone(), &star, Projection::FlagsOnly).kind
        else {
            panic!("expected FlagsOnly");
        };
        assert_eq!(
            version,
            ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                ObjectType::Email,
                super::super::inventory::graph_change_key_etag("CK1").into_entity_tag(),
            )
        );
        let bare_star = json!({"id":"m1", "isRead":true, "flag":{"flagStatus":"notFlagged"}, "categories":[], "@odata.etag":"*"});
        let HydratedObjectKind::FlagsOnly { version, .. } =
            hydrated_from_value(id, &bare_star, Projection::FlagsOnly).kind
        else {
            panic!("expected FlagsOnly");
        };
        assert_eq!(version, ServerVersion::Unavailable);
    }

    #[test]
    fn rest_flags_only_requires_every_modeled_field() {
        use bifrost_types::ProtocolErrorKind::{MissingField, ParseFailed};
        let valid = json!({"id":"m1", "isRead":false, "flag":{"flagStatus":"complete"}, "categories":[], "@odata.etag":"etag"});
        let mut cases = Vec::new();
        for (field, kind) in [
            ("isRead", MissingField),
            ("flag", MissingField),
            ("categories", MissingField),
        ] {
            let mut v = valid.clone();
            v.as_object_mut().unwrap().remove(field);
            cases.push((v, kind));
        }
        for (field, value) in [
            ("isRead", json!("false")),
            ("flag", json!({"flagStatus":"unknown"})),
            ("categories", json!([1])),
        ] {
            let mut v = valid.clone();
            v[field] = value;
            cases.push((v, ParseFailed));
        }
        for (value, expected) in cases {
            let mut outcomes = Vec::new();
            let etags = reconcile_hydration_responses(
                &[ObjectId("m1".into())],
                vec![BatchResponseItem {
                    id: "0".into(),
                    status: 200,
                    headers: None,
                    body: Some(value),
                    received: tokio::time::Instant::now(),
                }],
                Projection::FlagsOnly,
                &mut outcomes,
                &|_| None,
                &[true; 1],
            );
            assert!(etags.is_empty());
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(&outcomes[0], ItemOutcome::Failed(f)
                    if f.error.kind() == &bifrost_types::AccountErrorKind::Protocol(expected)));
        }
        let mut outcomes = Vec::new();
        let etags = reconcile_hydration_responses(
            &[ObjectId("m1".into())],
            vec![BatchResponseItem {
                id: "0".into(),
                status: 200,
                headers: None,
                body: Some(valid),
                received: tokio::time::Instant::now(),
            }],
            Projection::FlagsOnly,
            &mut outcomes,
            &|_| None,
            &[true; 1],
        );
        assert_eq!(etags.len(), 1);
        assert!(matches!(&outcomes[0], ItemOutcome::Succeeded(_)));
    }

    fn ok_response(id: &str, message_id: &str) -> BatchResponseItem {
        BatchResponseItem {
            id: id.to_string(),
            status: 200,
            headers: None,
            body: Some(json!({ "id": message_id, "parentFolderId": "inbox" })),
            received: tokio::time::Instant::now(),
        }
    }

    #[test]
    fn rest_hydration_rejects_an_uncorrelated_body_before_harvesting_etags() {
        let ids = [
            ObjectId("m0".into()),
            ObjectId("shared@example.com\u{1f}m1".into()),
            ObjectId("m2".into()),
        ];
        for projection in [Projection::Metadata, Projection::FlagsOnly] {
            let response = |index: &str, body_id: Option<&str>| {
                let mut item = ok_response(index, "unused");
                let mut body = json!({
                    "parentFolderId": "inbox",
                    "isRead": true,
                    "flag": {"flagStatus": "flagged"},
                    "categories": [],
                    "changeKey": format!("CK{index}"),
                });
                if let Some(body_id) = body_id {
                    body["id"] = json!(body_id);
                }
                item.body = Some(body);
                item
            };
            let mut outcomes = Vec::new();
            let etags = reconcile_hydration_responses(
                &ids,
                vec![
                    response("0", Some("stranger")),
                    response("1", Some("m1")),
                    response("2", None),
                ],
                projection,
                &mut outcomes,
                &|_| None,
                &[true; 3],
            );

            assert_eq!(etags.len(), 1);
            assert_eq!(etags[0].0, ids[1].0);
            let [
                ItemOutcome::Failed(wrong),
                ItemOutcome::Succeeded(matching),
                ItemOutcome::Failed(missing),
            ] = outcomes.as_slice()
            else {
                panic!("expected two failed legs and one success: {outcomes:?}");
            };
            assert_eq!(matching.output.id, ids[1]);
            for (failure, id) in [(wrong, &ids[0]), (missing, &ids[2])] {
                assert_eq!(&failure.item, id);
                assert_eq!(
                    failure.error.kind(),
                    &bifrost_types::AccountErrorKind::Protocol(
                        bifrost_types::ProtocolErrorKind::ContractViolation
                    )
                );
            }
        }
    }

    fn outcome_id(outcome: &ItemOutcome<HydratedObject>) -> String {
        match outcome {
            ItemOutcome::Succeeded(success) => success.item.0.clone(),
            ItemOutcome::Failed(failure) => failure.item.0.clone(),
            ItemOutcome::Uncertain(uncertain) => uncertain.item.0.clone(),
        }
    }

    /// Graph is documented to return FEWER `$batch` responses than
    /// requests under partial failure or throttling. The unanswered ids
    /// must still reach the consumer on exactly one lane, and must arrive
    /// as a retryable `Protocol(PartialResponse)`: a GET is idempotent and
    /// the omission says nothing about the resource, so a terminal
    /// contract violation would drop the id for good.
    #[test]
    fn unanswered_hydration_ids_are_retryable_partial_responses() {
        let ids = vec![
            ObjectId("m0".to_string()),
            ObjectId("m1".to_string()),
            ObjectId("m2".to_string()),
        ];
        let mut outcomes = Vec::new();
        let etags = reconcile_hydration_responses(
            &ids,
            vec![ok_response("1", "m1")],
            Projection::Metadata,
            &mut outcomes,
            &|_| None,
            &vec![true; ids.len()],
        );

        assert!(etags.is_empty());
        assert_eq!(outcomes.len(), 3);
        let mut reported: Vec<String> = outcomes.iter().map(outcome_id).collect();
        reported.sort();
        assert_eq!(reported, vec!["m0", "m1", "m2"]);

        for outcome in &outcomes {
            match outcome {
                ItemOutcome::Succeeded(success) => assert_eq!(success.item.0, "m1"),
                ItemOutcome::Failed(failure) => {
                    assert!(matches!(
                        failure.error.kind(),
                        bifrost_types::AccountErrorKind::Protocol(
                            bifrost_types::ProtocolErrorKind::PartialResponse
                        )
                    ));
                    assert!(failure.error.recovery().is_retryable());
                }
                ItemOutcome::Uncertain(_) => panic!("hydration has no uncertain lane"),
            }
        }
    }

    /// A response id that is not a submitted index is DISCARDED, not
    /// turned into an `ObjectId`. Minting one would hand the consumer an
    /// id it never asked for while the id it did ask for stays silently
    /// unanswered.
    #[test]
    fn out_of_range_and_unparsable_hydration_response_ids_are_discarded() {
        let ids = vec![ObjectId("m0".to_string())];
        let mut outcomes = Vec::new();
        reconcile_hydration_responses(
            &ids,
            vec![
                ok_response("7", "stranger"),
                ok_response("not-a-number", "stranger"),
            ],
            Projection::Metadata,
            &mut outcomes,
            &|_| None,
            &vec![true; ids.len()],
        );

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcome_id(&outcomes[0]), "m0");
        assert!(matches!(outcomes[0], ItemOutcome::Failed(_)));
    }

    /// A repeated response id answers a lane slot that is already
    /// claimed. Accepting it would emit two outcomes for one submitted id
    /// and break the one-outcome-per-id contract the batch model rests on.
    #[test]
    fn duplicate_hydration_response_ids_yield_one_outcome() {
        let ids = vec![ObjectId("m0".to_string())];
        let mut outcomes = Vec::new();
        reconcile_hydration_responses(
            &ids,
            vec![ok_response("0", "m0"), ok_response("0", "m0")],
            Projection::Metadata,
            &mut outcomes,
            &|_| None,
            &vec![true; ids.len()],
        );

        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0], ItemOutcome::Succeeded(_)));
    }

    #[test]
    fn hydrate_routes_foreign_id_to_owner_and_primary_to_me() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let foreign_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        // A foreign-scope mint encodes the owner into the message id; the
        // request site decodes it back to `/users/{owner}/messages/{native}`.
        let foreign_id = super::super::foreign::encode_message_id(&foreign_scope, "AAMkmsg");
        assert_eq!(
            hydrate_url_for_id(&account, &foreign_id, "id").expect("configured"),
            "/users/shared%40contoso.com/messages/AAMkmsg?$select=id"
        );
        // A primary id stays bare and routes through `/me`.
        let primary_id = ObjectId("AAMkmsg".to_string());
        assert_eq!(
            hydrate_url_for_id(&account, &primary_id, "id").expect("primary"),
            "/me/messages/AAMkmsg?$select=id"
        );
    }

    /// A stale shared-mailbox id costs ITSELF a hydration outcome and
    /// nothing else. `fetch_batch` used to `?` the URL-construction error
    /// out of the chunk builder, which discarded the valid REST siblings
    /// AND the EWS outcomes already fetched for the same chunk - a
    /// per-request answer on a per-item surface, the mistake the `$batch`
    /// reconcilers had to unlearn once already.
    ///
    /// The routing split is what is pinned here; the round trip the
    /// routable half then makes is pinned separately through the
    /// `GraphClient` REST seam.
    #[test]
    fn a_stale_foreign_id_is_split_out_and_its_siblings_still_route() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let live_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let stale_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("gone@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let ids = [
            ObjectId("AAMkprimary".to_string()),
            super::super::foreign::encode_message_id(&stale_scope, "AAMkstale"),
            super::super::foreign::encode_message_id(&live_scope, "AAMkshared"),
        ];
        let (routable, rejected) = super::super::batch_routing::partition_routable(&ids, |id| {
            hydrate_url_for_id(&account, id, "id")
        });
        let urls: Vec<&str> = routable.iter().map(|(_, url)| url.as_str()).collect();
        assert_eq!(
            urls,
            [
                "/me/messages/AAMkprimary?$select=id",
                "/users/shared%40contoso.com/messages/AAMkshared?$select=id"
            ]
        );
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].0, ids[1]);

        // And the outcome the rejected id gets names the message, so the
        // consumer can tell which id it must stop pulling.
        let (id, error) = rejected.into_iter().next().expect("one rejection");
        let account_error = into_account_error(
            error,
            GraphErrorContext::graph(AccountOperation::Hydrate).with_scope(ErrorScope::Message {
                id: (id.0.clone()).into(),
            }),
        );
        assert!(matches!(
            account_error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert_eq!(
            account_error.scope(),
            Some(&ErrorScope::Message {
                id: (id.0.clone()).into()
            })
        );
    }

    /// A chunk whose shared mailbox is under a long hold: the held
    /// mailbox's ids fail locally in the failed lane, the primary's id is
    /// still sent and answered, and the stream does not terminate.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_held_mailbox_fails_its_own_ids_and_the_stream_goes_on() {
        let client = GraphClient::new("token");
        client.script_rest([crate::client::ScriptedRestResponse::json(
            StatusCode::OK,
            serde_json::json!({"responses": [
                {"id": "0", "status": 200, "body": {"id": "AAMkprimary"}}
            ]}),
        )]);
        let account = GraphAccount::new_for_tests_with_shared(
            client.clone(),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let shared = account
            .mailboxes
            .shared_client("shared@contoso.com")
            .expect("configured")
            .clone();
        let now = tokio::time::Instant::now();
        shared
            .mailbox_hold(&shared.mailbox_budget())
            .expect("attached")
            .record(
                bifrost_net::HoldDeadline::from_instant(
                    now + std::time::Duration::from_secs(60),
                    std::time::SystemTime::now(),
                    now,
                ),
                bifrost_net::HoldKind::RateLimited,
            );
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let held_id = super::super::foreign::encode_message_id(&scope, "AAMkshared");
        let ids = vec![ObjectId("AAMkprimary".to_string()), held_id.clone()];
        let events: Vec<_> = get_stream(
            account,
            Box::pin(futures::stream::iter(ids)),
            Projection::Metadata,
        )
        .collect()
        .await;
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, SyncEvent::Terminated(_))),
            "a mailbox hold does not end the stream"
        );
        let items: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                SyncEvent::Batch(batch) => Some(batch.items.iter()),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(items.len(), 2, "one outcome per id");
        let held = items
            .iter()
            .find_map(|item| match item {
                ItemOutcome::Failed(failure) if failure.item == held_id => Some(failure),
                _ => None,
            })
            .expect("the held id is a failed read");
        assert!(held.error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::Unsent
        )));
        assert_eq!(
            client.wire_attempts(),
            1,
            "only the primary envelope was sent"
        );
    }

    fn ews_item() -> crate::ews::EwsItem {
        crate::ews::EwsItem {
            parent_folder_id: None,
            wire_kind: "Message".to_string(),
            item_id: "AAMkItem=".to_string(),
            change_key: Some("CK1".to_string()),
            subject: Some("Company Policy".to_string()),
            sender_email: Some("hr@contoso.com".to_string()),
            sender_name: Some("HR".to_string()),
            received_at: Some("2026-03-01T10:30:00Z".to_string()),
            body_preview: None,
            body_html: Some("<p>Read this</p>".to_string()),
            is_read: crate::ews::Observed::Value(true),
            flag_status: crate::ews::Observed::Absent,
            categories: crate::ews::Observed::Absent,
            threading: Default::default(),
            item_class: "IPM.Note".to_string(),
            to_recipients: Vec::new(),
            cc_recipients: Vec::new(),
            attachments: vec![
                crate::ews::EwsAttachment {
                    attachment_id: "AAMkAtt1=".to_string(),
                    name: Some("policy.pdf".to_string()),
                    content_type: Some("application/pdf".to_string()),
                    size: Some(2048),
                    is_inline: false,
                    is_item: false,
                },
                crate::ews::EwsAttachment {
                    attachment_id: "AAMkAtt2=".to_string(),
                    name: Some("Forwarded".to_string()),
                    content_type: None,
                    size: None,
                    is_inline: false,
                    is_item: true,
                },
            ],
        }
    }

    /// The EWS arm projects into the SAME `HydratedObject` shape the Graph
    /// REST arm does: `Metadata` for the body-bearing projections (never
    /// `RawMime`, which must be assembled RFC822), `FlagsOnly` for
    /// `FlagsOnly`, and one blob handle per attachment descriptor.
    #[test]
    fn ews_get_item_projects_into_the_graph_hydrated_shape() {
        let folder = FolderId("AAMkPF=".to_string());
        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let item = ews_item();

        for projection in [Projection::Metadata, Projection::Headers, Projection::Full] {
            let hydrated = hydrated_from_ews_item(
                id.clone(),
                &item,
                &folder,
                "content@contoso.com",
                projection,
            )
            .unwrap();
            // The hydrated id is the folder-qualified id the caller asked
            // for, identical to the inventory entry's.
            assert_eq!(hydrated.id, id);
            match &hydrated.kind {
                HydratedObjectKind::Metadata(entry) => {
                    assert_eq!(entry.id, id);
                    assert!(entry.memberships.contains(&MembershipScope::Folder(
                        super::super::foreign::public_folder_id(&folder.0)
                    )));
                    assert!(entry.memberships.contains(&MembershipScope::Owner(
                        bifrost_types::PrincipalId("content@contoso.com".to_string())
                    )));
                }
                other => panic!("expected Metadata for {projection:?}, got {other:?}"),
            }
            // Attachment metadata rides out as blob handles; the bytes come
            // through `open_blob` (EWS GetAttachment).
            assert_eq!(hydrated.blobs.len(), 2);
            // EWS has no byte-range attachment form.
            assert!(
                hydrated
                    .blobs
                    .iter()
                    .all(|b| !b.capabilities.supports_range)
            );
            assert_eq!(hydrated.blobs[0].size, Some(2048));
            assert_eq!(
                hydrated.blobs[0].content_type.as_deref(),
                Some("application/pdf")
            );
        }

        let flags = hydrated_from_ews_item(
            id.clone(),
            &item,
            &folder,
            "content@contoso.com",
            Projection::FlagsOnly,
        )
        .unwrap();
        match flags.kind {
            HydratedObjectKind::FlagsOnly { flags, version } => {
                assert!(flags.contains("\\seen"));
                assert_eq!(flags.len(), 1);
                // No caller-versioned door enforces a public-folder version.
                assert_eq!(version, ServerVersion::Unavailable);
            }
            other => panic!("expected FlagsOnly, got {other:?}"),
        }
    }

    /// An EWS `FlagsOnly` success is the item's WHOLE modeled flag state, in
    /// the vocabulary the REST mapper writes: flagged and categories ride
    /// with the read bit, and `Complete` is not flagged.
    #[test]
    fn ews_flags_only_carries_flagged_and_categories() {
        use crate::ews::Observed;
        let folder = FolderId("AAMkPF=".to_string());
        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let mut item = ews_item();
        item.is_read = Observed::Value(false);
        item.flag_status = Observed::Value("Flagged".to_string());
        item.categories = Observed::Value(vec!["Work".to_string(), " Spaced ".to_string()]);
        let hydrated =
            hydrated_from_ews_item(id.clone(), &item, &folder, "c@x", Projection::FlagsOnly)
                .unwrap();
        let HydratedObjectKind::FlagsOnly { flags, .. } = hydrated.kind else {
            panic!("expected FlagsOnly");
        };
        let expected: FlagSet = ["\\flagged", "category:Work", "category: Spaced "]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(flags, expected);

        item.flag_status = Observed::Value("Complete".to_string());
        assert!(!ews_complete_flags(&item).unwrap().contains("\\flagged"));
    }

    /// The EWS twin of `rest_flags_only_requires_every_modeled_field`: a
    /// `FlagsOnly` success must never report an unknown read bit as unread or
    /// a status-less flag as unset. Absent `Flag` / `Categories` are EWS's
    /// spelling of "none" and stay legal.
    #[test]
    fn ews_flags_only_requires_usable_flag_evidence() {
        use crate::ews::Observed;
        use bifrost_types::ProtocolErrorKind::{MissingField, ParseFailed};
        let base = ews_item();
        assert!(
            ews_complete_flags(&base).is_ok(),
            "absent Flag/Categories is none"
        );
        let mutate = |case: usize, item: &mut crate::ews::EwsItem| match case {
            0 => item.is_read = Observed::Absent,
            1 => item.is_read = Observed::Malformed,
            2 => item.flag_status = Observed::Malformed,
            3 => item.flag_status = Observed::Value("Bogus".into()),
            _ => item.categories = Observed::Malformed,
        };
        let kinds = [
            MissingField,
            ParseFailed,
            ParseFailed,
            ParseFailed,
            ParseFailed,
        ];
        for (case, kind) in kinds.into_iter().enumerate() {
            let mut item = base.clone();
            mutate(case, &mut item);
            assert_eq!(ews_complete_flags(&item).map_err(|(k, _)| k), Err(kind));
            // The body-bearing projections never fail over flag evidence.
            let folder = FolderId("AAMkPF=".to_string());
            let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
            assert!(
                hydrated_from_ews_item(id, &item, &folder, "c@x", Projection::Metadata).is_ok()
            );
        }
    }

    #[tokio::test]
    async fn public_folder_ids_partition_onto_the_ews_arm() {
        let account =
            GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
        let folder = FolderId("AAMkPF=".to_string());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".to_string(),
                    public_folder_mailbox: Some("pf@contoso.com".to_string()),
                },
            )
            .await;

        let public = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let primary = ObjectId("AAMkmsg".to_string());
        // Missing routing does not change the encoded public identity.
        let unknown = super::super::foreign::encode_public_item_id(
            &FolderId("AAMkOther=".to_string()),
            "AAMkItem=",
        );

        let (ews, rest) = partition_ews_ids(&[public.clone(), primary.clone(), unknown.clone()]);
        assert_eq!(
            ews,
            vec![(public, folder), (unknown, FolderId("AAMkOther=".into()))]
        );
        assert_eq!(rest, vec![primary]);
    }

    /// A3: Graph hydration body projections no longer mint a JSON
    /// `RawMime` (the prior contract violation). They degrade to
    /// `Metadata` (or `FlagsOnly` on the fallback path), never
    /// `RawMime`. Asserting the exact degraded variant records the
    /// stopgap as a deliberate contract, not an accident. The assembled
    /// bytes come exclusively through `open_raw_rfc822`.
    #[test]
    fn hydration_body_projection_degrades_to_metadata() {
        let value = json!({
            "id": "AAMkmessage",
            "parentFolderId": "inbox",
            "isRead": true,
            "changeKey": "CK1"
        });

        for projection in [Projection::Headers, Projection::Full] {
            let hydrated =
                hydrated_from_value(ObjectId("AAMkmessage".to_string()), &value, projection);
            match hydrated.kind {
                HydratedObjectKind::Metadata(_) => {}
                other => panic!("expected Metadata for {projection:?}, got {other:?}"),
            }
        }

        // Fallback path: a value with no `id` cannot build an inventory
        // entry, so it degrades to `FlagsOnly` - still never `RawMime`.
        // Its flags are read leniently, so even with a change key in the
        // body it carries no version a caller-versioned write could trust.
        let no_id = json!({ "parentFolderId": "inbox", "isRead": false, "changeKey": "CK1" });
        let hydrated =
            hydrated_from_value(ObjectId("missing".to_string()), &no_id, Projection::Headers);
        assert!(matches!(
            hydrated.kind,
            HydratedObjectKind::FlagsOnly {
                version: ServerVersion::Unavailable,
                ..
            }
        ));
    }

    #[test]
    fn metadata_projection_preserves_the_shared_mailbox_owner() {
        let foreign_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let outer = super::super::foreign::encode_message_id(&foreign_scope, "AAMkmsg");
        let value = json!({
            "id": "AAMkmsg",
            "parentFolderId": "inbox",
            "changeKey": "CK1"
        });

        let hydrated = hydrated_from_value(outer.clone(), &value, Projection::Metadata);
        assert_eq!(hydrated.id, outer);
        match hydrated.kind {
            HydratedObjectKind::Metadata(entry) => {
                assert_eq!(entry.id, outer);
                assert_eq!(
                    entry.memberships,
                    vec![
                        MembershipScope::Folder(super::super::foreign::encode_foreign(
                            "shared@contoso.com",
                            "inbox"
                        )),
                        MembershipScope::Owner(bifrost_types::PrincipalId(
                            "shared@contoso.com".to_string()
                        )),
                    ]
                );
            }
            other => panic!("expected Metadata, got {other:?}"),
        }
    }

    #[test]
    fn rest_hydration_with_an_unroutable_parent_omits_metadata() {
        for requested in [
            ObjectId("m1".into()),
            ObjectId("shared@example.com\u{1f}m1".into()),
        ] {
            for parent in ["other@example.com\u{1f}inbox", "folder\u{1e}id", ""] {
                let value = json!({
                    "id": "m1",
                    "conversationId": "thread",
                    "parentFolderId": parent,
                    "isRead": true,
                });
                let HydratedObjectKind::FlagsOnly { flags, version } =
                    metadata_or_flags(&requested, &value)
                else {
                    panic!("invalid parent projected as metadata: {parent:?}");
                };
                assert!(flags.contains("\\seen"));
                assert_eq!(version, ServerVersion::Unavailable);
            }
        }
    }

    #[test]
    fn metadata_projects_only_routable_message_and_conversation_ids() {
        for invalid in ["shared@example.com\u{1f}id", "folder\u{1e}id", ""] {
            let requested = ObjectId("m1".into());
            let invalid_message = json!({"id": invalid, "parentFolderId": "inbox"});
            assert!(matches!(
                metadata_or_flags(&requested, &invalid_message),
                HydratedObjectKind::FlagsOnly {
                    version: ServerVersion::Unavailable,
                    ..
                }
            ));
            let invalid_conversation = json!({
                "id": "m1", "conversationId": invalid, "parentFolderId": "inbox"
            });
            let HydratedObjectKind::Metadata(entry) =
                metadata_or_flags(&requested, &invalid_conversation)
            else {
                panic!("the valid message remains readable");
            };
            assert_eq!(entry.id, requested);
            assert_eq!(entry.thread_id, None);
        }
    }

    #[test]
    fn flags_only_maps_graph_state_onto_the_canonical_vocabulary() {
        let value = json!({
            "isRead": true,
            "flag": { "flagStatus": "flagged" },
            "categories": ["Work", "Urgent"]
        });
        let flags = flags_from_value(&value);
        assert!(flags.contains("\\seen"));
        assert!(flags.contains("\\flagged"));
        assert!(flags.contains("category:Work"));
        assert!(flags.contains("category:Urgent"));
        assert_eq!(flags.len(), 4);
    }

    #[test]
    fn only_the_flagged_status_becomes_the_starred_flag() {
        // Graph's `flagStatus` is a three-value enum; `complete` means the
        // follow-up was finished, not that the message is starred.
        for status in ["notFlagged", "complete"] {
            let value = json!({ "flag": { "flagStatus": status } });
            assert!(
                !flags_from_value(&value).contains("\\flagged"),
                "flagStatus {status} must not map to \\flagged"
            );
        }
        // The read side is case-insensitive on the token.
        let value = json!({ "flag": { "flagStatus": "Flagged" } });
        assert!(flags_from_value(&value).contains("\\flagged"));
    }

    #[test]
    fn absent_fields_produce_no_flags() {
        assert!(flags_from_value(&json!({ "id": "m1" })).is_empty());
        assert!(flags_from_value(&json!({ "isRead": false })).is_empty());
    }

    #[test]
    fn every_projection_selects_the_parent_folder() {
        // `metadata_or_flags` rebuilds the membership scope from
        // `parentFolderId`. A metadata projection needs it to report
        // folder membership.
        for projection in [
            Projection::FlagsOnly,
            Projection::Metadata,
            Projection::Headers,
            Projection::Full,
            Projection::FullWithBlobs,
            Projection::TextOnly,
        ] {
            assert!(
                select_for_projection(projection).contains("parentFolderId"),
                "{projection:?} select lacks parentFolderId"
            );
        }
    }

    #[test]
    fn metadata_select_explicitly_requests_the_change_key() {
        // `changeKey` is the documented message concurrency token. Keep it
        // explicit rather than making the whole If-Match chain depend on an
        // OData annotation Graph happens to include.
        assert!(MESSAGE_SELECT.contains("changeKey"));
        assert!(select_for_projection(Projection::FlagsOnly).contains("changeKey"));
        assert!(select_for_projection(Projection::Full).contains("changeKey"));

        assert_eq!(
            graph_etag(&json!({ "@odata.etag": "W/\"CK1\"" })).as_deref(),
            Some("W/\"CK1\"")
        );
    }

    #[test]
    fn folder_destination_accepts_only_folder_memberships() {
        assert_eq!(
            folder_destination(MembershipScope::Folder(FolderId("inbox".to_string()))),
            Some(FolderId("inbox".to_string()))
        );
        assert_eq!(
            folder_destination(MembershipScope::Owner(bifrost_types::PrincipalId(
                "shared@contoso.com".to_string()
            ))),
            None
        );
    }

    /// The hydration lane is mail-shaped for EVERY projection and every id
    /// shape, and that is the contract rather than an oversight: `get_stream`
    /// is the mail hydration lane (caldav/carddav answer it
    /// `unsupported`, the engine drives it only from mutation read-back on
    /// mail ids), and calendar/contact objects are read through their own
    /// typed surfaces. An `ObjectId` carries no type marker, so nothing here
    /// could route by scope kind; this pins the answer so a future reader
    /// does not have to re-derive it, and fails loudly if someone starts
    /// mixing event or contact fields into a lane that cannot address them.
    #[test]
    fn every_hydration_projection_selects_message_fields_on_a_messages_url() {
        let account =
            GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::GraphSubscriptions);
        for projection in [
            Projection::FlagsOnly,
            Projection::Metadata,
            Projection::Headers,
            Projection::Preview(1024),
            Projection::TextOnly,
            Projection::Full,
            Projection::FullWithBlobs,
        ] {
            let select = select_for_projection(projection);
            assert!(
                select.starts_with("id,") || select == "id",
                "{projection:?} selects {select}"
            );
            for event_or_contact_only in
                ["start", "end", "attendees", "givenName", "emailAddresses"]
            {
                assert!(
                    !select.contains(event_or_contact_only),
                    "{projection:?} selects the non-mail field {event_or_contact_only}: {select}"
                );
            }
            let url = hydrate_url_for_id(&account, &ObjectId("AAMk".to_string()), select)
                .expect("primary id routes");
            assert!(
                url.starts_with("/me/messages/"),
                "{projection:?} hydrates from {url}"
            );
        }
    }

    #[test]
    fn hydration_url_percent_encodes_the_native_id_and_keeps_the_select() {
        let account =
            GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::GraphSubscriptions);
        let url = hydrate_url_for_id(&account, &ObjectId("AAMk/GI2=".to_string()), "id,changeKey")
            .expect("primary");
        assert!(!url.contains("AAMk/GI2="), "unencoded id in {url}");
        assert!(url.ends_with("?$select=id,changeKey"), "{url}");
    }

    #[tokio::test]
    async fn an_unrouted_public_item_requires_refresh_without_rest_io() {
        let client = GraphClient::new("token");
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::EwsStreaming);
        let folder = FolderId("AAMkPF=".into());
        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let (ews, rest) = partition_ews_ids(std::slice::from_ref(&id));
        assert!(rest.is_empty());
        let outcomes = fetch_ews_outcomes(&account, &ews, Projection::FlagsOnly).await;
        let [ItemOutcome::Failed(failure)] = outcomes.as_slice() else {
            panic!("missing routing must fail per item: {outcomes:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert!(failure.error.recovery().is_retryable());
        assert!(client.take_rest_requests().is_empty());

        // After a complete discovery pass that did not restore the route,
        // the item stops retrying and is reported gone.
        account.public_folders.set_discovery_complete(true);
        let outcomes = fetch_ews_outcomes(&account, &ews, Projection::FlagsOnly).await;
        let [ItemOutcome::Failed(failure)] = outcomes.as_slice() else {
            panic!("missing routing must fail per item: {outcomes:?}");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
        );
        assert!(!failure.error.recovery().is_retryable());
        assert!(client.take_rest_requests().is_empty());
    }

    // ── Class-conditional EWS hydration ─────────────────────

    /// A `GetItem` SOAP answer for `AAMkItem=` of the given class. The
    /// element name matters: the parser switches item-collection state on
    /// it.
    fn get_item_soap(element: &str, item_class: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="utf-8"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">
  <s:Body>
    <m:GetItemResponse xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"
                       xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types">
      <m:ResponseMessages>
        <m:GetItemResponseMessage ResponseClass="Success">
          <m:ResponseCode>NoError</m:ResponseCode>
          <m:Items>
            <t:{element}>
              <t:ItemId Id="AAMkItem=" ChangeKey="CK1"/>
              <t:ItemClass>{item_class}</t:ItemClass>
              <t:IsRead>false</t:IsRead>
            </t:{element}>
          </m:Items>
        </m:GetItemResponseMessage>
      </m:ResponseMessages>
    </m:GetItemResponse>
  </s:Body>
</s:Envelope>"#
        )
    }

    /// Through the real batch door: a `FlagsOnly` answer with no read bit is
    /// one per-item `MissingField` failure stamped as the EWS answer it was,
    /// while neutral `Metadata` retries and projects the complete response.
    #[tokio::test]
    async fn ews_flags_only_without_a_read_bit_fails_per_item_as_ews() {
        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use std::sync::Arc;

        let complete = get_item_soap("Message", "IPM.Note");
        let missing = complete.replace("<t:IsRead>false</t:IsRead>", "");
        let script =
            ScriptedDispatch::new([missing.clone(), missing, complete.clone()].map(|answer| {
                Canned::Response {
                    status: StatusCode::OK,
                    headers: HeaderMap::new(),
                    body: Bytes::from(answer),
                }
            }));
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let folder = FolderId("AAMkPF=".to_string());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".to_string(),
                    public_folder_mailbox: None,
                },
            )
            .await;
        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let target = [(id.clone(), folder.clone())];

        let flags = fetch_ews_outcomes(&account, &target, Projection::FlagsOnly).await;
        let [ItemOutcome::Failed(failure)] = flags.as_slice() else {
            panic!("one per-item failure: {flags:?}");
        };
        assert_eq!(failure.item, id);
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::MissingField
            )
        );
        assert_eq!(failure.error.protocol(), Some(bifrost_types::Protocol::Ews));

        let metadata = fetch_ews_outcomes(&account, &target, Projection::Metadata).await;
        let [ItemOutcome::Succeeded(success)] = metadata.as_slice() else {
            panic!("expected hydrated metadata: {metadata:?}");
        };
        let HydratedObjectKind::Metadata(entry) = &success.output.kind else {
            panic!("expected Metadata projection");
        };
        let item = crate::ews::parse_get_item_response(&complete).expect("complete reply");
        let expected = super::super::public_folder::item_to_inventory_entry(
            &item,
            &folder,
            "content@contoso.com",
        );
        assert_eq!(entry.fingerprint, expected.fingerprint);
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        let retry = std::str::from_utf8(requests[2].body.as_deref().unwrap()).unwrap();
        assert!(retry.contains(r#"FieldURI="message:IsRead""#));
    }

    /// Through the real batch door at the projection destroy read-back uses:
    /// a correlated `ErrorItemNotFound` stays an ordinary hydration
    /// `NotFound(Message)`, answered by the server, yet carries the ambiguity
    /// that keeps an uncertain destroy from being settled on it.
    #[tokio::test]
    async fn a_correlated_ews_item_not_found_is_ambiguous_absence() {
        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use std::sync::Arc;

        let answer = r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorItemNotFound</m:ResponseCode></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#;
        let script = ScriptedDispatch::new((0..2).map(|_| Canned::Response {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Bytes::from(answer),
        }));
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let folder = FolderId("AAMkPF=".to_string());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".to_string(),
                    public_folder_mailbox: None,
                },
            )
            .await;
        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let target = [(id.clone(), folder)];

        let outcomes = fetch_ews_outcomes(&account, &target, Projection::Metadata).await;
        let [ItemOutcome::Failed(failure)] = outcomes.as_slice() else {
            panic!("one per-item failure: {outcomes:?}");
        };
        assert_eq!(failure.item, id);
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
        );
        assert!(failure.error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Attempt(attempt)
                if attempt.transmission_state == bifrost_types::TransmissionState::Acknowledged
        )));
        assert!(
            !failure
                .error
                .permits_absence_inference(bifrost_types::ResourceKind::Message)
        );
    }

    fn ews_item_of_class(item_id: &str, item_class: &str) -> crate::ews::EwsItem {
        let mut item = ews_item();
        item.item_id = item_id.to_string();
        item.item_class = item_class.to_string();
        item
    }

    /// Drive the real batch hydration door against a scripted EWS transport
    /// and return the SOAP body that reached the wire, plus whether the
    /// outcome succeeded.
    async fn ews_hydrate_request_body(
        folder_class: Option<&str>,
        known_item: Option<crate::ews::EwsItem>,
        response: &str,
    ) -> (String, bool) {
        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use std::sync::Arc;

        let script = ScriptedDispatch::new((0..2).map(|_| Canned::Response {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Bytes::from(response.to_string()),
        }));
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);

        let folder = FolderId("AAMkPF=".to_string());
        account
            .seed_public_folder_meta_for_tests(
                folder.clone(),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "content@contoso.com".to_string(),
                    public_folder_mailbox: Some("pf@contoso.com".to_string()),
                },
                crate::account::public_folder::PublicFolderMeta {
                    display_name: "Notices".to_string(),
                    folder_class: folder_class.map(str::to_string),
                    parent: None,
                    effective_rights: crate::ews::EwsEffectiveRights::default(),
                },
            )
            .await;
        if let Some(item) = known_item {
            // Exactly what the inventory / poll walk records.
            account
                .public_folders
                .record_public_item_classes(&folder, std::slice::from_ref(&item))
                .await;
        }

        let id = super::super::foreign::encode_public_item_id(&folder, "AAMkItem=");
        let mut outcomes = Vec::new();
        for projection in [Projection::Metadata, Projection::FlagsOnly] {
            outcomes.extend(
                fetch_ews_outcomes(&account, &[(id.clone(), folder.clone())], projection).await,
            );
        }
        for outcome in &outcomes {
            if let ItemOutcome::Failed(failure) = outcome {
                assert!(matches!(
                    failure.error.kind(),
                    bifrost_types::AccountErrorKind::Unsupported(AccountOperation::Hydrate)
                ));
            }
        }
        assert_eq!(
            outcomes.len(),
            2,
            "one outcome per pulled id and projection"
        );
        let succeeded = outcomes
            .iter()
            .all(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)));

        let requests = script.requests();
        assert_eq!(requests.len(), 2, "one GetItem per item and projection");
        let flags_body =
            std::str::from_utf8(requests[1].body.as_deref().expect("SOAP body")).expect("UTF-8");
        assert!(flags_body.contains(r#"FieldURI="message:IsRead""#));
        assert!(!flags_body.contains("message:ToRecipients"));
        let body = requests[0].body.clone().expect("GetItem carries a body");
        (
            String::from_utf8(body.to_vec()).expect("utf8 SOAP"),
            succeeded,
        )
    }

    #[tokio::test]
    async fn nc2a_flags_only_refuses_returned_contact_after_mail_cache_hit() {
        let (_, succeeded) = ews_hydrate_request_body(
            Some("IPF.Note"),
            Some(ews_item_of_class("AAMkItem=", "IPM.Note")),
            &get_item_soap("Contact", "IPM.Contact"),
        )
        .await;
        assert!(!succeeded);
    }

    /// The defect this closes: a `Contact` in a MIXED public folder (the
    /// folder itself is `IPF.Note`, so the container tier says "message")
    /// was asked for `message:ToRecipients` and answered
    /// `ErrorInvalidPropertyRequest`. The per-item class the inventory pass
    /// already parsed is what makes the request class-safe.
    #[tokio::test]
    async fn a_known_contact_in_a_mail_public_folder_is_asked_for_no_message_properties() {
        let (body, succeeded) = ews_hydrate_request_body(
            Some("IPF.Note"),
            Some(ews_item_of_class("AAMkItem=", "IPM.Contact")),
            &get_item_soap("Contact", "IPM.Contact"),
        )
        .await;
        assert!(
            !body.contains("message:"),
            "a contact was asked for message properties: {body}"
        );
        assert!(!succeeded, "non-mail must be a per-id refusal");
    }

    /// The mail path is untouched: same folder, same door, the historical
    /// message-shaped body.
    #[tokio::test]
    async fn a_mail_item_still_gets_the_message_shaped_body() {
        let (body, succeeded) = ews_hydrate_request_body(
            Some("IPF.Note"),
            Some(ews_item_of_class("AAMkItem=", "IPM.Note")),
            &get_item_soap("Message", "IPM.Note"),
        )
        .await;
        assert!(
            body.contains(r#"FieldURI="message:ToRecipients""#),
            "{body}"
        );
        assert!(
            body.contains(r#"FieldURI="message:CcRecipients""#),
            "{body}"
        );
        assert!(succeeded);
    }

    #[tokio::test]
    async fn ews_post_metadata_requests_read_state_without_recipients() {
        let (body, succeeded) = ews_hydrate_request_body(
            Some("IPF.Note"),
            Some(ews_item_of_class("AAMkItem=", "IPM.Post.Custom")),
            &get_item_soap("PostItem", "IPM.Post.Custom"),
        )
        .await;
        assert!(succeeded);
        assert!(body.contains(r#"FieldURI="message:IsRead""#), "{body}");
        assert!(!body.contains("Recipients"), "{body}");
    }

    /// An unknown item uses common properties even in a mail folder.
    #[tokio::test]
    async fn nc2a_unknown_item_uses_neutral_shape_in_mail_folder() {
        let (body, succeeded) = ews_hydrate_request_body(
            Some("IPF.Note"),
            None,
            &get_item_soap("Contact", "IPM.Contact"),
        )
        .await;
        assert!(!body.contains("message:"), "{body}");
        assert!(!succeeded);
    }

    /// Without any class hint the request remains class-neutral.
    #[tokio::test]
    async fn an_entirely_unknown_class_uses_a_neutral_request() {
        let (body, _) =
            ews_hydrate_request_body(None, None, &get_item_soap("Message", "IPM.Note")).await;
        assert!(!body.contains("message:"), "{body}");
    }
}
