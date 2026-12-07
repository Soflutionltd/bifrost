//! Shared Graph batch transport semantics.
//!
//! Wire DTOs retain JSON bodies so sparse resources and error envelopes can be
//! classified after correlation. Domain owners retain chunk progress: splitting
//! a write here and returning a later transport error would lose earlier commits.

use bifrost_net::ReplayPolicy;
use bifrost_types::WorkClass;
use bytes::Bytes;
use reqwest::{Method, header::HeaderMap};

use crate::client::{GraphClient, Resource};
use crate::error::GraphError;
use crate::types::{BatchRequest, BatchRequestItem, BatchResponseItem};

pub(crate) const LIMIT: usize = 20;

/// Absence is successful only for desired-state deletion. Validator eviction
/// is independent: every successful write consumes its observed validator.
#[derive(Clone, Copy)]
pub(crate) enum AbsentMeans {
    /// The addressed message being gone settles the write: a 404 whose
    /// classified error is a message miss eligible for absence inference.
    Success,
    /// The write clears a property of an extant message, so a 404 says the
    /// property is already clear, not that the message is gone: any
    /// ordinary eligible miss settles it, without claiming message absence.
    AlreadyClear,
    Failure,
}

/// Typed replay evidence decoded at the submission boundary. Invalid
/// methods or headers fail closed rather than dropping a conditional guard.
struct BatchLeg {
    method: Method,
    headers: HeaderMap,
    replay: ReplayPolicy,
}

impl BatchLeg {
    fn decode(item: &BatchRequestItem) -> Option<Self> {
        let method = Method::from_bytes(item.method.as_bytes()).ok()?;
        let mut headers = HeaderMap::new();
        if let Some(entries) = &item.headers {
            for (name, value) in entries {
                let name = reqwest::header::HeaderName::from_bytes(name.as_bytes()).ok()?;
                let value = reqwest::header::HeaderValue::from_str(value).ok()?;
                // Case aliases must not overwrite a guard in HashMap iteration
                // order. Presence of any precondition prevents replay.
                headers.append(name, value);
            }
        }
        let replay = if method == Method::GET || method == Method::HEAD {
            ReplayPolicy::IdempotentUnlessConditional
        } else {
            ReplayPolicy::Never
        };
        Some(Self {
            method,
            headers,
            replay,
        })
    }

    fn replayable(&self) -> bool {
        self.replay.permits_replay(&self.method, &self.headers)
    }
}

/// Only read legs permit uncertain replay at this generic boundary.
/// An absolute PATCH can overwrite an intervening edit, even without a guard.
/// DELETE may clear a property recreated after the first attempt, and replayed
/// resource deletion can report 404 after success unless its owner absorbs it.
/// Permanent deletion and moves use POST and cannot be blindly repeated either.
/// Outlook users expect one write, with uncertain outcomes reconciled before
/// another write. Even desired-state clears remain conservative here: this
/// boundary has neither their absence policy nor concurrency guarantees.
pub(crate) fn subrequest_replayable(item: &BatchRequestItem) -> bool {
    BatchLeg::decode(item).is_some_and(|leg| leg.replayable())
}

/// The answer to one single-mailbox partition of a submitted chunk.
pub(crate) struct Partition<R = Result<Vec<BatchResponseItem>, GraphError>> {
    /// The legs this partition carried, as positions in the submitted
    /// request list (which every caller numbers `0..n`, so a position is
    /// also the leg's request id).
    pub(crate) legs: Vec<usize>,
    /// The partition's frozen mailbox budget, the one its hold gate and its
    /// per-item hold publication used; per-item throttle errors stamp it too.
    pub(crate) budget: bifrost_types::ThrottleBudget,
    /// The envelope's answers, filtered to this partition's own legs with
    /// the first answer per leg kept, or the envelope's failure. A failure
    /// covers every leg in `legs` and nothing else; such a leg is never
    /// "unanswered".
    pub(crate) result: R,
}

impl<R> Partition<R> {
    /// The partition's budget for each of its legs.
    pub(crate) fn budgets(&self) -> impl Iterator<Item = (usize, bifrost_types::ThrottleBudget)> {
        self.legs.iter().map(|leg| (*leg, self.budget.clone()))
    }
}

/// A stopped partition has no provider answer because its envelope was
/// withdrawn before the first dispatch.
type BulkPartition = Partition<Option<Result<Vec<BatchResponseItem>, GraphError>>>;

/// Submit a chunk's legs, one `$batch` envelope per owning mailbox.
///
/// `owners[i]` is the client routing `request.requests[i]`. Legs are split
/// by the owner's frozen mailbox identity (`GraphClient::batch_owner`) and
/// each partition goes out as its own envelope, gated on that one mailbox's
/// hold by net like any Outlook request: a short hold is slept, a long one
/// refuses that partition locally (`Error::LocalHold`, proven unsent) and
/// nothing else. An Outlook user whose shared mailbox is throttled still
/// gets their own mailbox's items, and the throttled mailbox is not sent
/// another request inside the server's stated wait. Legs are independent
/// (no `dependsOn`), so splitting them reorders nothing a caller relies on.
///
/// Partitions run concurrently and are yielded as each completes, never
/// short-circuited: a write front end releases a committed partition's
/// verdicts before it waits on the next, so dropping the stream cannot lose
/// a decided outcome. Every partition is yielded exactly once.
///
/// An envelope can be replayed only when every leg can be replayed. In
/// particular a conditional PATCH must reconcile after uncertain submission.
/// Outlook users expect a retry never to overwrite their intervening edit.
///
/// Every per-item 429 with a `Retry-After` in the answer is published as a
/// net hold on the partition's mailbox, so sibling requests to that mailbox
/// wait out the server's stated wait instead of dispatching into it.
pub(crate) fn submit<'a>(
    client: &'a GraphClient,
    owners: &[GraphClient],
    request: &'a BatchRequest,
    fence: Option<&'a super::bulk_fence::BulkFence<'a>>,
) -> impl futures::Stream<Item = BulkPartition> + 'a {
    use futures::StreamExt;
    debug_assert_eq!(owners.len(), request.requests.len(), "one owner per leg");
    debug_assert!(
        request
            .requests
            .iter()
            .enumerate()
            .all(|(index, leg)| leg.id == index.to_string()),
        "batch leg ids are their positions",
    );
    let mut groups: Vec<(crate::client::BatchOwner, Vec<usize>)> = Vec::new();
    // Grouped by the whole frozen owner, budget and concurrency key alike:
    // grouping by budget alone kept the first leg's key for every leg, so a
    // leg whose key differed claimed a limit that was not its own. Two
    // partitions with one budget still gate on and publish to one hold.
    for (index, owner) in client.batch_owners(owners).into_iter().enumerate() {
        match groups.iter_mut().find(|(existing, _)| *existing == owner) {
            Some((_, legs)) => legs.push(index),
            None => groups.push((owner, vec![index])),
        }
    }
    if WorkClass::current() != WorkClass::Interactive {
        debug_assert!(
            groups
                .iter()
                .all(|(_, legs)| legs.len() <= BACKGROUND_WIDTH),
            "a background batch leg count above the mailbox reserve",
        );
    }
    groups
        .into_iter()
        .map(|(owner, legs)| submit_partition(client, owner, legs, request, fence))
        .collect::<futures::stream::FuturesUnordered<_>>()
        .boxed()
}

async fn submit_partition(
    client: &GraphClient,
    owner: crate::client::BatchOwner,
    legs: Vec<usize>,
    request: &BatchRequest,
    fence: Option<&super::bulk_fence::BulkFence<'_>>,
) -> BulkPartition {
    let envelope = BatchRequest {
        requests: legs
            .iter()
            .map(|leg| request.requests[*leg].clone())
            .collect(),
    };
    let replay = if envelope.requests.iter().all(subrequest_replayable) {
        ReplayPolicy::Idempotent
    } else {
        ReplayPolicy::Never
    };
    let budget = owner.budget.clone();
    let resource = Resource::Batch {
        owner,
        legs: legs.len(),
    };
    let request = client.post_batch(resource, &envelope, replay);
    let result = match fence {
        Some(fence) => fence.write(request).await,
        None => Some(request.await),
    };
    let result = result.map(|response| {
        response.map(|response| {
            // An answer naming another partition's leg, or a repeat, has no
            // effect anywhere: not on that leg, not on its hold.
            let answers: Vec<BatchResponseItem> =
                super::batch_routing::resolve_answers(legs.iter().copied(), response.responses)
                    .into_iter()
                    .map(|(_, item)| item)
                    .collect();
            publish_item_holds(client, &budget, &answers);
            answers
        })
    });
    Partition {
        legs,
        budget,
        result,
    }
}

/// Collect every partition of a chunk (for front ends with no release point
/// between partitions).
pub(crate) async fn submit_all(
    client: &GraphClient,
    owners: &[GraphClient],
    request: &BatchRequest,
) -> Vec<Partition> {
    use futures::StreamExt;
    let mut partitions: Vec<Partition> = submit(client, owners, request, None)
        .map(|partition| Partition {
            legs: partition.legs,
            budget: partition.budget,
            result: partition.result.expect("unfenced partition always answers"),
        })
        .collect()
        .await;
    // Completion order is the network's; a stable order keeps per-leg
    // outcomes and the choice of a terminal error reproducible.
    partitions.sort_by_key(|partition| partition.legs.first().copied());
    partitions
}

/// Whether an envelope failed because its mailbox's hold refused it locally:
/// proven unsent, and confined to that one mailbox.
pub(crate) fn is_local_hold(error: &GraphError) -> bool {
    match error {
        GraphError::Net(bifrost_net::Error::LocalHold { .. }) => true,
        GraphError::MailboxContext { source, .. } => is_local_hold(source),
        _ => false,
    }
}

/// Attribute an envelope failure, classified at envelope scope, to one leg.
/// Classifying at message scope would let an outer `$batch` 404 read as that
/// message's absence; only a correlated item answer is item evidence.
pub(crate) fn scope_envelope_error(
    error: &bifrost_types::AccountError,
    id: &bifrost_types::ObjectId,
) -> bifrost_types::AccountError {
    error
        .clone()
        .into_builder()
        .scope(bifrost_types::ErrorScope::Message {
            id: id.0.clone().into(),
        })
        .try_build()
        .expect("valid account error classification")
}

/// The merged answers of every partition that was answered, and the legs of
/// every partition whose envelope failed, with its error.
pub(crate) type SplitAnswers = (Vec<BatchResponseItem>, Vec<(Vec<usize>, GraphError)>);

pub(crate) fn split(partitions: Vec<Partition>) -> SplitAnswers {
    let mut answers = Vec::new();
    let mut refused = Vec::new();
    for partition in partitions {
        match partition.result {
            Ok(items) => answers.extend(items),
            Err(error) => refused.push((partition.legs, error)),
        }
    }
    (answers, refused)
}

/// The widest background envelope: one under the mailbox's concurrency, the
/// claim net's Interactive reserve leaves to non-Interactive work.
pub(crate) const BACKGROUND_WIDTH: usize = crate::client::MAILBOX_CONCURRENCY - 1;

/// How many ids one `$batch` envelope carries, given the caller's ceiling.
///
/// Every leg of an envelope runs against its mailbox's four concurrent
/// requests, and the envelope claims that many units (capped at four).
/// Non-Interactive work (`WorkClass::current`, read under the caller's
/// poll scope) is held to `BACKGROUND_WIDTH` ids, so its claim fits under
/// net's Interactive reserve whatever the owner mix: an Outlook user opening
/// a message while backfill runs gets the mailbox's fourth slot at once
/// rather than waiting for a full-width background exchange. Claiming fewer
/// units than the legs the server runs would overcommit the mailbox, so the
/// envelope is narrowed rather than the claim.
pub(crate) fn width(ceiling: usize) -> usize {
    let ceiling = ceiling.clamp(1, LIMIT);
    if WorkClass::current() == WorkClass::Interactive {
        ceiling
    } else {
        ceiling.min(BACKGROUND_WIDTH)
    }
}

/// Publish each accepted per-item 429 on the partition's mailbox hold. The
/// answers are already the partition's own, first answer per leg, so they
/// are exactly the answers the outcome lanes will see.
fn publish_item_holds(
    client: &GraphClient,
    budget: &bifrost_types::ThrottleBudget,
    answers: &[BatchResponseItem],
) {
    for item in answers.iter().filter(|item| item.status == 429) {
        let (_, _, retry_after) = response_parts(item);
        if let Ok(hold) = client.mailbox_hold(budget) {
            crate::client::record_throttle_hold(&hold, item.status, retry_after);
        }
    }
}

/// Convert the correlated wire answer at one boundary. Status remains numeric
/// until batch_status_error validates it, so an invalid status becomes an
/// individual protocol failure without discarding valid siblings. Headers use
/// the same tolerant observation policy as top-level provider diagnostics.
/// The answer's `Retry-After` is resolved against the moment the envelope
/// was decoded, never against the moment the caller classifies the item.
pub(crate) fn response_parts(
    item: &BatchResponseItem,
) -> (HeaderMap, Bytes, Option<bifrost_types::RetryHint>) {
    let mut headers = HeaderMap::new();
    if let Some(entries) = &item.headers {
        for (name, value) in entries {
            if let (Ok(name), Ok(value)) = (
                reqwest::header::HeaderName::from_bytes(name.as_bytes()),
                reqwest::header::HeaderValue::from_str(value),
            ) {
                headers.append(name, value);
            }
        }
    }
    // A serde_json::Value has no fallible custom serializer. Preserve the
    // original JSON projection for hydration and etag observation as well.
    let body = item
        .body
        .as_ref()
        .map(|value| Bytes::from(value.to_string()))
        .unwrap_or_default();
    let retry_after = bifrost_net::request::retry_after_hint(&headers, item.received);
    (headers, body, retry_after)
}
