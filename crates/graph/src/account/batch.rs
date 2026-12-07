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
use crate::types::{BatchRequest, BatchRequestItem, BatchResponse, BatchResponseItem};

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

/// An envelope can be replayed only when every leg can be replayed. In
/// particular a conditional PATCH must reconcile after uncertain submission.
/// Outlook users expect a retry never to overwrite their intervening edit.
///
/// Every per-item 429 with a `Retry-After` in the answer is published as a
/// net hold on the mailbox that owned the leg, so sibling requests to that
/// mailbox wait out the server's stated wait instead of dispatching into it.
/// Owners come from the `Resource::Batch` client list, which every caller
/// builds from the same id list as the requests, in the same order.
pub(crate) async fn submit(
    client: &GraphClient,
    resource: Resource,
    request: &BatchRequest,
) -> Result<BatchResponse, GraphError> {
    let replay = if request.requests.iter().all(subrequest_replayable) {
        ReplayPolicy::Idempotent
    } else {
        ReplayPolicy::Never
    };
    // Snapshotted before dispatch, so a primary address learned meanwhile
    // cannot move the hold onto a different key than the leg's.
    let owners: std::collections::HashMap<usize, bifrost_types::ThrottleBudget> = match &resource {
        Resource::Batch(clients) => {
            debug_assert_eq!(clients.len(), request.requests.len(), "one owner per leg");
            if WorkClass::current() != WorkClass::Interactive {
                debug_assert!(
                    owner_counts(clients)
                        .into_values()
                        .all(|count| count <= BACKGROUND_WIDTH),
                    "a background batch leg count above the mailbox reserve",
                );
            }
            request
                .requests
                .iter()
                .zip(clients)
                .filter_map(|(leg, owner)| Some((leg.id.parse().ok()?, owner.mailbox_budget())))
                .collect()
        }
        Resource::Outlook | Resource::Unmetered => Default::default(),
    };
    let response = client.post_batch(resource, request, replay).await?;
    publish_item_holds(client, &owners, &response);
    Ok(response)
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

fn owner_counts(clients: &[GraphClient]) -> std::collections::HashMap<String, usize> {
    let mut counts = std::collections::HashMap::new();
    for owner in clients {
        *counts
            .entry(owner.mailbox_budget().as_str().to_owned())
            .or_default() += 1;
    }
    counts
}

/// Publish each accepted per-item 429 on its leg's mailbox hold, correlated
/// by the same first-answer rule the outcome lanes apply.
fn publish_item_holds(
    client: &GraphClient,
    owners: &std::collections::HashMap<usize, bifrost_types::ThrottleBudget>,
    response: &BatchResponse,
) {
    if owners.is_empty() {
        return;
    }
    for (index, item) in
        super::batch_routing::accepted_answers(owners.keys().copied(), &response.responses)
    {
        if item.status != 429 {
            continue;
        }
        let Some(budget) = owners.get(&index) else {
            continue;
        };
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
