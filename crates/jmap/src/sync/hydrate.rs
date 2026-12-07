use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bifrost_types::{
    AccountStream, Batch, BatchSuccess, HydratedObject, HydratedObjectKind, ItemOutcome, ObjectId,
    PageBoundary, Projection, SyncEvent,
};
use futures::StreamExt;

use crate::email::{EmailGet, EmailId, Property};

use super::inventory::{email_to_inventory, inventory_properties};

type MailAccount = super::registry::Slot;

use super::capabilities::BATCH_MAX_WAIT;

struct PendingHydration {
    ids: Vec<ObjectId>,
    first_touch: tokio::time::Instant,
    last_touch: tokio::time::Instant,
}

impl PendingHydration {
    fn new(now: tokio::time::Instant) -> Self {
        Self {
            ids: Vec::new(),
            first_touch: now,
            last_touch: now,
        }
    }

    fn push(&mut self, id: ObjectId, now: tokio::time::Instant) {
        self.ids.push(id);
        self.last_touch = now;
    }

    /// The policy has one duration, so a quiet route flushes after that idle
    /// period and a busy route still flushes no later than that duration from
    /// its first item. Tracking both ends prevents a steady trickle from
    /// resetting the maximum wait forever.
    fn deadline(&self, max_wait: Duration) -> tokio::time::Instant {
        (self.last_touch + max_wait).min(self.first_touch + max_wait)
    }

    fn due_at(&self, now: tokio::time::Instant, max_wait: Duration) -> bool {
        now >= self.deadline(max_wait)
    }
}

/// Drain routes whose object cap or wait deadline has arrived, in stable
/// primary-then-account-id order. Hydration has no local rejection lane, so
/// its buffers do not need mutation's owner registration queue.
fn take_ready_routes(
    buffers: &mut HashMap<HydrationRoute, PendingHydration>,
    now: tokio::time::Instant,
    max_items: usize,
    max_wait: Duration,
    flush_all: bool,
) -> Vec<(HydrationRoute, Vec<ObjectId>)> {
    let mut ready: Vec<_> = buffers
        .iter()
        .filter(|(_, buffer)| {
            flush_all || buffer.ids.len() >= max_items || buffer.due_at(now, max_wait)
        })
        .map(|(route, _)| route.clone())
        .collect();
    ready.sort_by(|left, right| flush_order(left).cmp(&flush_order(right)));
    ready
        .into_iter()
        .filter_map(|route| buffers.remove(&route).map(|buffer| (route, buffer.ids)))
        .collect()
}

/// Which JMAP account an incoming hydration id routes to.
///
/// `Primary` is an id naming the primary account. `Foreign(accountId)` is an
/// id naming another reachable account, and it MUST be fetched against that
/// account's handle: `Email/get` is accountId-scoped, so running it on the
/// primary account either 404s or resolves an unrelated primary object with
/// the same id.
///
/// An id with no usable route in this session (its account is gone, or it
/// names no account at all) routes `Departed` and is answered locally, one
/// `NotFound` per submitted occurrence, without any `Email/get`: sent to
/// another account it could resolve a same-id object there.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum HydrationRoute {
    Primary,
    Foreign(String),
    Departed,
}

/// Deterministic flush ordering for the trailing per-route buffers:
/// primary first, then foreign accounts by account id, then the local
/// refusals.
fn flush_order(route: &HydrationRoute) -> (u8, &str) {
    match route {
        HydrationRoute::Primary => (0, ""),
        HydrationRoute::Foreign(account) => (1, account.as_str()),
        HydrationRoute::Departed => (2, ""),
    }
}

pub(crate) fn route_for_id(id: &ObjectId, registry: &super::registry::Registry) -> HydrationRoute {
    match registry.route(super::foreign::JmapRef::parse(&id.0)) {
        super::registry::Route::Primary(_) => HydrationRoute::Primary,
        super::registry::Route::Shared(slot) => HydrationRoute::Foreign(slot.id_str().to_owned()),
        super::registry::Route::Departed => HydrationRoute::Departed,
    }
}

/// The projections JMAP hydration serves. `Projection` is non-exhaustive,
/// so a match on it needs a fallback arm, and a fallback that mints a
/// result would report an object with no flags, which `get_stream`'s
/// contract forbids (a `FlagsOnly` success carries the whole flag state).
/// Converting once at the stream's door refuses every other projection
/// there, and every match below is exhaustive with no fallback to reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JmapProjection {
    FlagsOnly,
    Metadata,
}

impl JmapProjection {
    fn from_requested(projection: Projection) -> Option<Self> {
        match projection {
            Projection::FlagsOnly => Some(Self::FlagsOnly),
            Projection::Metadata => Some(Self::Metadata),
            _ => None,
        }
    }
}

pub(crate) fn stream(
    foreign_mail: Arc<super::registry::Registry>,
    mut ids: AccountStream<ObjectId>,
    projection: Projection,
) -> AccountStream<SyncEvent<ItemOutcome<HydratedObject>>> {
    let mail = foreign_mail.primary.clone();
    let limits = mail.limits;

    Box::pin(async_stream::stream! {
        let Some(projection) = JmapProjection::from_requested(projection) else {
            yield super::error::terminated_unsupported(
                bifrost_types::AccountOperation::Hydrate,
                None,
                bifrost_types::UnsupportedReason::Projection,
                "JMAP hydration supports only the flags-only and metadata projections",
            );
            return;
        };

        let limit = limits.max_objects_in_get.get();
        // One buffer per routing target: ids for the primary account and
        // ids for each foreign account cannot ride in the same
        // `Email/get`, because the call is accountId-scoped. Unlike the
        // mutation RouteBuffers, this path must flush on elapsed time while
        // `ids.next()` is pending; mutation's `last_touch` is an input-count
        // fairness bound and does not implement BatchingPolicy.max_wait.
        let mut buffers: HashMap<HydrationRoute, PendingHydration> = HashMap::new();
        loop {
            let deadline = buffers
                .values()
                .map(|buffer| buffer.deadline(BATCH_MAX_WAIT))
                .min();
            let input = tokio::select! {
                biased;
                _ = async {
                    if let Some(deadline) = deadline {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => None,
                input = ids.next() => Some(input),
            };
            let now = tokio::time::Instant::now();
            let (ready, at_end) = match input {
                None => (
                    take_ready_routes(&mut buffers, now, limit, BATCH_MAX_WAIT, false),
                    false,
                ),
                Some(Some(id)) => {
                    let route = route_for_id(&id, &foreign_mail);
                    buffers
                        .entry(route)
                        .or_insert_with(|| PendingHydration::new(now))
                        .push(id, now);
                    (
                        take_ready_routes(&mut buffers, now, limit, BATCH_MAX_WAIT, false),
                        false,
                    )
                }
                Some(None) => (
                    take_ready_routes(&mut buffers, now, limit, BATCH_MAX_WAIT, true),
                    true,
                ),
            };

            for (route, mut batch) in ready {
                match fetch_route(&foreign_mail, &route, projection, &mut batch).await {
                    Ok(Some(batch)) => yield SyncEvent::Batch(batch),
                    Ok(None) => {}
                    Err(err) => {
                        yield super::error::terminated_from_jmap(
                            err,
                            super::error::JmapErrorContext::new(bifrost_types::AccountOperation::Hydrate),
                        );
                        return;
                    }
                }
            }

            if at_end {
                break;
            }
        }

        yield SyncEvent::Done(None);
    })
}

/// Select the account handle for a route and fetch its buffered ids. The
/// registry is fixed per account instance, so a foreign route always finds
/// its handle; were it ever missing, its ids are refused locally like any
/// unroutable id rather than sent to another account.
async fn fetch_route(
    foreign_mail: &super::registry::Registry,
    route: &HydrationRoute,
    projection: JmapProjection,
    batch: &mut Vec<ObjectId>,
) -> crate::Result<Option<Batch<ItemOutcome<HydratedObject>>>> {
    let handle = match route {
        HydrationRoute::Primary => &foreign_mail.primary,
        HydrationRoute::Foreign(account) => match foreign_mail.qualified_slot(account.as_str()) {
            Some(handle) => handle,
            None => return Ok(departed_batch(batch)),
        },
        HydrationRoute::Departed => return Ok(departed_batch(batch)),
    };
    fetch_batch(handle, projection, batch).await
}

/// One local `NotFound` per submitted occurrence of an unroutable id, with
/// no wire call. Not server evidence: nothing here claims the server has no
/// such message.
fn departed_batch(batch: &mut Vec<ObjectId>) -> Option<Batch<ItemOutcome<HydratedObject>>> {
    let requested = std::mem::take(batch);
    if requested.is_empty() {
        return None;
    }
    let items = requested
        .into_iter()
        .map(|id| {
            let error = super::error::no_route(
                bifrost_types::AccountOperation::Hydrate,
                bifrost_types::ResourceKind::Message,
                &id.0,
                bifrost_types::ErrorScope::Message { id: id.clone() },
            );
            ItemOutcome::Failed(bifrost_types::BatchFailure::new(id, error))
        })
        .collect();
    Some(Batch {
        items,
        page_boundary: PageBoundary::Page,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: None,
    })
}

/// The wire form of a routed hydration id: the native id in the batch's own
/// account. Every id in a batch was routed to that account by its declared
/// owner, so this is the one stripping rule (`JmapRef::wire`).
pub(crate) fn wire_object_id<'a>(id: &'a ObjectId, account: &str) -> &'a str {
    super::foreign::JmapRef::parse(&id.0).wire(account)
}

/// Fetch one route's buffered ids and reconcile the answer against them.
///
/// Outcome ids are the ids the CALLER submitted, verbatim - the owner
/// qualification already rides on them, so nothing is re-encoded from the
/// native id the server echoed back.
async fn fetch_batch(
    mail: &MailAccount,
    projection: JmapProjection,
    batch: &mut Vec<ObjectId>,
) -> crate::Result<Option<Batch<ItemOutcome<HydratedObject>>>> {
    let account = mail.id_str().to_owned();
    let shared = mail.is_shared();
    let started = Instant::now();
    let requested: Vec<ObjectId> = std::mem::take(batch);
    if requested.is_empty() {
        return Ok(None);
    }
    // Exactly one `/jmap/api` POST per emitted batch on this path, so
    // the accumulator is created and read within this call rather than
    // hoisted to the stream: routing splits a chunk across the primary
    // and each foreign account, and each of those emits its own batch.
    let (mail, tally) = mail.metered();
    // Every id in the batch was routed here by its declared owner, so the
    // wire call takes its native id (see `wire_object_id`).
    // Preserve repeated submissions on the wire and in the outcome slice:
    // the engine-facing contract is one outcome per submitted occurrence.
    // JMAP returns one object per id, and `reconcile_hydration` fans that
    // correlated object back out to each matching occurrence.
    let ids = requested
        .iter()
        .map(|id| EmailId::new(mail.wire(&id.0)))
        .collect::<Vec<_>>();
    let properties = properties_for_projection(projection);
    let response = mail
        .call(EmailGet::new().ids(ids).properties(properties))
        .await?;

    let state = bifrost_types::ServerVersion::jmap_state(
        mail.id_str(),
        bifrost_types::ObjectType::Email,
        response.state().to_string(),
    );
    let not_found = response.not_found().to_vec();
    let answer_context = response.answer_context;
    let items = reconcile_hydration(
        &requested,
        response.into_list(),
        &not_found,
        projection,
        &state,
        (&account, shared),
        answer_context,
    );

    if items.is_empty() {
        return Ok(None);
    }

    Ok(Some(Batch {
        items,
        page_boundary: PageBoundary::Page,
        server_latency: started.elapsed(),
        bytes_in: tally.take(),
        checkpoint: None,
    }))
}

/// Reconcile one `Email/get` answer against the ids that were submitted.
///
/// Pure, so the accounting is unit-pinnable without a live transport.
///
/// The closed per-item contract is "every submitted id leaves on exactly
/// one lane", and neither half of the response can carry that alone:
///
/// - `notFound` decodes as empty when the server omits it (the decoder is
///   deliberately lenient so one absent empty array cannot fail every
///   sibling call in the request), and a present `notFound` can still miss
///   an id the server also left out of `list`.
/// - `list` can echo an id that was never requested, or echo one twice.
///
/// So ids are matched from the SUBMITTED side. Anything the server sent
/// that does not correlate is discarded rather than minted into an
/// outcome, and any submitted id left over becomes a retryable
/// `Protocol(PartialResponse)` - not a terminal contract violation, which
/// would drop the id permanently for a condition the next `Email/get`
/// usually clears.
fn reconcile_hydration(
    requested: &[ObjectId],
    list: Vec<crate::email::Email>,
    not_found: &[EmailId],
    projection: JmapProjection,
    state: &bifrost_types::ServerVersion,
    (account, shared): (&str, bool),
    answer_context: crate::core::answer::AnswerContext,
) -> Vec<ItemOutcome<HydratedObject>> {
    // Keyed by the exact id that went on the wire (`wire_object_id`).
    let requested_native: HashSet<&str> = requested
        .iter()
        .map(|id| wire_object_id(id, account))
        .collect();
    // Index the answer by native id, keeping only objects that were
    // actually asked for. An object with no `id`, or one the batch never
    // submitted, cannot be correlated with anything and is dropped rather
    // than minted into an outcome for something nobody requested; the
    // submitted id it failed to answer is picked up by the sweep below.
    // A server that echoes the same id in two rows has not said which row
    // is the object: the id is contradicted (retryable), never resolved by
    // list order.
    let mut by_native = HashMap::new();
    for email in list {
        let Some(native) = email.id().map(ToString::to_string) else {
            continue;
        };
        if requested_native.contains(native.as_str()) {
            by_native
                .entry(native)
                .and_modify(|(_, repeated)| *repeated = true)
                .or_insert((email, false));
        }
    }
    let not_found: HashSet<&str> = not_found.iter().map(EmailId::as_str).collect();
    let mut items = Vec::new();

    // Drive from the submitted slice, including repeated ids. One server
    // object therefore satisfies every occurrence of that submitted id,
    // preserving the stream's one-outcome-per-submission contract.
    for id in requested {
        let native = wire_object_id(id, account);
        let (email, repeated) = by_native
            .get(native)
            .map_or((None, false), |(email, repeated)| {
                (Some(email.clone()), *repeated)
            });
        let answer = crate::core::answer::IdAnswer::from_observed(
            email,
            repeated,
            None,
            not_found.contains(native),
        )
        .into_result(&id.0, answer_context);
        let email = match answer {
            Ok(email) => email,
            Err(error) => {
                let error = super::error::into_account_error(
                    error,
                    super::error::JmapErrorContext::message(
                        bifrost_types::AccountOperation::Hydrate,
                        id.0.clone(),
                    ),
                );
                items.push(ItemOutcome::Failed(bifrost_types::BatchFailure::new(
                    id.clone(),
                    error,
                )));
                continue;
            }
        };
        if projection == JmapProjection::FlagsOnly && !email.has_keywords() {
            items.push(ItemOutcome::Failed(bifrost_types::BatchFailure::new(
                id.clone(),
                super::error::missing_property(
                    id.0.clone(),
                    "keywords",
                    super::error::JmapErrorContext::message(
                        bifrost_types::AccountOperation::Hydrate,
                        id.0.clone(),
                    ),
                ),
            )));
            continue;
        }
        let id = id.clone();
        let kind = match projection {
            // The flags and the state come from one `Email/get` response, so
            // the state is the same `StateAt` the Metadata arm stamps: an
            // `ifInState` precondition for exactly these keywords. An empty
            // state, which the write door refuses, is reported `Unavailable`.
            JmapProjection::FlagsOnly => HydratedObjectKind::FlagsOnly {
                flags: super::mail_set::public_keywords(&email)
                    .into_iter()
                    .map(str::to_string)
                    .collect::<bifrost_types::FlagSet>(),
                version: match state {
                    bifrost_types::ServerVersion::StateAt(observed)
                        if !observed.as_str().is_empty() =>
                    {
                        state.clone()
                    }
                    _ => bifrost_types::ServerVersion::Unavailable,
                },
            },
            JmapProjection::Metadata => {
                let mut entry = email_to_inventory(email, state);
                // A hydrated entry is qualified exactly as the inventory
                // walk mints one, with the routed account. This is the
                // attribution channel for foreign changes: the
                // account-level change stream emits only qualified ids, and
                // the consumer learns WHICH shared folder the message sits
                // in from these memberships. Left native, the `mailboxIds`
                // would collide with same-id mailboxes of other accounts and
                // the entry/blob ids would route no later read.
                super::inventory::qualify_memberships(&mut entry.memberships, account, shared);
                super::inventory::qualify_ids(&mut entry, account);
                HydratedObjectKind::Metadata(entry)
            }
        };
        let item_id = id.clone();
        let hydrated = HydratedObject {
            id,
            kind,
            blobs: Vec::new(),
        };
        items.push(ItemOutcome::Succeeded(BatchSuccess::new(item_id, hydrated)));
    }

    items
}

fn properties_for_projection(projection: JmapProjection) -> Vec<Property> {
    match projection {
        JmapProjection::FlagsOnly => vec![Property::Id, Property::Keywords, Property::MailboxIds],
        JmapProjection::Metadata => inventory_properties(),
    }
}

#[cfg(test)]
mod tests {
    use crate::sync::capabilities::ObjectLimits;
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn flags_only_email_without_keywords_is_a_missing_field_failure() {
        let requested = [ObjectId("m1".into()), ObjectId("m2".into())];
        let items = reconcile_hydration(
            &requested,
            vec![
                serde_json::from_value(json!({ "id": "m1" })).unwrap(),
                email("m2"),
            ],
            &[],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );
        assert_eq!(items.len(), 2);
        assert!(matches!(&items[0], ItemOutcome::Failed(f) if matches!(
            f.error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::MissingField
            )
        )));
        // The success carries the `Email/get` state its keywords came from,
        // usable as the caller-versioned flag door's `ifInState`.
        let ItemOutcome::Succeeded(success) = &items[1] else {
            panic!("m2 succeeds, got {:?}", items[1]);
        };
        let HydratedObjectKind::FlagsOnly { version, .. } = &success.output.kind else {
            panic!("expected FlagsOnly, got {:?}", success.output.kind);
        };
        assert_eq!(
            version
                .expected_jmap_state("primary", bifrost_types::AccountOperation::UpdateFlags)
                .ok(),
            Some("s1")
        );
    }

    /// Answers every `Email/get` with each requested id, seen.
    fn hydration_server() -> Arc<bifrost_net::test_support::ScriptedDispatch> {
        crate::test_wire::api_server(|request| {
            let call = &request["methodCalls"][0];
            let args = &call[1];
            let list: Vec<Value> = args["ids"]
                .as_array()
                .expect("Email/get ids")
                .iter()
                .map(|id| json!({ "id": id, "keywords": { "$seen": true } }))
                .collect();
            crate::test_wire::ok_json(&json!({
                "sessionState": "session-1",
                "methodResponses": [[
                    call[0],
                    {
                        "accountId": args["accountId"],
                        "state": "mail-state-2",
                        "list": list,
                        "notFound": []
                    },
                    call[2]
                ]]
            }))
        })
    }

    fn hydration_session() -> crate::core::session::Session {
        serde_json::from_value(json!({
            "capabilities": {},
            "accounts": {},
            "primaryAccounts": {},
            "username": "user@example.test",
            "apiUrl": "https://example.test/api",
            "downloadUrl": "https://example.test/dl/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/es",
            "state": "session-1"
        }))
        .expect("session fixture parses")
    }

    #[tokio::test]
    async fn read_minted_metadata_versions_retain_the_selected_native_account() {
        let client = crate::test_wire::client(&hydration_server(), hydration_session());
        let registry = crate::sync::registry::Registry::from_test(
            crate::sync::registry::Slot::new(client.clone(), "primary"),
            Arc::new(HashMap::from([(
                "shared".into(),
                crate::sync::registry::Slot::new(client, "shared"),
            )])),
        );
        for (owner, route, id) in [
            (
                "primary",
                HydrationRoute::Primary,
                super::super::foreign::encode_object("primary", "M1"),
            ),
            (
                "shared",
                HydrationRoute::Foreign("shared".into()),
                super::super::foreign::encode_object("shared", "M1"),
            ),
        ] {
            let batch = fetch_route(
                &registry,
                &route,
                JmapProjection::Metadata,
                &mut vec![ObjectId(id)],
            )
            .await
            .unwrap()
            .unwrap();
            let [ItemOutcome::Succeeded(success)] = batch.items.as_slice() else {
                panic!("{batch:?}");
            };
            let HydratedObjectKind::Metadata(entry) = &success.output.kind else {
                panic!("expected metadata");
            };
            assert_eq!(
                entry
                    .fingerprint
                    .server_version
                    .expected_jmap_state(owner, bifrost_types::AccountOperation::UpdateFlags)
                    .unwrap(),
                "mail-state-2"
            );
            let other_owner = if owner == "primary" {
                "shared"
            } else {
                "primary"
            };
            assert!(
                entry
                    .fingerprint
                    .server_version
                    .expected_jmap_state(other_owner, bifrost_types::AccountOperation::UpdateFlags)
                    .is_err()
            );
        }
    }

    #[test]
    fn foreign_id_routes_to_the_foreign_account_and_strips_to_native() {
        let scope = bifrost_types::CursorScope::Folder(
            super::super::foreign::encode_foreign_account("acct-9"),
        );
        let registry = crate::sync::registry::test_registry("primary", &[scope]);

        let foreign = ObjectId(super::super::foreign::encode_object("acct-9", "M1"));
        assert_eq!(
            route_for_id(&foreign, &registry),
            HydrationRoute::Foreign("acct-9".to_string()),
        );
        // The `Email/get` call carries the bare native id; the accountId
        // rides on the selected handle, not the id string.
        assert_eq!(super::super::foreign::native_object(&foreign.0), "M1");

        // An id naming the primary routes there.
        assert_eq!(
            route_for_id(
                &ObjectId(super::super::foreign::encode_object("primary", "M1")),
                &registry
            ),
            HydrationRoute::Primary,
        );
        // An unqualified id names no account, and an id naming an account
        // this session cannot reach has no route: neither is sent anywhere.
        assert_eq!(
            route_for_id(&ObjectId("M1".to_string()), &registry),
            HydrationRoute::Departed,
        );
        let gone = ObjectId(super::super::foreign::encode_object("acct-gone", "M1"));
        assert_eq!(route_for_id(&gone, &registry), HydrationRoute::Departed);
    }

    /// BITES the local refusal: an unroutable id is answered `NotFound`
    /// with local evidence, once per submitted occurrence, and no request
    /// is built (the registry's `unexpected` server panics on any call).
    #[tokio::test]
    async fn unroutable_ids_are_refused_locally_once_per_occurrence() {
        let registry = crate::sync::registry::test_registry("primary", &[]);
        let mut batch = vec![
            ObjectId("M1".to_string()),
            ObjectId("M1".to_string()),
            ObjectId(super::super::foreign::encode_object("gone", "M2")),
        ];
        let out = fetch_route(
            &registry,
            &HydrationRoute::Departed,
            JmapProjection::FlagsOnly,
            &mut batch,
        )
        .await
        .unwrap()
        .expect("a batch of refusals");
        assert_eq!(out.items.len(), 3);
        for item in out.items {
            let ItemOutcome::Failed(failure) = item else {
                panic!("expected a refusal");
            };
            assert_eq!(
                failure.error.kind(),
                &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
            );
        }
    }

    #[test]
    fn each_projection_requests_the_properties_it_actually_reads() {
        // `FlagsOnly` builds its outcome from `keywords`, so dropping that
        // property would silently hydrate every message with an empty flag
        // set instead of failing. `Metadata` must ask for exactly the
        // inventory property set, or a hydrated entry and the inventory
        // entry it replaces would carry different fingerprints.
        let flags_only = properties_for_projection(JmapProjection::FlagsOnly);
        assert!(flags_only.contains(&Property::Keywords));
        assert!(flags_only.contains(&Property::Id));

        assert_eq!(
            properties_for_projection(JmapProjection::Metadata),
            inventory_properties()
        );
    }

    #[test]
    fn a_foreign_route_and_a_primary_route_never_share_a_batch_buffer() {
        // `stream` keys its per-request buffers on `HydrationRoute`, so the
        // routes must not compare equal - one `Email/get` is scoped to one
        // accountId and cannot carry ids from two accounts.
        assert_ne!(
            HydrationRoute::Primary,
            HydrationRoute::Foreign("acct-9".to_string())
        );
        assert_ne!(
            HydrationRoute::Foreign("acct-9".to_string()),
            HydrationRoute::Foreign("acct-7".to_string())
        );
    }

    #[test]
    fn later_items_do_not_reset_a_routes_max_wait_deadline() {
        let first = tokio::time::Instant::now();
        let max_wait = Duration::from_millis(100);
        let mut buffer = PendingHydration::new(first);
        buffer.push(
            ObjectId("m1".to_string()),
            first + Duration::from_millis(80),
        );

        assert_eq!(buffer.deadline(max_wait), first + max_wait);
        assert!(buffer.due_at(first + max_wait, max_wait));
    }

    /// A single partial route must flush while its producer is still open.
    /// Paused Tokio time advances to the policy deadline without wall-clock
    /// sleeping, and the request remains scoped to the foreign account.
    #[tokio::test(start_paused = true)]
    async fn a_partial_route_flushes_at_max_wait_while_input_is_pending() {
        let script = hydration_server();
        let client = crate::test_wire::client(&script, hydration_session());
        let mail = crate::sync::registry::Slot::new(client.clone(), "primary");
        let foreign_mail = Arc::new(HashMap::from([(
            "shared".into(),
            crate::sync::registry::Slot::new(client, "shared"),
        )]));
        let foreign_id = ObjectId(super::super::foreign::encode_object("shared", "M1"));
        let yielded_id = foreign_id.clone();
        let input: AccountStream<ObjectId> = Box::pin(
            futures::stream::once(async move { yielded_id }).chain(futures::stream::pending()),
        );
        let mut events = stream(
            std::sync::Arc::new(
                crate::sync::registry::Registry::from_test(mail, foreign_mail).with_limits(
                    ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(2).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(2).unwrap(),
                    },
                ),
            ),
            input,
            Projection::FlagsOnly,
        );

        let event = events.next().await.expect("timed batch is emitted");
        let SyncEvent::Batch(batch) = event else {
            panic!("the timed route should produce a batch, got {event:?}");
        };
        assert_eq!(batch.items.len(), 1);
        assert_eq!(outcome_id(&batch.items[0]), foreign_id.0.as_str());

        let requests = crate::test_wire::api_bodies(&script);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["methodCalls"][0][1]["accountId"], "shared");
        assert_eq!(requests[0]["methodCalls"][0][1]["ids"], json!(["M1"]));
    }

    fn email(id: &str) -> crate::email::Email {
        serde_json::from_value(serde_json::json!({ "id": id, "keywords": { "$seen": true } }))
            .expect("email fixture decodes")
    }

    fn outcome_id(outcome: &ItemOutcome<HydratedObject>) -> &str {
        match outcome {
            ItemOutcome::Succeeded(success) => &success.item.0,
            ItemOutcome::Failed(failure) => &failure.item.0,
            ItemOutcome::Uncertain(uncertain) => &uncertain.item.0,
        }
    }

    fn reported_ids(outcomes: &[ItemOutcome<HydratedObject>]) -> Vec<&str> {
        let mut ids: Vec<&str> = outcomes.iter().map(outcome_id).collect();
        ids.sort_unstable();
        ids
    }

    /// The closed per-item contract: an id the server answered in NEITHER
    /// `list` nor `notFound` still has to leave on a lane. `notFound`
    /// decodes as empty when a server omits it, so relying on it alone
    /// makes the id evaporate - the engine's read-back then sees a
    /// hydration that reported nothing at all for a target it submitted.
    ///
    /// The class matters as much as the presence: `Protocol(PartialResponse)`
    /// retries (the next `Email/get` normally answers), where a terminal
    /// contract violation would drop the id for good.
    #[test]
    fn an_id_answered_in_neither_list_nor_not_found_becomes_a_retryable_partial_response() {
        let requested = vec![
            ObjectId("m0".to_string()),
            ObjectId("m1".to_string()),
            ObjectId("m2".to_string()),
        ];
        // `m1` came back; `m2` was declared missing; `m0` was simply
        // dropped, with an EMPTY `notFound` - exactly what an omitted
        // `notFound` decodes to.
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("m1")],
            &[EmailId::new("m2")],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(reported_ids(&outcomes), vec!["m0", "m1", "m2"]);

        let m0 = outcomes
            .iter()
            .find(|outcome| outcome_id(outcome) == "m0")
            .expect("m0 is accounted for");
        let ItemOutcome::Failed(failure) = m0 else {
            panic!("an unanswered id is a failure, got {m0:?}");
        };
        assert!(matches!(
            failure.error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        ));
        assert!(failure.error.recovery().is_retryable());
        assert!(!failure.error.recovery().is_terminal());
        // The method response itself arrived; only this id's answer did
        // not. Defaulting to `Unsent` would tell the consumer nothing
        // crossed the wire.
        assert_eq!(
            failure.error.telemetry_fields().transmission_state,
            Some(bifrost_types::TransmissionState::Acknowledged)
        );

        let m2 = outcomes
            .iter()
            .find(|outcome| outcome_id(outcome) == "m2")
            .expect("m2 is accounted for");
        let ItemOutcome::Failed(failure) = m2 else {
            panic!("a notFound id is a failure, got {m2:?}");
        };
        // A declared `notFound` is a different fact from an unanswered
        // id: the object is gone, so retrying it forever is wrong.
        assert!(matches!(
            failure.error.kind(),
            bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
        ));

        assert!(matches!(
            outcomes
                .iter()
                .find(|outcome| outcome_id(outcome) == "m1")
                .expect("m1 is accounted for"),
            ItemOutcome::Succeeded(_)
        ));
    }

    #[test]
    fn repeated_submitted_ids_each_receive_an_outcome() {
        let requested = vec![ObjectId("m1".to_string()), ObjectId("m1".to_string())];
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("m1")],
            &[],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(outcomes.len(), 2);
        assert!(
            outcomes
                .iter()
                .all(|outcome| matches!(outcome, ItemOutcome::Succeeded(_)))
        );
        assert_eq!(reported_ids(&outcomes), vec!["m1", "m1"]);
    }

    #[test]
    fn an_id_answered_by_two_rows_fails_retryably_instead_of_taking_one() {
        let requested = vec![ObjectId("m1".to_string())];
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("m1"), email("m1")],
            &[],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );
        let [ItemOutcome::Failed(failure)] = outcomes.as_slice() else {
            panic!("one failed outcome expected");
        };
        assert_eq!(
            failure.error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        );
    }

    /// Outcomes are keyed by the id the CALLER submitted. A foreign id is
    /// qualified with its owning account and goes on the wire stripped to
    /// its native form, so transcribing the echoed id would answer under
    /// an id the caller never handed in.
    #[test]
    fn a_foreign_id_is_answered_under_the_qualified_id_the_caller_submitted() {
        let qualified = ObjectId(super::super::foreign::encode_object("acct-9", "M1"));
        let requested = vec![qualified.clone()];
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("M1")],
            &[],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "acct-9",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("acct-9", true),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcome_id(&outcomes[0]), qualified.0);
        let ItemOutcome::Succeeded(success) = &outcomes[0] else {
            panic!("the foreign id hydrated");
        };
        assert_eq!(success.output.id, qualified);
    }

    /// Metadata hydration is the attribution channel for foreign changes:
    /// the account-level change stream emits only qualified ids, and the
    /// consumer learns WHICH shared folder a message sits in from the
    /// hydrated memberships. So the metadata entry must come back in the
    /// owner's namespace, exactly as the foreign inventory walk mints it:
    /// bare native `mailboxIds` collide with same-id primary mailboxes,
    /// and bare entry/blob ids would route later reads through the
    /// primary account.
    #[test]
    fn a_foreign_metadata_hydration_is_qualified_like_the_foreign_inventory() {
        let qualified = ObjectId(super::super::foreign::encode_object("acct-9", "M1"));
        let requested = vec![qualified.clone()];
        let answered: crate::email::Email = serde_json::from_value(serde_json::json!({
            "id": "M1",
            "blobId": "B1",
            "threadId": "T1",
            "size": 10,
            "mailboxIds": {"inbox": true},
            "keywords": {}
        }))
        .expect("email fixture decodes");

        let outcomes = reconcile_hydration(
            &requested,
            vec![answered],
            &[],
            JmapProjection::Metadata,
            &bifrost_types::ServerVersion::jmap_state(
                "acct-9",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("acct-9", true),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(outcomes.len(), 1);
        let ItemOutcome::Succeeded(success) = &outcomes[0] else {
            panic!("the foreign id hydrated: {:?}", outcomes[0]);
        };
        let HydratedObjectKind::Metadata(entry) = &success.output.kind else {
            panic!("expected a metadata entry");
        };
        assert_eq!(
            entry.id, qualified,
            "the entry id must match the submitted id"
        );
        assert_eq!(
            entry.blob_id.as_ref().map(|blob| blob.0.as_str()),
            Some(super::super::foreign::encode_object("acct-9", "B1").as_str()),
            "a bare blob id would download through the primary account"
        );
        assert_eq!(
            entry.thread_id.as_ref().map(|thread| thread.0.as_str()),
            Some(super::super::foreign::encode_object("acct-9", "T1").as_str()),
            "a bare thread id would expand through the primary Thread/get, and on \
             an id collision a thread-keyed mutation would rewrite an unrelated \
             primary thread's messages"
        );
        assert!(
            entry
                .memberships
                .contains(&bifrost_types::MembershipScope::Folder(
                    super::super::foreign::encode_foreign("acct-9", "inbox")
                )),
            "membership must land in the owner's container namespace: {:?}",
            entry.memberships
        );
        assert!(
            !entry
                .memberships
                .contains(&bifrost_types::MembershipScope::Mailbox(
                    bifrost_types::MailboxId("inbox".to_string())
                )),
            "a bare native membership conflates the share with the primary"
        );
        assert!(
            entry
                .memberships
                .contains(&bifrost_types::MembershipScope::Owner(
                    bifrost_types::PrincipalId("acct-9".to_string())
                )),
            "the owner tag identifies the share"
        );

        // A primary id's metadata names the primary account, with the
        // personal `Mailbox` spelling and no owner tag.
        let bare = vec![ObjectId(super::super::foreign::encode_object(
            "primary", "M1",
        ))];
        let answered: crate::email::Email = serde_json::from_value(serde_json::json!({
            "id": "M1",
            "mailboxIds": {"inbox": true},
            "keywords": {}
        }))
        .expect("email fixture decodes");
        let outcomes = reconcile_hydration(
            &bare,
            vec![answered],
            &[],
            JmapProjection::Metadata,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );
        let ItemOutcome::Succeeded(success) = &outcomes[0] else {
            panic!("the primary id hydrated");
        };
        let HydratedObjectKind::Metadata(entry) = &success.output.kind else {
            panic!("expected a metadata entry");
        };
        assert_eq!(
            entry.memberships,
            vec![bifrost_types::MembershipScope::Mailbox(
                bifrost_types::MailboxId(
                    super::super::foreign::encode_foreign("primary", "inbox").0
                )
            )]
        );
    }

    /// Defense in depth below the routing: an unroutable id never reaches
    /// a fetch (`route_for_id` answers it locally), but should one ever be
    /// reconciled against another account's answer, its literal wire form
    /// can never correlate with an object that shares its native part.
    #[test]
    fn an_unregistered_foreign_id_is_never_correlated_with_a_primary_object() {
        let departed = ObjectId(super::super::foreign::encode_object("acct-gone", "M1"));
        let requested = vec![departed.clone()];
        // A primary message whose id collides with the foreign native id.
        // With the literal wire form the server cannot echo it for this
        // request, but a hostile/confused response must still not match.
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("M1")],
            &[],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            // Primary route: the account is not registered.
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcome_id(&outcomes[0]), departed.0);
        assert!(
            matches!(&outcomes[0], ItemOutcome::Failed(_)),
            "a same-native-id primary object must not answer the foreign id: {:?}",
            outcomes[0]
        );

        // And the wire form itself stays literal on the primary route.
        assert_eq!(wire_object_id(&departed, "primary"), departed.0);
        // ...while the owner's own route strips to the native id.
        assert_eq!(wire_object_id(&departed, "acct-gone"), "M1");
        assert_eq!(wire_object_id(&departed, "acct-other"), departed.0);
    }

    /// A response object that does not correlate with a submitted id is
    /// DISCARDED rather than minted into an outcome: emitting it would
    /// hand the consumer an id it never asked for while the id it did ask
    /// for stayed silent. A repeated answer still yields one outcome on the
    /// id's lane, but a failed one: two rows leave no single object to
    /// report.
    #[test]
    fn unrequested_repeated_and_id_less_response_objects_are_discarded() {
        let requested = vec![ObjectId("m0".to_string()), ObjectId("m1".to_string())];
        let id_less: crate::email::Email =
            serde_json::from_value(serde_json::json!({ "keywords": {} })).expect("decodes");
        let outcomes = reconcile_hydration(
            &requested,
            vec![email("m0"), email("m0"), email("stranger"), id_less],
            // A `notFound` naming an id that was never requested is
            // discarded on the same grounds.
            &[EmailId::new("also-a-stranger")],
            JmapProjection::FlagsOnly,
            &bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::Email,
                "s1",
            ),
            ("primary", false),
            crate::core::answer::AnswerContext::default(),
        );

        assert_eq!(reported_ids(&outcomes), vec!["m0", "m1"]);
        assert!(matches!(
            outcomes
                .iter()
                .find(|outcome| outcome_id(outcome) == "m0")
                .expect("m0 is accounted for"),
            ItemOutcome::Failed(_)
        ));
        // `m1` was never answered at all, so it rides the partial lane.
        assert!(matches!(
            outcomes
                .iter()
                .find(|outcome| outcome_id(outcome) == "m1")
                .expect("m1 is accounted for"),
            ItemOutcome::Failed(_)
        ));
    }
}
