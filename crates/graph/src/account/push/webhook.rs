//! The Graph `/subscriptions` webhook arm: per-scope resource construction,
//! subscribe (attach to a shared row or create it, with rollback), and
//! release (`push_unsubscribe` plus `close()`'s walk).
//!
//! Rows belong to the factory-shared store in `super::registry`; a handle
//! holds leases. The renewal session that keeps rows alive lives in
//! `super::renewal`.

use std::collections::BTreeMap;

use bifrost_types::{AccountError, AccountOperation, CursorScope, ErrorScope, SubscriptionHandle};

use crate::account::GraphAccount;
use crate::account::graph_error::{GraphErrorContext, into_account_error};
use crate::client::GraphClient;
use crate::webhooks::{
    create_subscription, delete_subscription, renew_subscription, subscription_is_gone,
};

use super::common::{
    DecodedHandle, PushEndpoint, account_closed_error, decode_handle, graph_handle,
    new_handle_token, unsupported_push_error, unsupported_push_scope_error,
};
use super::dispatch::{ArmOutcome, finalize_push_outcomes, handle_less, push_subscription};
use super::registry::{
    DeleteCompletion, DeleteTicket, Exchange, RowPlan, RowStatus, WebhookRegistry, WebhookStore,
};

/// How many times a subscribe transaction drops its lock set to delete debt
/// before it settles for deleting what remains under the set.
const PREREQUISITE_PASSES: usize = 4;

type Grouped = BTreeMap<String, Vec<(bifrost_types::SubmissionIndex, CursorScope)>>;

/// The webhook arm of `push_subscribe`: lease one row per resource, close the
/// ledger, and only then commit the leases and wake the renewal session.
///
/// The ledger is closed HERE, between the last row step and the commit, not
/// by the dispatcher afterwards. `finalize` is fallible (an unfiled or
/// double-filed lane id is this crate's invariant breaking); closed before the
/// commit, its failure path has leased nothing and only has to roll back the
/// rows this request created.
///
/// The row steps, rollback and commit run in a spawned task so a dropped
/// caller cannot strand them; see the comments at the spawn and on
/// `run_subscribe`.
pub(super) async fn subscribe_graph(
    account: GraphAccount,
    eligible: Vec<(
        bifrost_types::SubmissionIndex,
        CursorScope,
        crate::account::scope::GraphScope,
    )>,
    mut outcomes: bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    expected: &[bifrost_types::SubmissionIndex],
) -> Result<ArmOutcome, AccountError> {
    let Some(endpoint) = account.push_config.endpoint().cloned() else {
        return Err(unsupported_push_error());
    };
    // Graph webhooks reject any subscription whose `resource` we cannot
    // construct. A scope with no resource is refused into the failed lane,
    // where the caller sees exactly which scope was declined and keeps
    // polling coverage for it, while its subscribable siblings still get a
    // live subscription.
    let mut grouped: Grouped = BTreeMap::new();
    for (item, scope, parsed) in eligible {
        match parsed.subscription_resource(&account) {
            Ok(Some(resource)) => {
                grouped.entry(resource).or_default().push((item, scope));
            }
            Ok(None) => outcomes.push_failed(item, unsupported_push_scope_error(scope)),
            Err(error) => {
                // A stale shared mailbox has no subscribable resource.
                outcomes.push_failed(
                    item,
                    into_account_error(
                        error,
                        GraphErrorContext::graph(AccountOperation::PushSubscribe)
                            .with_scope(ErrorScope::Cursor(scope)),
                    ),
                );
            }
        }
    }
    if grouped.is_empty() {
        return handle_less(finalize_push_outcomes(outcomes, expected)?);
    }

    // Mint the handle's random token BEFORE the first request.
    // `new_handle_token` is fallible (the host entropy source can fail; that
    // is `Internal(RuntimeFailure)`, never retried), and a failure here has
    // written nothing. The handle itself is assembled after the row steps,
    // because it embeds the server ids (see `common::decode_handle`).
    let token = new_handle_token()?;

    // A closed account must not gain leases. Refusing here, before the first
    // request, keeps the common case (subscribing on a dead account) from
    // touching the server at all; the task re-checks under its locks and
    // again right before the commit.
    if account.shutdown.is_cancelled() {
        return Err(account_closed_error());
    }
    // Before the transaction can leave debt (a failed prerequisite DELETE or
    // rollback), so the first subscribe's own debt has a sweeper.
    ensure_debt_sweeper(&account, &tokio::runtime::Handle::current());

    // Everything from here on runs in a task the ACCOUNT's runtime owns, and
    // this future only waits on it. `push_subscribe` is a caller-visible
    // future and callers drop those (a timeout, a `select!`, an aborted
    // reattach); dropped mid-way, a body that ran inline would strand every
    // server-side create made so far, skip the rollback DELETEs, or leave a
    // committed lease whose handle nobody received. A spawned task is not torn
    // down by its awaiter going away, so the steps, the rollback and the
    // commit each run to completion.
    //
    // Nothing is spawned, and nothing has been written, until this future is
    // first polled and reaches this point, so a future dropped before its
    // first poll has nothing to leak: the guard is the spawn itself, not an
    // object constructed inside the async body.
    //
    // The hand-off is two-phase because a delivered result is not a received
    // one: a `oneshot` send succeeds while the receiver is alive even if the
    // receiver's future is then dropped without ever being polled again, and
    // the value dies with it. The waiter therefore acks, in the same
    // synchronous step that takes the result, and the task treats a missing
    // ack (or a failed send) as "the handle was never received" and releases
    // it. Exactly one side ever cleans up.
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<()>();
    // Admitted through the account's push registry, so `close()` waits for
    // the transaction; refused once close has sealed it.
    let tasks = account.push_tasks.clone();
    let shutdown = account.shutdown.clone();
    let request = SubscribeRequest {
        endpoint,
        grouped,
        token,
        outcomes,
        expected: expected.to_vec(),
    };
    if !tasks.admit(move || {
        // Push maintenance runs as live work, not as unclassified
        // (Interactive) work: the caller's class does not cross a spawn.
        tokio::spawn(
            bifrost_types::WorkClass::Live
                .scope(run_subscribe(account, request, result_tx, ack_rx)),
        )
    }) {
        return Err(account_closed_error());
    }
    let Ok(result) = result_rx.await else {
        // The task ended without answering: it panicked, or the runtime is
        // shutting down under it. Nothing more can be done from here.
        return Err(into_account_error(
            crate::error::GraphError::RuntimeFailure {
                message: "the push_subscribe task ended without an answer".to_string(),
            },
            GraphErrorContext::graph(AccountOperation::PushSubscribe),
        ));
    };
    // A success with a handle taken after `close()` cancelled is not handed
    // out: the task stopped waiting for this ack when the token fired, and
    // the close walk releases the committed leases, so the handle would name
    // rows that are gone. Reading the token here, in the step that takes the
    // result, is the handoff's linearization point: a result taken before
    // the cancel is an ordinary success that close then retires, like any
    // handle outstanding at close. Errors and handle-less results pass
    // through unchanged. Not acked, so the task never treats it as received.
    if shutdown.is_cancelled()
        && result
            .as_ref()
            .is_ok_and(|subscription| subscription.handle().is_some())
    {
        return Err(account_closed_error());
    }
    // No await between taking the result and acking it: there is no drop
    // point between "received" and "acknowledged".
    let _ = ack_tx.send(());
    result
}

/// Everything the spawned subscribe task owns.
struct SubscribeRequest {
    endpoint: super::common::PushEndpoint,
    grouped: Grouped,
    /// The random part of the handle, minted before any request.
    token: String,
    outcomes: bifrost_types::BatchOutcomeBuilder<CursorScope, bifrost_types::SubmissionIndex>,
    expected: Vec<bifrost_types::SubmissionIndex>,
}

/// The spawned half of the webhook `push_subscribe`: lease, commit, and hand
/// the result to the waiter, releasing the handle again if the waiter never
/// took it.
///
/// What cannot be made safe, and why:
/// - A create whose response never arrived (a timeout, a reset) may have
///   succeeded on Graph. The subscription id exists only in the response we
///   did not read, so there is nothing to DELETE by; it lives until Graph's
///   own expiry, set by the provider after the basic-notification request, and
///   posts to the receiver meanwhile, and a later create for that resource
///   answers 409, as does a row left by a crashed previous process.
///   Decided: under the one-factory-per-account contract (a single active
///   writer), an Outlook user expects push restored after a crash, with delta
///   catching up, so a VERIFIED orphan is deleted and the create retried once.
///   Overlapping live deployments are outside that contract and are not
///   defended. Not built, because selecting the row needs Graph evidence not
///   yet observed: Graph's duplicate key is resource plus changeType (not the
///   notification URL), its 409 message is documented to name the existing
///   subscription but in no structured field, and how `resource` reads back
///   on `GET /subscriptions` (`/me` against `/users/{id}`, case-sensitive
///   encoded folder ids) is unprobed. Guessing deletes the wrong row or never
///   matches. When built it must: fail closed on unrecognized evidence; cover
///   all three create paths (`lease_row`'s fresh create, its terminated-row
///   recreate, and the renewal worker's recreate) with their own settlement
///   rules; refuse to delete an id the store holds; hold the resource's lock
///   through lookup, delete, retry and settlement; treat a failed lookup or orphan
///   DELETE as a prerequisite failure, never a permission lane; retry once,
///   so an unresolved duplicate still fails the whole request.
/// - A process exit or runtime shutdown kills this task like any other, with
///   the same result for whatever it had created.
async fn run_subscribe(
    account: GraphAccount,
    request: SubscribeRequest,
    result_tx: tokio::sync::oneshot::Sender<Result<ArmOutcome, AccountError>>,
    ack_rx: tokio::sync::oneshot::Receiver<()>,
) {
    // The resource locks are released inside `create_and_register`, before
    // this waits for the ack: an abandoned or never-polled caller must not
    // hold up other row-lifecycle steps on those resources.
    let result = create_and_register(&account, request).await;
    // Only a success committed leases, and the success names its handle.
    let Some(handle) = result
        .as_ref()
        .ok()
        .and_then(|subscription| subscription.handle().cloned())
    else {
        // Nothing committed, so nothing to release; a dropped waiter has
        // nobody to tell.
        let _ = result_tx.send(result);
        return;
    };
    // The ack wait yields to shutdown: the commit preceded the cancel (it is
    // refused otherwise), so `close()`'s walk owns these leases, and a waiter
    // that is alive but never polled again must not hold the close.
    let received = result_tx.send(result).is_ok()
        && tokio::select! {
            ack = ack_rx => ack.is_ok(),
            () = account.shutdown.cancelled() => return,
        };
    if received || account.shutdown.is_cancelled() {
        return;
    }
    // The leases are committed and renewable, but no caller holds the
    // handle, so no `push_unsubscribe` will ever name it. Release it the way
    // a caller would. A failed DELETE condemns the lease, which is exactly
    // what lets `close()` retry it.
    if let Err(error) = unsubscribe_graph(account, handle).await {
        let telemetry = error.telemetry_fields();
        tracing::warn!(
            target: "bifrost_graph::push",
            message_key = telemetry.message_key,
            recovery = telemetry.recovery_discriminant,
            "could not release a Graph webhook subscription whose subscribe was abandoned"
        );
    }
}

/// How one resource step of a subscribe failed.
enum StepError {
    /// The POST for this resource was refused. A permission refusal is the
    /// resource's lane failure; anything else fails the whole request.
    Create(AccountError),
    /// A prerequisite (the DELETE of an unowned row, the recovery PATCH of a
    /// terminated one) failed. Always whole-request: the permission laning
    /// rationale is about a standing refusal to SUBSCRIBE, which a failed
    /// prerequisite does not show.
    Prerequisite(AccountError),
    /// The row must be DELETEd first and the caller asked not to wait for
    /// that under the lock (see `lease_row`).
    Debt,
}

/// What one resource step leaves for the commit.
struct Leased {
    resource: String,
    covered: Vec<(bifrost_types::SubmissionIndex, CursorScope)>,
    /// The row was recovered from a terminal failure for this request, so
    /// the new lease is owed a gap like every other holder.
    recovered: bool,
}

async fn create_and_register(
    account: &GraphAccount,
    request: SubscribeRequest,
) -> Result<ArmOutcome, AccountError> {
    let SubscribeRequest {
        endpoint,
        grouped,
        token,
        mut outcomes,
        expected,
    } = request;
    let expected = expected.as_slice();
    let store = std::sync::Arc::clone(account.webhooks.store());
    let client = account.mailboxes.primary();
    let tasks = &account.push_tasks;
    let resources: Vec<String> = grouped.keys().cloned().collect();
    // The whole multi-resource transaction holds the lifecycle locks of every
    // resource it names from its plan until its leases are committed or its
    // introduced rows disposed of, so no other subscriber can attach to (or
    // delete) a row this request created. Only those resources: a slow
    // create here never stalls row work on any other resource of the factory.
    //
    // Phase A clears the rows that must be DELETEd before anything is
    // created (`RowPlan::Debt`) WITHOUT holding the set across those
    // DELETEs: a joined release DELETE of an old inbox row could otherwise
    // stall this request's calendar row, and every other request's work on
    // it, for as long as Graph took to answer. Debt is claimed (or joined)
    // under the set, the set is dropped, the DELETEs awaited, and the set
    // retaken and re-planned. Nothing provisional exists yet, so dropping the
    // set exposes nothing. Attempt ownership is carried by server id: an own
    // attempt that fails ends the request (a prerequisite failure); a joined
    // attempt that fails is someone else's verdict and earns one pass that
    // claims its own, and a second joined failure on the same id ends the
    // request with it.
    let mut joined_failures: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut passes = 0_usize;
    let (exchange, plans) = loop {
        let exchange = store.lock(resources.iter().cloned()).await;
        // Acquisition fence: a `close()` that cancelled while this waited for
        // the locks has a walk to run; this request adds nothing.
        if account.shutdown.is_cancelled() {
            return Err(account_closed_error());
        }
        let plans = store.plan_rows(&exchange, resources.iter().cloned());
        let debts: Vec<&String> = plans
            .iter()
            .filter(|(_, plan)| *plan == RowPlan::Debt)
            .map(|(resource, _)| resource)
            .collect();
        // After the last pass, phase B deletes whatever debt remains under the
        // set (`lease_row`): it only happens when peers keep creating and
        // abandoning rows on these resources, and finishing the request is
        // worth more to the user than one more round of contention.
        if debts.is_empty() || passes == PREREQUISITE_PASSES {
            break (exchange, plans);
        }
        passes += 1;
        let tickets: Vec<DeleteTicket> = debts
            .into_iter()
            .filter_map(|resource| store.begin_prerequisite_delete(&exchange, resource))
            .collect();
        drop(exchange);
        let started: Vec<_> = tickets
            .into_iter()
            .map(|ticket| {
                let own = matches!(ticket, DeleteTicket::Own(_));
                let server_id = ticket.server_id().to_string();
                let done = start_delete(tasks, client, ticket);
                async move { (own, server_id, done.await) }
            })
            .collect();
        for (own, server_id, result) in futures::future::join_all(started).await {
            if let Err(error) = result
                && (own || !joined_failures.insert(server_id))
            {
                return Err(error);
            }
        }
    };
    // Phase B: run the pinned plan. Server ids this request introduces are
    // recorded at install, and every exit before the commit disposes of them
    // (`dispose_introduced`): a row some live lease still holds stays, any
    // other is condemned and DELETEd through the ledger.
    let mut introduced: Vec<(String, String)> = Vec::new();
    let mut leased: Vec<Leased> = Vec::new();
    for ((resource, covered), (planned, plan)) in grouped.into_iter().zip(plans) {
        debug_assert_eq!(resource, planned);
        // No fresh server write once close has begun: the commit would be
        // refused anyway, and each further POST or PATCH holds this set's
        // locks (which close's walk waits on) for one more round trip.
        if account.shutdown.is_cancelled() {
            dispose_introduced(account, exchange, &introduced).await;
            return Err(account_closed_error());
        }
        let step = match plan {
            RowPlan::Debt => {
                lease_row(
                    &store,
                    client,
                    tasks,
                    &exchange,
                    &endpoint,
                    &resource,
                    &account.shutdown,
                    Some(&mut joined_failures),
                )
                .await
            }
            plan => {
                execute_plan(
                    &store,
                    client,
                    &exchange,
                    &endpoint,
                    &resource,
                    &account.shutdown,
                    plan,
                )
                .await
            }
        };
        match step {
            Ok(done) => {
                if let Some(server_id) = done.introduced {
                    introduced.push((resource.clone(), server_id));
                }
                for (item, scope) in &covered {
                    outcomes.push_succeeded(*item, scope.clone());
                }
                leased.push(Leased {
                    resource,
                    covered,
                    recovered: done.step == RowStep::Recovered,
                });
            }
            Err(StepError::Create(error)) if is_standing_resource_refusal(&error) => {
                // A permission refusal names THIS resource: a token that can
                // list calendars with Calendars.ReadBasic still cannot
                // subscribe to `/events` without Calendars.Read. It is that
                // group's lane failure, so mail subscriptions created
                // beside it survive; an Outlook user missing calendar
                // consent still expects live mail. Only a permission refusal
                // is a lane failure: it stays true until consent changes,
                // so recording the scopes as unaccepted loses nothing,
                // whereas a transient failure filed per lane would drop
                // those scopes from the engine's accepted set and never be
                // retried. Everything else keeps the whole-request rollback.
                for (item, scope) in covered {
                    let scoped = error
                        .clone()
                        .into_builder()
                        .scope(bifrost_types::ErrorScope::Cursor(scope))
                        .try_build()
                        .unwrap_or_else(|_| error.clone());
                    outcomes.push_failed(item, scoped);
                }
            }
            Err(StepError::Debt) => {
                // Unreachable: this caller deletes debt under the set.
                dispose_introduced(account, exchange, &introduced).await;
                return Err(push_error(crate::error::GraphError::Internal {
                    message: "a subscribe step met debt it was told to delete".to_string(),
                }));
            }
            Err(StepError::Create(error) | StepError::Prerequisite(error)) => {
                // No lease of this request is committed and no handle is
                // returned, so nothing downstream could reach a row this
                // request created. Cleanup is best effort: preserve the error
                // the caller needs to act on even if a DELETE fails (the row
                // then stays in the store as debt).
                //
                // This disposes only of what we hold ids for. THIS create may
                // itself have succeeded on Graph (a timeout after the server
                // acted): its id is unknowable, see `run_subscribe`.
                dispose_introduced(account, exchange, &introduced).await;
                return Err(error);
            }
        }
    }

    // Every lane must be filed before anything becomes live. See the
    // function doc: on this path nothing is leased, so disposing of the
    // introduced rows is the whole cleanup.
    let outcomes = match finalize_push_outcomes(outcomes, expected) {
        Ok(outcomes) => outcomes,
        Err(error) => {
            dispose_introduced(account, exchange, &introduced).await;
            return Err(error);
        }
    };
    // Every group refused on permission: the handle-less outcome, which the
    // dispatcher turns into the whole-request refusal carrying each cause.
    if leased.is_empty() {
        dispose_introduced(account, exchange, &introduced).await;
        return handle_less(outcomes);
    }

    store.pass_commit_gate().await;
    // A `close()` that cancelled while the requests were in flight hands out
    // no handle. The authoritative fence is `commit_leases` itself, which
    // refuses once close's walk has retired the instance; this cheaper check
    // only spares building a handle the walk would release.
    if account.shutdown.is_cancelled() {
        dispose_introduced(account, exchange, &introduced).await;
        return Err(account_closed_error());
    }
    let ids: Vec<String> = leased
        .iter()
        .filter_map(|leased| store.server_id(&exchange, &leased.resource))
        .collect();
    // Mint before the commit; the handle carries the server ids.
    let handle = graph_handle(
        &token,
        own_binding(account).as_deref(),
        ids.iter().map(String::as_str),
    );
    // The answer is built before the commit for the same reason the ledger
    // is closed before it: its failure must leave nothing leased.
    let subscription = match push_subscription(Some(handle.clone()), outcomes) {
        Ok(subscription) => subscription,
        Err(error) => {
            dispose_introduced(account, exchange, &introduced).await;
            return Err(error);
        }
    };
    let mut leases = Vec::with_capacity(leased.len());
    for Leased {
        resource,
        covered,
        recovered,
    } in leased
    {
        leases.push((
            resource,
            covered.into_iter().map(|(_, scope)| scope).collect(),
            recovered,
        ));
    }
    account.webhooks.remember_runtime();
    if !store.commit_leases(&exchange, account.webhooks.sink(), &handle, leases) {
        // Close's walk retired this instance first, so it did not enumerate
        // these leases: none is installed, and what this request introduced
        // is disposed of here instead.
        dispose_introduced(account, exchange, &introduced).await;
        return Err(account_closed_error());
    }
    if let Some(revision) = account.webhooks.refresh_withdrawn_revision() {
        reconcile_scopes_in_background(account, revision);
    }
    drop(exchange);
    Ok(subscription)
}

/// What a resource step did to the row it leases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowStep {
    /// A healthy row another lease already holds: no request was sent.
    Attached,
    /// A fresh row this request created, provisional until the commit.
    Created,
    /// A terminated row brought back for this request.
    Recovered,
}

fn push_error(error: crate::error::GraphError) -> AccountError {
    into_account_error(
        error,
        GraphErrorContext::graph(AccountOperation::PushSubscribe),
    )
}

fn release_error(error: crate::error::GraphError) -> AccountError {
    into_account_error(
        error,
        GraphErrorContext::graph(AccountOperation::PushUnsubscribe),
    )
}

/// Make `resource` leasable for one subscribe, under its lifecycle lock.
///
/// A healthy shared row is attached to as it is: Graph would refuse a second
/// subscription for the resource, and the row already delivers to the same
/// receiver. A terminated row is recovered first (a lease must not be handed
/// coverage nobody is renewing): a PATCH that succeeds revives it, a 404/410
/// means it is gone and a fresh create replaces it. A row nobody holds live
/// (only condemned leases, or a failed rollback's debt) may or may not still
/// exist on Graph, so it is DELETEd before a fresh create; creating beside it
/// would answer 409. That DELETE goes through the store's DELETE ledger: a
/// release already deleting the row is joined rather than duplicated, and
/// only if that joined attempt failed does this make one of its own. A
/// failure of its own attempt is the prerequisite failure.
///
/// With `delete_under_lock` `None` (a withdrawal pass), a row that must be
/// DELETEd first is not deleted here: `StepError::Debt` sends the caller to
/// delete it with the lock dropped and re-decide. With `Some` (a subscribe
/// transaction's fallback for debt that outlived phase A's passes, carrying
/// phase A's joined-failure record), it is deleted under the lock: the one
/// path where a DELETE is awaited under a lifecycle lock.
#[allow(clippy::too_many_arguments)]
async fn lease_row(
    store: &std::sync::Arc<WebhookStore>,
    client: &GraphClient,
    tasks: &crate::account::push_tasks::PushTasks,
    exchange: &Exchange,
    endpoint: &super::common::PushEndpoint,
    resource: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    mut delete_under_lock: Option<&mut std::collections::HashSet<String>>,
) -> Result<StepDone, StepError> {
    let step = |plan| execute_plan(store, client, exchange, endpoint, resource, shutdown, plan);
    // Re-dispatched after an unowned row's DELETE: by then the row is gone,
    // or a scope restoration (which takes only the state lock) made it live
    // again before the DELETE condemned it, and it is attached to.
    loop {
        break match store.status(exchange, resource) {
            RowStatus::Live => step(RowPlan::Attach).await,
            RowStatus::Terminated { server_id } => step(RowPlan::Recover { server_id }).await,
            RowStatus::Unowned { .. } => {
                let Some(joined_failures) = delete_under_lock.as_deref_mut() else {
                    return Err(StepError::Debt);
                };
                // A success forgets the row, so the next pass finds nothing to
                // delete. A failed JOINED attempt is someone else's verdict: this
                // makes one attempt of its own before giving up. Joined
                // failures are counted per server id across the caller's
                // passes (a subscribe's phase A hands its record on).
                while let Some(ticket) = store.begin_prerequisite_delete(exchange, resource) {
                    let own = matches!(ticket, DeleteTicket::Own(_));
                    let server_id = ticket.server_id().to_string();
                    // Awaited under this resource's lock: the DELETE task never
                    // takes a lifecycle lock, so this cannot deadlock.
                    if let Err(error) = launch_delete(tasks, client, ticket).await
                        && (own || !joined_failures.insert(server_id))
                    {
                        return Err(StepError::Prerequisite(error));
                    }
                }
                // The prerequisite loop ends only once the row is gone or held
                // live, so the next dispatch is never `Unowned` again.
                continue;
            }
            RowStatus::Absent => step(RowPlan::Create).await,
        };
    }
}

/// What one resource step did, and the server id it introduced (a fresh
/// create, or a recovery's replacement create), which the transaction must
/// dispose of if it leaves without committing a lease on it.
struct StepDone {
    step: RowStep,
    introduced: Option<String>,
}

/// Run one planned resource step under the row's lifecycle lock. `Debt` is
/// not a step: the caller deletes it first (`lease_row` or phase A).
async fn execute_plan(
    store: &WebhookStore,
    client: &GraphClient,
    exchange: &Exchange,
    endpoint: &super::common::PushEndpoint,
    resource: &str,
    shutdown: &tokio_util::sync::CancellationToken,
    plan: RowPlan,
) -> Result<StepDone, StepError> {
    // No fresh server write once close has begun: the install would be
    // refused anyway, and the write and its cleanup spend the close budget.
    if plan != RowPlan::Attach && shutdown.is_cancelled() {
        return Err(StepError::Prerequisite(account_closed_error()));
    }
    let create = || async {
        create_subscription(
            client,
            resource,
            &endpoint.webhook_url,
            &endpoint.client_state,
            None,
        )
        .await
        .map_err(|error| StepError::Create(push_error(error)))
    };
    match plan {
        RowPlan::Attach => Ok(StepDone {
            step: RowStep::Attached,
            introduced: None,
        }),
        RowPlan::Recover { server_id } => {
            match renew_subscription(client, &server_id, None).await {
                Ok(expires_at) => {
                    store.recover(exchange, resource, None, expires_at);
                    Ok(StepDone {
                        step: RowStep::Recovered,
                        introduced: None,
                    })
                }
                Err(error) if subscription_is_gone(&error) => {
                    // The replacement is a fresh server write: none once
                    // close has begun (the commit would be refused anyway).
                    if shutdown.is_cancelled() {
                        return Err(StepError::Prerequisite(account_closed_error()));
                    }
                    let response = create().await?;
                    let id = response.id.clone();
                    store.recover(
                        exchange,
                        resource,
                        Some(response.id),
                        response.expiration_date_time,
                    );
                    Ok(StepDone {
                        step: RowStep::Recovered,
                        introduced: Some(id),
                    })
                }
                Err(error) => Err(StepError::Prerequisite(push_error(error))),
            }
        }
        RowPlan::Create => {
            let response = create().await?;
            let id = response.id.clone();
            store.insert_row(
                exchange,
                resource.to_string(),
                response.id,
                response.expiration_date_time,
            );
            store.pass_create_gate().await;
            Ok(StepDone {
                step: RowStep::Created,
                introduced: Some(id),
            })
        }
        RowPlan::Debt => Err(StepError::Prerequisite(push_error(
            crate::error::GraphError::Internal {
                message: "a subscribe step was planned over undeleted debt".to_string(),
            },
        ))),
    }
}

/// Whether a subscription create was refused for lack of permission on its
/// resource, a standing fact rather than a transport, throttle or server
/// fault.
///
/// A 409 duplicate-subscription refusal is deliberately NOT laned. Rows are
/// shared through the store, so a 409 now means a row this store does not
/// know (left by a previous process, or by a second factory for the same
/// credentials). Laning it would report the scopes as refused while that
/// unknown row may still be delivering; whole-request failure keeps the
/// caller's earlier coverage (a reopen's old handle) installed instead.
///
/// This trusts the classifier's `PermissionDenied`. A Conditional Access
/// claims challenge (403 with a Bearer `insufficient_claims` challenge) is
/// recoverable by re-authenticating, not by consent; the classifier maps it to
/// `Authentication(ReauthorizationRequired)`, so it is never laned here and
/// fails the whole request instead.
fn is_standing_resource_refusal(error: &AccountError) -> bool {
    matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Authorization(
            bifrost_types::AccessErrorKind::PermissionDenied
        )
    )
}

/// A transaction leaving without committing: dispose of every server id it
/// introduced. Each is re-decided under its row's lock (`WebhookStore::
/// dispose_introduced`: kept if a live lease holds the row, else condemned
/// and its DELETE claimed), every ticket is planned before any is awaited,
/// and the locks are dropped before the DELETEs run, each in its own tracked
/// task. A failed DELETE leaves the row as cleanup debt, which the account's
/// debt sweeper retries on its timer (`ensure_debt_sweeper`), the next
/// subscribe for that resource deletes before creating beside it, and any
/// close retries. Failures are logged by their attempt, not returned: the
/// caller needs the error that failed the request.
async fn dispose_introduced(
    account: &GraphAccount,
    exchange: Exchange,
    introduced: &[(String, String)],
) {
    let store = account.webhooks.store();
    let tickets: Vec<DeleteTicket> = introduced
        .iter()
        .filter_map(|(resource, server_id)| {
            store.dispose_introduced(&exchange, resource, server_id)
        })
        .collect();
    drop(exchange);
    let _ = run_tickets(&account.push_tasks, account.mailboxes.primary(), tickets).await;
}

/// The account binding this instance mints into and checks against handles:
/// its engine `AccountId`, when an `AccountNet` is attached (always, in
/// production). With none attached, a bound `graph2:` handle matches nothing
/// and is left alone - the fail-safe direction, since this instance cannot
/// prove the handle is its own.
fn own_binding(account: &GraphAccount) -> Option<String> {
    account
        .mailboxes
        .primary()
        .account_net()
        .map(|net| super::common::account_binding(net.account()))
}

pub(super) fn set_scope_withdrawn(account: &GraphAccount, scope: &CursorScope, withdrawn: bool) {
    if let Some(revision) = account.webhooks.set_scope_withdrawn(scope, withdrawn) {
        reconcile_scopes_in_background(account, revision);
    }
}

fn reconcile_scopes_in_background(account: &GraphAccount, revision: u64) {
    let Some(runtime) = account.webhooks.runtime() else {
        // No subscribe has committed. A later commit reconciles the mask.
        return;
    };
    let Some(endpoint) = account.push_config.endpoint().cloned() else {
        return;
    };
    ensure_debt_sweeper(account, &runtime);
    let shutdown = account.shutdown.clone();
    let client = account.mailboxes.primary().clone();
    let sink = account.webhooks.weak_sink();
    let store = std::sync::Arc::clone(account.webhooks.store());
    let mut revisions = account.webhooks.scope_revision();
    let tasks = account.push_tasks.clone();
    // A webhook producer: refused once `close()` has sealed the account; one
    // admitted before the seal is waited for by close's join, and its lease
    // install is refused once close's walk has retired the instance.
    let _ = account.push_tasks.admit(move || {
        runtime.spawn(bifrost_types::WorkClass::Live.scope(async move {
            loop {
                if *revisions.borrow_and_update() != revision {
                    return;
                }
                {
                    let Some(sink) = sink.upgrade() else {
                        return;
                    };
                    let registry = WebhookRegistry::with_sink(std::sync::Arc::clone(&store), sink);
                    if !reconcile_scopes(&registry, &client, &tasks, &endpoint, &shutdown, revision)
                        .await
                    {
                        return;
                    }
                }
                // Sleeping cleanup must not keep a dropped account's other
                // leases alive. A newer scope change owns the next pass.
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    _ = revisions.changed() => return,
                    () = tokio::time::sleep(super::renewal::RENEWAL_CHECK_INTERVAL) => {}
                }
            }
        }))
    });
}

async fn reconcile_scopes(
    registry: &WebhookRegistry,
    client: &GraphClient,
    tasks: &crate::account::push_tasks::PushTasks,
    endpoint: &PushEndpoint,
    shutdown: &tokio_util::sync::CancellationToken,
    revision: u64,
) -> bool {
    let store = registry.store();
    let mut retry = false;
    for (handle, resource) in registry.scope_intents() {
        let mut joined_failures = std::collections::HashSet::new();
        'resource: loop {
            // One resource's lock at a time. Cleanup has its own retry pass and
            // never produces a renewal-lane failure or waits on its gate.
            let exchange = store.lock([resource.clone()]).await;
            if shutdown.is_cancelled() || !registry.is_current_revision(revision) {
                return false;
            }
            let Some(scopes) = registry.wanted_scopes(&handle, &resource) else {
                break 'resource;
            };
            let lease = store.lease(&exchange, &resource, &handle);
            if scopes.is_empty() {
                // Re-decided under the store lock that scope restoration also
                // takes: a restore that landed since the read above wins.
                let restored = || {
                    !registry.is_current_revision(revision)
                        || registry
                            .wanted_scopes(&handle, &resource)
                            .is_none_or(|scopes| !scopes.is_empty())
                };
                if lease.is_some()
                    && let Some(ticket) = store.begin_release(
                        &exchange,
                        &resource,
                        &handle,
                        &std::collections::HashSet::new(),
                        restored,
                    )
                {
                    // The DELETE runs without the lock; see `begin_release`.
                    drop(exchange);
                    retry |= launch_delete(tasks, client, ticket).await.is_err();
                }
            } else if let Some(lease) = &lease
                && !lease.condemned
                && scopes.iter().all(|scope| lease.scopes.contains(scope))
            {
                if lease.scopes != scopes {
                    // A refusal means a newer pass or close owns what follows.
                    let _ = store.set_live_scopes(
                        &exchange,
                        registry.sink(),
                        &handle,
                        &resource,
                        scopes,
                        revision,
                    );
                }
            } else {
                // Existing healthy siblings let us restore without a request.
                // A deleted row must be reacquired before the handle covers it.
                //
                // A row that must be DELETEd first is deleted WITHOUT this
                // resource's lock held, then the resource re-decided from the
                // top: a multi-resource subscribe that already holds an
                // earlier-sorting resource and waits for this one would
                // otherwise wait out the DELETE with that resource held too.
                if matches!(
                    store.status(&exchange, &resource),
                    RowStatus::Unowned { .. }
                ) && let Some(ticket) = store.begin_prerequisite_delete(&exchange, &resource)
                {
                    let own = matches!(ticket, DeleteTicket::Own(_));
                    let server_id = ticket.server_id().to_string();
                    drop(exchange);
                    if launch_delete(tasks, client, ticket).await.is_err()
                        && (own || !joined_failures.insert(server_id))
                    {
                        retry = true;
                        break 'resource;
                    }
                    continue 'resource;
                }
                match lease_row(
                    store, client, tasks, &exchange, endpoint, &resource, shutdown, None,
                )
                .await
                {
                    // Became debt between the check above and the dispatch
                    // (a mask change needs no lifecycle lock): delete it with
                    // the lock dropped, from the top.
                    Err(StepError::Debt) => continue 'resource,
                    Ok(done) => {
                        // The install re-decides retirement, revision and the
                        // wanted scopes under the store lock: `close()`'s walk no
                        // longer waits for this pass, so an install after the
                        // walk enumerated must be refused, not landed unseen. A
                        // refused install leaves what `lease_row` introduced to
                        // be disposed of here.
                        if !store.set_live_scopes(
                            &exchange,
                            registry.sink(),
                            &handle,
                            &resource,
                            scopes,
                            revision,
                        ) && let Some(server_id) = done.introduced
                            && let Some(ticket) =
                                store.dispose_introduced(&exchange, &resource, &server_id)
                        {
                            drop(exchange);
                            // Logged by the attempt. A failure leaves an
                            // unleased row: rollback debt like a subscribe's.
                            // This pass does not retry it (its own retry walks
                            // intents, and the row is no intent's any more,
                            // and a superseded pass ends anyway); the
                            // account's debt sweeper does, as do the next
                            // subscribe of the resource and any close.
                            let _ = launch_delete(tasks, client, ticket).await;
                        }
                    }
                    Err(_) => retry = true,
                }
            }
            break 'resource;
        }
    }
    retry
}

/// Start this account's debt sweeper, once, if it is not closing.
///
/// Cleanup debt is a server subscription nobody wants any more whose DELETE
/// failed: a subscribe's rollback, a withdrawal pass's disposal of a row its
/// refused install created, a failed release. Every such path used to leave
/// it for the next subscribe of that resource or the next close, and Graph
/// keeps POSTing a live subscription to the receiver until its own expiry,
/// days for mail. An enterprise user who turns push off for a folder expects
/// the server side to stop too while the client stays open, not at the next
/// restart, so an open account retries the debt on its own timer.
///
/// Started by every push entry point (subscribe, withdrawal pass, release,
/// a renewal recreate's undo) before it can leave debt, and it scans before it first waits, so debt
/// left before it existed, including a sibling account's, is seen. It holds
/// no strong reference to the account: it ends on the shutdown token
/// (`close()` cancels it before its join) or when the account is dropped
/// (its topology sender goes, ending the receiver it waits on).
pub(super) fn ensure_debt_sweeper(account: &GraphAccount, runtime: &tokio::runtime::Handle) {
    if !account.webhooks.claim_debt_sweeper() {
        return;
    }
    let store = std::sync::Arc::clone(account.webhooks.store());
    let client = account.mailboxes.primary().clone();
    let tasks = account.push_tasks.clone();
    let shutdown = account.shutdown.clone();
    let topology = account.webhooks.topology();
    let admitted = account.push_tasks.admit(move || {
        runtime.spawn(
            bifrost_types::WorkClass::Live
                .scope(sweep_debt(store, client, tasks, shutdown, topology)),
        )
    });
    if !admitted {
        account.webhooks.unclaim_debt_sweeper();
    }
}

/// The debt sweeper's loop: see `ensure_debt_sweeper`. Passes are paced
/// factory-wide (`WebhookStore::begin_debt_pass`), so sibling accounts share
/// one schedule rather than each retrying the same id.
async fn sweep_debt(
    store: std::sync::Arc<super::registry::WebhookStore>,
    client: GraphClient,
    tasks: crate::account::push_tasks::PushTasks,
    shutdown: tokio_util::sync::CancellationToken,
    mut topology: tokio::sync::watch::Receiver<u64>,
) {
    let mut debt = store.debt_signal();
    loop {
        // Marked seen BEFORE the scan: a failure settling after this is a
        // change the wait below sees, never one marked seen unread.
        debt.borrow_and_update();
        let (rows, bare) = store.debt_candidates();
        if rows.is_empty() && !bare {
            store.debt_cleared();
            tokio::select! {
                () = shutdown.cancelled() => return,
                changed = topology.changed() => if changed.is_err() { return },
                _ = debt.changed() => {}
            }
            continue;
        }
        let wait = store.debt_pass_wait(tokio::time::Instant::now());
        tokio::select! {
            () = shutdown.cancelled() => return,
            changed = topology.changed() => {
                if changed.is_err() { return }
                continue;
            }
            () = tokio::time::sleep(wait) => {}
        }
        let Some(_permit) = store.begin_debt_pass(tokio::time::Instant::now()) else {
            continue;
        };
        let passes = rows.into_iter().map(|resource| {
            let store = &store;
            let (client, tasks, shutdown) = (&client, &tasks, &shutdown);
            async move {
                // Stop waiting for a busy resource once the account closes:
                // close's own walk sweeps the same debt.
                let exchange = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return,
                    exchange = store.lock([resource.clone()]) => exchange,
                };
                // No fresh claim once the account is closing: close's walk
                // owns the debt then, and a claim made after its attempt
                // failed would make close's join wait out a second one.
                // Claims already made are tracked and settle.
                if shutdown.is_cancelled() {
                    return;
                }
                let ticket = store.begin_debt_sweep(&exchange, &resource);
                drop(exchange);
                if let Some(ticket) = ticket {
                    // A failure is logged by its attempt and published again.
                    let _ = launch_delete(tasks, client, ticket).await;
                }
            }
        });
        let bare_tickets = if shutdown.is_cancelled() {
            Vec::new()
        } else {
            store.unclaimed_bare_tickets()
        };
        let bare = run_tickets(&tasks, &client, bare_tickets);
        let _ = futures::future::join(futures::future::join_all(passes), bare).await;
    }
}

/// `push_unsubscribe` for a webhook handle: release its leases.
///
/// Runs in an owned task admitted through the account's push registry, so a
/// dropped caller cannot leave a DELETE that succeeded unrecorded, and
/// `close()` waits for it. Once close has sealed the account the release is
/// refused with `AccountClosed`: close's own walk releases every lease this
/// account holds.
pub(super) async fn unsubscribe_graph(
    account: GraphAccount,
    handle: SubscriptionHandle,
) -> Result<(), AccountError> {
    ensure_debt_sweeper(&account, &tokio::runtime::Handle::current());
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    let tasks = account.push_tasks.clone();
    // A producer: a release installs no lease, so the walk cannot miss
    // anything it does, and its DELETE runs under no lock.
    let admitted = tasks.admit(move || {
        tokio::spawn(bifrost_types::WorkClass::Live.scope(async move {
            let _ = answer_tx.send(release_handle(&account, &handle).await);
        }))
    });
    if !admitted {
        return Err(account_closed_error());
    }
    answer_rx.await.unwrap_or_else(|_| {
        Err(push_error(crate::error::GraphError::RuntimeFailure {
            message: "the push_unsubscribe task ended without an answer".to_string(),
        }))
    })
}

/// Start a DELETE ticket: an owned attempt is spawned at once (not on first
/// poll of the returned verdict); a joined one is already running. Returns
/// the attempt's shared verdict.
///
/// An owned attempt runs in its own task, tracked as a child of the counted
/// work that claimed it, so it settles its ledger entry whoever waits on it
/// and whether or not they are still waiting. The task takes no lifecycle
/// lock, so a caller holding one may await it. The `OwnedDelete` moves into
/// the task before it is spawned: a task dropped before its first poll, or
/// one that panics, still settles the claim as a failure.
pub(super) fn start_delete(
    tasks: &crate::account::push_tasks::PushTasks,
    client: &GraphClient,
    ticket: DeleteTicket,
) -> DeleteCompletion {
    match ticket {
        DeleteTicket::Join { done, .. } => done,
        DeleteTicket::Own(owned) => {
            let done = owned.completion();
            let client = client.clone();
            tasks.track(tokio::spawn(bifrost_types::WorkClass::Live.scope(
                async move {
                    let result = delete_subscription(&client, &owned.server_id)
                        .await
                        .map_err(release_error);
                    owned.pass_commit_gate().await;
                    if let Err(error) = &result {
                        let telemetry = error.telemetry_fields();
                        tracing::warn!(
                            target: "bifrost_graph::push",
                            server_id = %owned.server_id,
                            message_key = telemetry.message_key,
                            recovery = telemetry.recovery_discriminant,
                            "could not DELETE a Graph webhook subscription; kept as debt a later \
                             release or close retries"
                        );
                    }
                    owned.settle(result);
                },
            )));
            done
        }
    }
}

/// Start one ticket and await its verdict.
async fn launch_delete(
    tasks: &crate::account::push_tasks::PushTasks,
    client: &GraphClient,
    ticket: DeleteTicket,
) -> Result<(), AccountError> {
    start_delete(tasks, client, ticket).await
}

/// Start every ticket, then await them all; the first failure.
async fn run_tickets(
    tasks: &crate::account::push_tasks::PushTasks,
    client: &GraphClient,
    tickets: Vec<DeleteTicket>,
) -> Result<(), AccountError> {
    let started: Vec<DeleteCompletion> = tickets
        .into_iter()
        .map(|ticket| start_delete(tasks, client, ticket))
        .collect();
    futures::future::join_all(started)
        .await
        .into_iter()
        .collect()
}

/// Release every lease `handle` holds: plan and condemn under the lifecycle
/// locks of every resource the handle touches, then DELETE without them.
///
/// A release is the effect the engine most often stops waiting for (a
/// reattach's bounded teardown of the old handle), so it holds no lock across
/// its DELETEs. See `WebhookStore::begin_release` for why a condemned row is
/// safe to leave unlocked while its DELETE is in flight, and for how a second
/// caller meeting that DELETE joins it.
async fn release_handle(
    account: &GraphAccount,
    handle: &SubscriptionHandle,
) -> Result<(), AccountError> {
    let tickets = plan_release(account, handle, &std::collections::HashSet::new()).await;
    let outcome = run_tickets(&account.push_tasks, account.mailboxes.primary(), tickets).await;
    account.webhooks.changed();
    outcome
}

/// Phase one of a release.
///
/// The locks cover every resource the handle holds a lease on AND every
/// resource any account keeps an intent for under it: a withdrawal pass may
/// be re-acquiring a row for this handle with no lease yet, and must not
/// install one after the release revoked the intent. The set is re-checked
/// in the same state-lock step that revokes and plans; if it grew, the locks
/// are dropped and taken again.
///
/// A row some other live lease still holds keeps delivering: only this lease
/// goes. A row left with no other live holder is condemned and its DELETE
/// claimed (404/410 count as gone); a failed DELETE leaves the condemned
/// leases so a retry or `close()` can finish.
///
/// A handle that holds no lease and no intent is an orphan from an earlier
/// process (or one already released): the handle itself names the server
/// ids, and only ids no row in the store holds are DELETEd, so a repeated
/// release, or a stale or forged handle, cannot tear down a row another lease
/// renews. A failure there is kept in the ledger as bare debt that close's
/// walk retries. A handle bound to another account deletes nothing: its ids
/// are reachable with this account's credentials when both sit in one
/// tenant.
async fn plan_release(
    account: &GraphAccount,
    handle: &SubscriptionHandle,
    skip: &std::collections::HashSet<String>,
) -> Vec<DeleteTicket> {
    let decoded = decode_handle(handle);
    if let DecodedHandle::Graph {
        account: Some(bound),
        ..
    } = &decoded
        && own_binding(account).as_deref() != Some(bound.as_str())
    {
        tracing::warn!(
            target: "bifrost_graph::push",
            "push_unsubscribe was handed a webhook handle minted by another account; \
             nothing deleted"
        );
        return Vec::new();
    }
    let bare = match decoded {
        DecodedHandle::Graph { ids, .. } => ids,
        _ => Vec::new(),
    };
    let store = account.webhooks.store();
    loop {
        let exchange = store.lock(store.release_set(handle)).await;
        if let Some(tickets) = store.plan_handle_release(&exchange, handle, bare.clone(), skip) {
            return tickets;
        }
    }
}

/// Best-effort release of every lease this account holds, for `close()`.
///
/// A Graph subscription lives on the server for up to its expiry and keeps
/// POSTing to the consumer's HTTPS receiver whether or not this process still
/// exists. Nothing in the `Account` contract promises `push_unsubscribe`
/// before `close()`, so `close()` has to do it. A row another account of the
/// same factory still holds live (the replacement of a reopen) keeps
/// delivering; only this account's leases go.
///
/// Runs inside the retirement root `push_tasks::close_account` publishes,
/// without waiting for this account's subscribe transactions or withdrawal
/// passes: the walk's enumeration retires the instance in the same store
/// step, and every lease install re-checks that under the same lock, so a
/// subscribe or withdrawal pass of this account cannot commit a lease the
/// walk does not see, nor re-acquire a row for a handle once the walk
/// revoked its intent. A producer stalled on a slow request therefore holds
/// up only its own resources' locks, not the walk. Each row is then re-decided under its
/// own lifecycle lock, every resource concurrently (a resource busy with a
/// slow PATCH or create of another account holds up only its own row, plus
/// any row a multi-resource subscriber holds while it waits for that one), and
/// its DELETE started as soon as it is planned: one attempt per server id
/// (two of this account's handles on one row condemn it once), an attempt
/// already in flight elsewhere joined. Debt of other accounts of the factory
/// (rows nobody holds live, bare ids whose DELETE failed) is retried as
/// visible when the walk enumerates it.
///
/// Failures are logged, not returned: the engine has no useful recovery for
/// "the server kept a subscription we asked it to drop".
pub(crate) async fn retire_walk(account: &GraphAccount) {
    let store = std::sync::Arc::clone(account.webhooks.store());
    let instance = account.webhooks.instance();
    let tasks = &account.push_tasks;
    let client = account.mailboxes.primary();
    // Retire the instance, take its handles, revoke their intents and
    // enumerate, in one store step: every lease this account installs either
    // is in this enumeration or is refused (`WebhookStore::retire_instance`).
    // Rows nobody holds live any more (a failed rollback's debt, or leases
    // whose account was dropped unclosed) have no handle anyone will release;
    // Graph keeps delivering them until expiry. The list is only candidates:
    // eligibility is re-decided under the row's lock, which also waits out
    // another account's subscribe still deciding a provisional row.
    let super::registry::WalkPlan {
        handles,
        own,
        unowned,
    } = store.retire_instance(account.webhooks.sink());
    let mut resources: Vec<(String, bool)> = own.into_iter().map(|r| (r, true)).collect();
    resources.extend(unowned.into_iter().map(|r| (r, false)));
    let rows = resources.into_iter().map(|(resource, held)| {
        let store = std::sync::Arc::clone(&store);
        let handles = &handles;
        async move {
            let exchange = store.lock([resource.clone()]).await;
            let mut tickets = Vec::new();
            if held {
                let mut skip = std::collections::HashSet::new();
                for handle in handles {
                    if let Some(ticket) =
                        store.begin_release(&exchange, &resource, handle, &skip, || false)
                    {
                        skip.insert(ticket.server_id().to_string());
                        tickets.push(ticket);
                    }
                }
            } else if let Some(ticket) = store.begin_sweep(&exchange, &resource, instance) {
                tickets.push(ticket);
            }
            drop(exchange);
            let started: Vec<DeleteCompletion> = tickets
                .into_iter()
                .map(|ticket| start_delete(tasks, client, ticket))
                .collect();
            futures::future::join_all(started).await;
        }
    });
    let bare: Vec<DeleteCompletion> = store
        .bare_tickets(&std::collections::HashSet::new())
        .into_iter()
        .map(|ticket| start_delete(tasks, client, ticket))
        .collect();
    // A failure is logged by its attempt and stays debt.
    futures::future::join(
        futures::future::join_all(rows),
        futures::future::join_all(bare),
    )
    .await;
    account.webhooks.changed();
}
/// Cancel the account's shutdown token and run the webhook walk inline:
/// the webhook half of `close()` without the push registry, for tests that
/// pin the walk on its own.
#[cfg(test)]
pub(crate) async fn retire_all_graph_subscriptions(account: &GraphAccount) {
    account.shutdown.cancel();
    retire_walk(account).await;
}

#[cfg(test)]
pub(super) fn resource_for_scope(
    account: &GraphAccount,
    scope: &CursorScope,
) -> Result<Option<String>, crate::error::GraphError> {
    match crate::account::scope::GraphScope::parse(scope) {
        Ok(parsed) => parsed.subscription_resource(account),
        Err(_) => Ok(None),
    }
}
