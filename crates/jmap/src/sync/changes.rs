use bifrost_types::{
    AccountStream, Batch, Change, ChangeCursor, Checkpoint, CursorScope, LiveFrontier,
    ObjectChange, ObjectChangeKind, ObjectId, PageBoundary, PrincipalId as TypesPrincipalId,
    SyncEvent,
};

use crate::core::changes::{ChangesMethod, ChangesObject, ChangesResponse};
use crate::email::{Email, EmailChanges};
use crate::mailbox::{Mailbox, MailboxChanges};

use super::capabilities::ObjectLimits;
use super::state::{self, JmapScopeRepr};
use super::state_cache::StateCache;
#[cfg(test)]
use super::state_cache::StateMap;
use super::state_walk::ChangesWalk;

type MailAccount = super::registry::Slot;

pub(crate) fn stream(mail: MailAccount, cursor: ChangeCursor) -> AccountStream<SyncEvent<Change>> {
    let limits = mail.limits;
    let owner = mail
        .is_shared()
        .then(|| TypesPrincipalId(mail.id_str().to_owned()));
    let email_states = mail.email_states.clone();
    // A cursor is bound to the account that minted it. A `Type(_)` scope
    // resolves to whichever account is primary at this open, so a cursor
    // minted under another primary would resume that account's state string
    // here and silently skip every row of this one; it is refused as
    // incompatible, which clears the account's checkpoints (completion
    // markers included) so this account is inventoried from nothing.
    let decoded = state::decode_cursor(&cursor).and_then(|(scope, account, state_string)| {
        if account == mail.id_str() {
            Ok((scope, state_string))
        } else {
            Err(state::JmapCursorError::SchemaIncompatible)
        }
    });
    let (scope, state_string) = match decoded {
        Ok(decoded) => decoded,
        Err(err) => {
            return Box::pin(async_stream::stream! {
                yield super::error::terminated(super::error::change_cursor_error(
                    err,
                    cursor.scope.clone(),
                ));
            });
        }
    };

    match scope {
        JmapScopeRepr::Email => changes_walk::<EmailChanges, Email>(
            mail,
            limits,
            cursor.scope.clone(),
            state_string.into(),
            None,
            Some(email_states),
        ),
        JmapScopeRepr::Mailbox => changes_walk::<MailboxChanges, Mailbox>(
            mail,
            limits,
            cursor.scope.clone(),
            state_string.into(),
            // A Mailbox scope is never foreign: shared-account mailboxes
            // are reached through the account-level `Folder` scope below.
            None,
            None,
        ),
        // Thread cursor inventory is derived from Email inventory and is
        // deliberately not exposed. Old opaque Thread cursors must fail
        // explicitly rather than reviving an unseeded sync path.
        JmapScopeRepr::Thread => unsupported_scope(cursor.scope.clone(), "Thread"),
        // Query definitions are absent from the v1 Account contract, so a
        // query id cannot be turned into a valid filter/sort request. Do
        // not send an unfiltered Email/queryChanges and mislabel its ids.
        JmapScopeRepr::Query(_) => unsupported_scope(cursor.scope.clone(), "Query"),
        // A foreign (shared/delegate) account: its emails sync against
        // that account's `Email/changes` state. The owner tag drives
        // revocation isolation. `Email/changes` is account-wide and
        // cannot be filtered by mailbox, which is exactly why the seeded
        // topology is ONE account-level `Folder` scope per share: the
        // change set streams once, and per-mailbox membership is learned
        // at hydration via the foreign-qualified `mailboxIds` - the same
        // model the primary `Type(Email)` scope uses (no `ScopeChange`
        // needed). A legacy per-mailbox `Folder` cursor still lands here
        // and still advances correctly; it just is not seeded or
        // discovered anymore.
        JmapScopeRepr::Folder { .. } => changes_walk::<EmailChanges, Email>(
            mail,
            limits,
            cursor.scope.clone(),
            state_string.into(),
            owner,
            Some(email_states),
        ),
    }
}

/// The paginated `*/changes` walk, shared by every state-based change
/// scope this crate drives.
///
/// `Email/changes` and `Mailbox/changes` ran as two hand-copied loops
/// whose only real differences are the three this signature takes:
///
/// - the METHOD (`M`), which also supplies the diagnostic name
///   `StateWalkFault` reports via `M::NAME`;
/// - `owner`, `Some(accountId)` only for a foreign (shared/delegate)
///   scope: it turns a permission denial into a quarantine of this scope
///   alone instead of a terminal account error. With `owner: None` the
///   error lane is exactly `into_account_error`, which is what the primary
///   walks always did. Every walk qualifies its change ids with the walked
///   account whatever its role, matching what inventory mints;
/// - an optional per-account Email guard cache. Mailbox changes have no
///   mutation-guard consumer and do not update a redundant observation cache.
///
/// `ChangesWalk` owns the shared progress guard and state-aware error context.
/// Its policy keeps the different recovery obligations explicit: the engine
/// restarts a durable change scope, lifecycle reconciles a fresh name snapshot,
/// and anchored inventory allows queryState churn but restarts on a lost
/// anchor. The callers retain their distinct event and coverage behavior.
fn changes_walk<M, O>(
    mail: MailAccount,
    limits: ObjectLimits,
    scope: CursorScope,
    mut since_state: crate::core::id::ObjectState<O>,
    owner: Option<TypesPrincipalId>,
    states: Option<StateCache<O>>,
) -> AccountStream<SyncEvent<Change>>
where
    O: ChangesObject + Send + 'static,
    O::Id: ToString + Send,
    O::ChangesResponse: Send,
    // `Sync` is not implied by `JmapMethod`: `Request::send_single` holds
    // a `&CallHandle<M>` across its await, so the call future is only
    // `Send` when `M` is `Sync`. Every generated `*/changes` struct is.
    M: ChangesMethod<
            Object = O,
            Response = ChangesResponse<O>,
            Cap = crate::core::capability::Mail,
        > + Sync
        + 'static,
{
    Box::pin(async_stream::stream! {
        // One accumulator for the whole paged walk; each emitted page
        // takes and clears it, so consecutive pages partition the
        // traffic instead of each restating a running total.
        let (mail, tally) = mail.metered();
        let max_changes = limits.max_objects_in_get;
        let mut walk = ChangesWalk::changes(scope.clone(), &since_state);
        loop {
            let started = tokio::time::Instant::now();
            let response = mail
                .call(M::since(since_state.clone(), max_changes))
                .await;

            let response = match response {
                Ok(response) => response,
                Err(err) => {
                    // Foreign-scope permission denial quarantines just
                    // this scope; primary-scope denial stays terminal.
                    yield super::error::terminated(super::error::shared_scope_error(
                        err,
                        &scope,
                        owner.as_ref(),
                        walk.error_context(bifrost_types::AccountOperation::SyncChanges),
                    ));
                    break;
                }
            };

            let new_state = response.new_state().clone();
            if response.old_state() != &since_state || new_state.as_str().is_empty() {
                yield super::error::terminated_contract_violation(
                    bifrost_types::AccountOperation::SyncChanges,
                    Some(bifrost_types::ErrorScope::Cursor(scope.clone())),
                    "JMAP changes returned an invalid state boundary",
                );
                break;
            }
            if let Some(fault) = walk.observe_changes_page(
                &since_state,
                &new_state,
                response.has_more_changes(),
            ) {
                yield super::error::terminated_contract_violation(
                    bifrost_types::AccountOperation::SyncChanges,
                    Some(bifrost_types::ErrorScope::Cursor(scope.clone())),
                    fault.describe(M::NAME),
                );
                break;
            }
            let account = mail.id_str();
            let changes = object_changes::<O>(response.created(), ObjectChangeKind::Created, account)
                .into_iter()
                .chain(object_changes::<O>(response.updated(), ObjectChangeKind::Updated, account))
                .chain(object_changes::<O>(
                    response.destroyed(),
                    ObjectChangeKind::Destroyed,
                    account,
                ))
                .collect::<Vec<_>>();
            let checkpoint = checkpoint_for(scope.clone(), mail.id_str(), new_state.to_string());
            // This cache is a hint for later mutation `ifInState` calls, not
            // the durable engine cursor. Advance it before yield so a
            // concurrent mutation can use the newest state this account has
            // already observed; if the consumer drops the stream before
            // persisting the checkpoint, its older cursor still replays this
            // page. A stale cached state only causes a server-side
            // `stateMismatch` and refresh, never a skipped change page.
            if let Some(states) = &states {
                states.observe_changes(&since_state, new_state.clone()).await;
            }

            yield SyncEvent::Batch(Batch {
                items: changes,
                page_boundary: PageBoundary::Page,
                server_latency: started.elapsed(),
                bytes_in: tally.take(),
                checkpoint: Some(Checkpoint::Change(checkpoint.clone())),
            });

            since_state = new_state;
            if !response.has_more_changes() {
                // The final response certifies the server exhausted changes
                // from sinceState, even when that state was already current.
                yield SyncEvent::CaughtUp {
                    checkpoint: Some(Checkpoint::Change(checkpoint)),
                    frontier: LiveFrontier::new(started),
                };
                break;
            }
        }
    })
}

fn unsupported_scope(scope: CursorScope, name: &'static str) -> AccountStream<SyncEvent<Change>> {
    Box::pin(async_stream::stream! {
        yield super::error::terminated(super::error::unsupported_error(
            bifrost_types::AccountOperation::SyncChanges,
            Some(bifrost_types::ErrorScope::Cursor(scope)),
            bifrost_types::UnsupportedReason::CursorScope,
            format!("JMAP {name} cursor changes are not supported by the v1 Account contract"),
        ));
    })
}

/// Project a changes id list onto `ObjectChange`s, each qualified into the
/// walked account's namespace so downstream hydration and blob reads route
/// to that account.
fn object_changes<O: ChangesObject>(
    ids: &[O::Id],
    kind: ObjectChangeKind,
    account: &str,
) -> Vec<Change>
where
    O::Id: ToString,
{
    ids.iter()
        .map(|id| {
            Change::ObjectChange(ObjectChange {
                id: ObjectId(super::foreign::encode_object(account, &id.to_string())),
                kind,
            })
        })
        .collect()
}

fn checkpoint_for(scope: CursorScope, account: &str, state_string: String) -> ChangeCursor {
    state::cursor_for_scope(scope, account, state_string)
        .expect("JMAP change loops only checkpoint supported cursor scopes")
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::email::EmailId;
    use futures::StreamExt;

    fn object_ids(changes: &[Change]) -> Vec<String> {
        changes
            .iter()
            .map(|change| match change {
                Change::ObjectChange(object) => object.id.0.clone(),
                other => panic!("expected an ObjectChange, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn primary_change_ids_name_the_primary_account() {
        let ids = vec![EmailId::new("M1"), EmailId::new("M2")];
        let changes = object_changes::<Email>(&ids, ObjectChangeKind::Created, "primary");

        assert_eq!(
            object_ids(&changes),
            vec![
                super::super::foreign::encode_object("primary", "M1"),
                super::super::foreign::encode_object("primary", "M2")
            ]
        );
        for change in &changes {
            match change {
                Change::ObjectChange(object) => {
                    assert_eq!(object.kind, ObjectChangeKind::Created);
                }
                other => panic!("expected an ObjectChange, got {other:?}"),
            }
        }
    }

    #[test]
    fn foreign_change_ids_carry_their_owning_account() {
        // A foreign scope's change ids must land in the SAME namespace the
        // foreign inventory mints, or hydrating a changed shared-account
        // message routes through the primary account's `Email/get`.
        let ids = vec![EmailId::new("M1")];
        let changes = object_changes::<Email>(&ids, ObjectChangeKind::Destroyed, "acct-9");

        assert_eq!(
            object_ids(&changes),
            vec![super::super::foreign::encode_object("acct-9", "M1")]
        );
        // And the encoding is reversible back to the wire id.
        assert_eq!(
            super::super::foreign::native_object(&object_ids(&changes)[0]),
            "M1"
        );
    }

    #[test]
    fn an_empty_change_list_yields_no_changes() {
        let ids: Vec<EmailId> = Vec::new();
        assert!(object_changes::<Email>(&ids, ObjectChangeKind::Updated, "acct-9").is_empty());
    }

    #[test]
    fn every_change_stream_scope_can_build_its_checkpoint_cursor() {
        // `checkpoint_for` unwraps, so any scope reachable from a change
        // loop must encode. The foreign `Folder` shape is the one that
        // round-trips through a codec rather than a fixed tag.
        for scope in [
            CursorScope::Type(bifrost_types::ObjectType::Email),
            CursorScope::Type(bifrost_types::ObjectType::Mailbox),
            // The seeded foreign shape (account-level) and the legacy
            // per-mailbox shape both reach this loop; both must encode.
            CursorScope::Folder(super::super::foreign::encode_foreign_account("acct-9")),
            CursorScope::Folder(super::super::foreign::encode_foreign("acct-9", "mbx-1")),
        ] {
            let cursor = checkpoint_for(scope.clone(), "acct-9", "state-1".to_string());
            assert_eq!(cursor.scope, scope);
            assert_eq!(
                cursor.envelope_version.get(),
                state::OUTER_CURSOR_ENVELOPE_VERSION
            );
            let (_, account, state_string) =
                state::decode_cursor(&cursor).expect("a checkpoint must decode again");
            assert_eq!(account, "acct-9");
            assert_eq!(state_string, "state-1");
        }
    }

    /// A JMAP server that answers any `*/changes` call with an empty,
    /// terminal change page echoing the method name and call id it was
    /// asked for. Enough to observe WHICH method a cursor scope routed to
    /// without pinning any payload.
    ///
    /// `stuck` answers every call with `newState == sinceState` and
    /// `hasMoreChanges: true` - a stuck server that would drive an
    /// unguarded loop forever. `oscillating` alternates `newState` between
    /// two values, always with `hasMoreChanges: true`: every single step
    /// "moves" the state, so the single-step guard sees progress and only
    /// a cycle guard can end the walk.
    fn recording_server(stuck: bool, oscillating: bool) -> RequestLog {
        RequestLog(crate::test_wire::api_server(move |request| {
            let call = request["methodCalls"][0].clone();
            let name = call[0]
                .as_str()
                .unwrap_or_else(|| panic!("request has no method name: {call}"))
                .to_string();
            let since = call[1]["sinceState"].clone();
            let new_state = if stuck {
                since.clone()
            } else if oscillating {
                if since == serde_json::json!("state-2") {
                    serde_json::json!("state-1")
                } else {
                    serde_json::json!("state-2")
                }
            } else {
                serde_json::json!("state-2")
            };
            crate::test_wire::ok_json(&serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[
                    name,
                    {
                        "accountId": call[1]["accountId"],
                        "oldState": since,
                        "newState": new_state,
                        "hasMoreChanges": stuck || oscillating,
                        "created": [],
                        "updated": [],
                        "destroyed": []
                    },
                    call[2]
                ]]
            }))
        }))
    }

    /// The scripted server and its view of the requests it received.
    #[derive(Clone)]
    struct RequestLog(std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>);

    impl RequestLog {
        fn calls(&self) -> Vec<serde_json::Value> {
            crate::test_wire::api_bodies(&self.0)
                .iter()
                .flat_map(|request| {
                    request["methodCalls"]
                        .as_array()
                        .expect("methodCalls array")
                        .clone()
                })
                .collect()
        }

        fn methods(&self) -> Vec<String> {
            self.calls()
                .iter()
                .map(|call| call[0].as_str().expect("method name").to_string())
                .collect()
        }

        fn account_ids(&self) -> Vec<String> {
            self.calls()
                .iter()
                .map(|call| call[1]["accountId"].as_str().unwrap_or("").to_string())
                .collect()
        }

        fn client(&self) -> crate::client::Client {
            crate::test_wire::client(&self.0, test_session())
        }
    }

    pub(in crate::sync) fn test_session() -> crate::core::session::Session {
        serde_json::from_value(serde_json::json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {}
            },
            "accounts": {
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                "shared": {"name": "Shared", "isPersonal": false, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            },
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    fn limits() -> ObjectLimits {
        ObjectLimits {
            max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
            max_objects_in_set: std::num::NonZeroUsize::new(256).unwrap(),
        }
    }

    fn empty_states() -> StateMap {
        crate::sync::state_cache::seeded(std::collections::HashMap::new())
    }

    /// Drive `stream` to exhaustion against a recording transport and
    /// return the events plus the request log.
    async fn drive(
        account_id: &str,
        cursor: ChangeCursor,
        owner: Option<TypesPrincipalId>,
    ) -> (Vec<SyncEvent<Change>>, RequestLog) {
        let log = recording_server(false, false);
        let client = log.client();
        let mail = crate::sync::registry::Slot::new(client, account_id);
        assert_eq!(mail.is_shared(), owner.is_some());
        let events = stream(
            {
                let mut slot = crate::sync::registry::Slot::from_test(mail, empty_states());
                slot.limits = limits();
                slot
            },
            cursor,
        )
        .collect::<Vec<_>>()
        .await;
        (events, log)
    }

    /// The scope-to-method dispatch table. A cursor scope selects the
    /// JMAP method the change loop polls, and getting this wrong is
    /// silent: a Mailbox scope answered by `Email/changes` would emit
    /// message ids as container changes. The foreign `Folder` scope is
    /// the one that is NOT self-evident - it is a mailbox-shaped scope
    /// that must poll `Email/changes` against the OWNING account.
    #[tokio::test]
    async fn each_cursor_scope_polls_its_own_jmap_method() {
        for (account_id, scope, method, owner) in [
            (
                "primary",
                CursorScope::Type(bifrost_types::ObjectType::Email),
                "Email/changes",
                None,
            ),
            (
                "primary",
                CursorScope::Type(bifrost_types::ObjectType::Mailbox),
                "Mailbox/changes",
                None,
            ),
            (
                "shared",
                CursorScope::Folder(super::super::foreign::encode_foreign_account("shared")),
                "Email/changes",
                Some(TypesPrincipalId("shared".to_string())),
            ),
            (
                "shared",
                CursorScope::Folder(super::super::foreign::encode_foreign("shared", "mbx-1")),
                "Email/changes",
                Some(TypesPrincipalId("shared".to_string())),
            ),
        ] {
            let cursor = state::cursor_for_scope(scope.clone(), account_id, "state-1")
                .expect("scope encodes");
            let (events, log) = drive(account_id, cursor, owner).await;

            assert_eq!(log.methods(), vec![method.to_string()], "{scope:?}");
            assert_eq!(
                log.account_ids(),
                vec![account_id.to_string()],
                "{scope:?}: the poll must address the scope's own account"
            );
            // One page, then a terminal CaughtUp carrying the advanced cursor.
            assert!(
                matches!(events.first(), Some(SyncEvent::Batch(_))),
                "{scope:?}: expected a Batch, got {:?}",
                events.first()
            );
            match events.last() {
                Some(SyncEvent::CaughtUp {
                    checkpoint: Some(Checkpoint::Change(cursor)),
                    ..
                }) => {
                    assert_eq!(cursor.scope, scope, "checkpoint keeps its scope");
                    let (_, account, state_string) =
                        state::decode_cursor(cursor).expect("checkpoint decodes");
                    assert_eq!(state_string, "state-2", "checkpoint advances");
                    assert_eq!(account, account_id, "checkpoint stays bound");
                }
                other => panic!("{scope:?}: expected a terminal CaughtUp, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn quiet_changes_certify_a_checkpoint_for_the_current_state() {
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let cursor = state::cursor_for_scope(scope, "primary", "state-2").unwrap();
        let before = tokio::time::Instant::now();
        let (events, _) = drive("primary", cursor, None).await;
        let [
            SyncEvent::Batch(batch),
            SyncEvent::CaughtUp {
                checkpoint: Some(Checkpoint::Change(cursor)),
                frontier,
            },
        ] = events.as_slice()
        else {
            panic!("expected empty page and checkpoint-bearing frontier, got {events:?}");
        };
        assert!(batch.items.is_empty());
        assert_eq!(state::decode_cursor(cursor).unwrap().2, "state-2");
        assert!(frontier.covered_through() >= before);
    }

    /// A server answering `hasMoreChanges: true` with `newState ==
    /// sinceState` would drive an unguarded loop into an unbounded run of
    /// wire requests, each emitting a checkpoint-bearing batch at full
    /// speed. The forward-progress guard must terminate the stream as a
    /// contract violation after exactly one request - the state did not
    /// move, so nothing is lost.
    #[tokio::test]
    async fn a_stuck_changes_state_terminates_instead_of_looping() {
        for (scope, method_count) in [
            (CursorScope::Type(bifrost_types::ObjectType::Email), 1),
            (CursorScope::Type(bifrost_types::ObjectType::Mailbox), 1),
        ] {
            let log = recording_server(true, false);
            let client = log.client();
            let mail = crate::sync::registry::Slot::new(client, "primary");
            let cursor = state::cursor_for_scope(scope.clone(), "primary", "state-1")
                .expect("scope encodes");
            let events = stream(
                {
                    let mut slot = crate::sync::registry::Slot::from_test(mail, empty_states());
                    slot.limits = limits();
                    slot
                },
                cursor,
            )
            .collect::<Vec<_>>()
            .await;

            assert_eq!(
                log.methods().len(),
                method_count,
                "{scope:?}: the guard must fire after one request"
            );
            let terminated = events.iter().find_map(|event| match event {
                SyncEvent::Terminated(error) => Some(error),
                _ => None,
            });
            let error = terminated
                .unwrap_or_else(|| panic!("{scope:?}: expected Terminated, got {events:?}"));
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation
                ),
                "{scope:?}"
            );
        }
    }

    /// A server alternating between two states with `hasMoreChanges: true`
    /// moves the state at every single step, so the single-step guard sees
    /// progress at each one and the walk paginates forever. The cycle guard
    /// must end it the moment a state this walk already served comes back.
    #[tokio::test]
    async fn an_oscillating_changes_state_terminates_instead_of_looping() {
        for scope in [
            CursorScope::Type(bifrost_types::ObjectType::Email),
            CursorScope::Type(bifrost_types::ObjectType::Mailbox),
        ] {
            let log = recording_server(false, true);
            let client = log.client();
            let mail = crate::sync::registry::Slot::new(client, "primary");
            let cursor = state::cursor_for_scope(scope.clone(), "primary", "state-1")
                .expect("scope encodes");
            let events = stream(
                {
                    let mut slot = crate::sync::registry::Slot::from_test(mail, empty_states());
                    slot.limits = limits();
                    slot
                },
                cursor,
            )
            .collect::<Vec<_>>()
            .await;

            // Request one moves state-1 -> state-2 and is served; request
            // two comes back to state-1, which this walk has already
            // served, and is refused.
            assert_eq!(
                log.methods().len(),
                2,
                "{scope:?}: the cycle guard must fire on the second request"
            );
            let error = events
                .iter()
                .find_map(|event| match event {
                    SyncEvent::Terminated(error) => Some(error),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{scope:?}: expected Terminated, got {events:?}"));
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation
                ),
                "{scope:?}"
            );
        }
    }

    /// The two scopes the v1 contract decodes but does not drive.
    /// Both must terminate before a request is built - an unfiltered
    /// `Email/queryChanges` would return the whole account mislabelled
    /// as one query's result set.
    #[tokio::test]
    async fn undriven_scopes_terminate_without_touching_the_wire() {
        for scope in [
            CursorScope::Type(bifrost_types::ObjectType::Thread),
            CursorScope::Query(bifrost_types::QueryId("unread-in-inbox".to_string())),
        ] {
            let cursor = state::cursor_for_scope(scope.clone(), "primary", "state-1")
                .expect("scope encodes");
            let (events, log) = drive("primary", cursor, None).await;

            assert!(
                log.methods().is_empty(),
                "{scope:?}: no request may be sent"
            );
            match events.as_slice() {
                [SyncEvent::Terminated(err)] => {
                    assert_eq!(
                        err.kind(),
                        &bifrost_types::AccountErrorKind::Unsupported(
                            bifrost_types::AccountOperation::SyncChanges
                        ),
                        "{scope:?}"
                    );
                    assert_eq!(
                        err.scope(),
                        Some(&bifrost_types::ErrorScope::Cursor(scope.clone()))
                    );
                }
                other => panic!("{scope:?}: expected one Terminated, got {other:?}"),
            }
        }
    }

    /// A durable cursor row this build cannot read is schema drift: the
    /// engine clears schema-versioned state account-wide and reseeds
    /// through inventory. Both directions count - an envelope from an
    /// older build (whose foreign thread ids were minted bare) and one
    /// from a newer build.
    /// BITES the account binding: a `Type(Email)` cursor minted while
    /// another account was primary must not resume its state string here,
    /// even though the scope and the state are both valid on this account.
    /// It is refused before any request, as schema drift, so the account is
    /// cleared and inventoried from nothing.
    #[tokio::test]
    async fn a_cursor_bound_to_another_primary_clears_the_schema() {
        for scope in [
            CursorScope::Type(bifrost_types::ObjectType::Email),
            CursorScope::Type(bifrost_types::ObjectType::Mailbox),
        ] {
            let cursor = state::cursor_for_scope(scope.clone(), "former-primary", "state-1")
                .expect("scope encodes");
            let (events, log) = drive("primary", cursor, None).await;
            assert!(
                log.methods().is_empty(),
                "{scope:?}: no request may be sent"
            );
            match events.as_slice() {
                [SyncEvent::Terminated(err)] => assert_eq!(
                    err.recovery(),
                    &bifrost_types::RecoveryClass::Engine(
                        bifrost_types::EngineDirective::SchemaIncompatible
                    ),
                    "{scope:?}"
                ),
                other => panic!("{scope:?}: expected one Terminated, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn an_unreadable_cursor_envelope_clears_the_schema() {
        for version in [1, 2, state::PAYLOAD_ENVELOPE_VERSION + 1] {
            let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
            let mut cursor = state::cursor_for_scope(scope.clone(), "primary", "state-1")
                .expect("scope encodes");
            cursor.server_state.envelope_version = bifrost_types::PayloadVersion::new(version);

            let (events, log) = drive("primary", cursor, None).await;
            assert!(log.methods().is_empty(), "envelope {version}");
            match events.as_slice() {
                [SyncEvent::Terminated(err)] => {
                    assert_eq!(
                        err.kind(),
                        &bifrost_types::AccountErrorKind::SyncState(
                            bifrost_types::SyncStateErrorKind::SchemaIncompatible
                        ),
                        "envelope {version}"
                    );
                    assert_eq!(
                        err.recovery(),
                        &bifrost_types::RecoveryClass::Engine(
                            bifrost_types::EngineDirective::SchemaIncompatible
                        ),
                        "envelope {version}"
                    );
                }
                other => panic!("envelope {version}: expected one Terminated, got {other:?}"),
            }
        }
    }

    /// Protocol mismatch is unreadable state; a readable crossed scope resets locally.
    #[tokio::test]
    async fn cursor_decode_faults_use_the_shared_recovery_policy() {
        let scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        let good =
            state::cursor_for_scope(scope.clone(), "primary", "state-1").expect("scope encodes");

        let foreign_protocol = ChangeCursor {
            scope: scope.clone(),
            server_state: bifrost_types::OpaqueChangeState {
                protocol: bifrost_types::ProtocolKind::Gmail,
                envelope_version: bifrost_types::PayloadVersion::new(
                    state::PAYLOAD_ENVELOPE_VERSION,
                ),
                bytes: good.server_state.bytes.clone(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                state::OUTER_CURSOR_ENVELOPE_VERSION,
            ),
        };
        // Same payload, but the row is filed under a different scope.
        let crossed = ChangeCursor {
            scope: CursorScope::Type(bifrost_types::ObjectType::Mailbox),
            server_state: good.server_state.clone(),
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                state::OUTER_CURSOR_ENVELOPE_VERSION,
            ),
        };

        for (label, cursor) in [
            ("wrong protocol", foreign_protocol),
            ("scope mismatch", crossed),
        ] {
            let expected_scope = cursor.scope.clone();
            let (events, log) = drive("primary", cursor, None).await;
            assert!(log.methods().is_empty(), "{label}");
            match events.as_slice() {
                [SyncEvent::Terminated(err)] => {
                    assert_eq!(
                        err.kind(),
                        &bifrost_types::AccountErrorKind::SyncState(if label == "wrong protocol" {
                            bifrost_types::SyncStateErrorKind::SchemaIncompatible
                        } else {
                            bifrost_types::SyncStateErrorKind::CursorInvalid
                        }),
                        "{label}"
                    );
                    assert_eq!(
                        err.recovery(),
                        &bifrost_types::RecoveryClass::Engine(if label == "wrong protocol" {
                            bifrost_types::EngineDirective::SchemaIncompatible
                        } else {
                            bifrost_types::EngineDirective::RestartScope(expected_scope)
                        }),
                        "{label}"
                    );
                }
                other => panic!("{label}: expected one Terminated, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn query_changes_fail_before_an_unfiltered_request_can_be_sent() {
        let scope = CursorScope::Query(bifrost_types::QueryId("unread-in-inbox".to_string()));
        let mut stream = unsupported_scope(scope.clone(), "Query");

        match stream.next().await {
            Some(SyncEvent::Terminated(err)) => {
                assert_eq!(
                    err.kind(),
                    &bifrost_types::AccountErrorKind::Unsupported(
                        bifrost_types::AccountOperation::SyncChanges
                    )
                );
                assert_eq!(err.scope(), Some(&bifrost_types::ErrorScope::Cursor(scope)));
            }
            other => panic!("expected unsupported query termination, got {other:?}"),
        }
        assert!(stream.next().await.is_none());
    }
}
