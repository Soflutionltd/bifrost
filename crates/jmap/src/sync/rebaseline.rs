//! Close a JMAP inventory over one object state before offering its cursor.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Instant;

use bifrost_types::{
    AccountError, AccountOperation, AccountStream, Checkpoint, CoverageDomain, CursorScope,
    ErrorScope, InventoryBatch, InventoryCompletion, InventoryCoverageReport, InventoryEntry,
    InventoryEvent, ObjectId, ObjectType, PageBoundary, PartitionEnd, ServerVersion,
};
use futures::StreamExt as _;

use crate::core::{
    Object,
    capability::Mail,
    changes::{ChangesObject, ChangesResponse},
    get::GetResponse,
    query::{Comparator, QueryResponse},
};
use crate::email::{Email, EmailChanges, EmailGet, EmailQuery};
use crate::mailbox::{Mailbox, MailboxChanges, MailboxGet, MailboxQuery};

use super::{
    foreign, inventory,
    registry::Slot,
    state,
    state_walk::{ChangesWalk, InventoryWalk},
};

type MailAccount = crate::account::Account;
type QueryPage<O> = (QueryResponse<O>, crate::Result<GetResponse<O>>);
const ROUNDS: usize = 3;
// A server that keeps moving the target cannot hold the live drive lease
// indefinitely. Bound each drain as well as the number of closure rounds.
const MAX_CHANGE_PAGES: usize = 1024;

pub(super) fn stream(
    slot: Slot,
    scope: CursorScope,
    ty: ObjectType,
    shared: bool,
) -> AccountStream<InventoryEvent> {
    match ty {
        ObjectType::Email => walk::<Email>(slot, scope, shared),
        ObjectType::Mailbox => walk::<Mailbox>(slot, scope, shared),
        _ => unreachable!("the domain classifier accepts only Email and Mailbox"),
    }
}

trait RepairObject:
    ChangesObject<ChangesResponse: Send> + Object<Cap = Mail> + Send + Sized + 'static
{
    const TYPE: ObjectType;
    const PIN_QUERY: bool;

    fn page<'a>(
        mail: &'a MailAccount,
        anchor: Option<&'a str>,
        limit: usize,
    ) -> impl Future<Output = crate::Result<QueryPage<Self>>> + Send + 'a;
    fn get(
        mail: &MailAccount,
        ids: Vec<String>,
    ) -> impl Future<Output = crate::Result<GetResponse<Self>>> + Send;
    fn changes(
        mail: &MailAccount,
        since: String,
        limit: NonZeroUsize,
    ) -> impl Future<Output = crate::Result<ChangesResponse<Self>>> + Send;
    fn native_id(&self) -> Option<String>;
    fn entry(self, state: &ServerVersion, account: &str, shared: bool) -> InventoryEntry;
}

macro_rules! repair_object {
    ($object:ident, $get:ident, $query:ident, $changes:ident, $pin:literal,
     $sort:expr, $properties:path, $convert:path) => {
        impl RepairObject for $object {
            const TYPE: ObjectType = ObjectType::$object;
            const PIN_QUERY: bool = $pin;

            async fn page(
                mail: &MailAccount,
                anchor: Option<&str>,
                limit: usize,
            ) -> crate::Result<QueryPage<Self>> {
                let query = $query::new().sort($sort).limit(limit);
                let query = if let Some(anchor) = anchor {
                    query.anchor(anchor).anchor_offset(1)
                } else {
                    query.position(0)
                };
                let mut request = mail.build();
                let query = request.call(query)?;
                let get = request.call(
                    $get::new()
                        .ids_ref(query.result_reference("/ids"))
                        .properties($properties()),
                )?;
                let mut response = request.send().await?;
                Ok((response.get(&query)?, response.get(&get)))
            }

            async fn get(mail: &MailAccount, ids: Vec<String>) -> crate::Result<GetResponse<Self>> {
                mail.call($get::new().ids(ids).properties($properties()))
                    .await
            }

            async fn changes(
                mail: &MailAccount,
                since: String,
                limit: NonZeroUsize,
            ) -> crate::Result<ChangesResponse<Self>> {
                mail.call($changes::new(since).max_changes(limit)).await
            }

            fn native_id(&self) -> Option<String> {
                self.id().map(ToString::to_string)
            }

            fn entry(self, state: &ServerVersion, account: &str, shared: bool) -> InventoryEntry {
                let mut entry = $convert(self, state);
                inventory::qualify_memberships(&mut entry.memberships, account, shared);
                inventory::qualify_ids(&mut entry, account);
                entry
            }
        }
    };
}

repair_object!(
    Email,
    EmailGet,
    EmailQuery,
    EmailChanges,
    false,
    [Comparator::new(crate::email::query::Comparator::ReceivedAt).descending()],
    inventory::inventory_properties,
    inventory::email_to_inventory
);
repair_object!(
    Mailbox,
    MailboxGet,
    MailboxQuery,
    MailboxChanges,
    true,
    [
        crate::mailbox::query::Comparator::sort_order().ascending(),
        crate::mailbox::query::Comparator::name().ascending()
    ],
    inventory::mailbox_inventory_properties,
    inventory::mailbox_to_inventory
);

struct Repair {
    mail: MailAccount,
    scope: CursorScope,
    limit: NonZeroUsize,
    shared: bool,
}

impl Repair {
    fn error(&self, message: impl Into<String>) -> AccountError {
        super::error::contract_violation(
            AccountOperation::SyncInventory,
            Some(ErrorScope::Cursor(self.scope.clone())),
            message,
        )
    }

    fn wire_error(
        &self,
        error: crate::Error,
        context: super::error::JmapErrorContext,
    ) -> AccountError {
        let owner = self
            .shared
            .then(|| bifrost_types::PrincipalId(self.mail.id_str().to_owned()));
        super::error::shared_scope_error(error, &self.scope, owner.as_ref(), context)
    }

    fn get_context(&self) -> super::error::JmapErrorContext {
        super::error::JmapErrorContext::cursor(AccountOperation::SyncInventory, self.scope.clone())
    }

    async fn state<O: RepairObject>(&self) -> Result<String, AccountError> {
        let response = O::get(&self.mail, Vec::new())
            .await
            .map_err(|error| self.wire_error(error, self.get_context()))?;
        let state = response.state().to_string();
        self.entries(response, BTreeSet::new(), false)?;
        Ok(state)
    }

    fn entries<O: RepairObject>(
        &self,
        response: GetResponse<O>,
        mut pending: BTreeSet<String>,
        allow_missing: bool,
    ) -> Result<Vec<InventoryEntry>, AccountError> {
        if response.state().as_str().is_empty() {
            return Err(self.error("JMAP repair get returned an empty object state"));
        }
        for missing in response.not_found() {
            if !allow_missing || !pending.remove(&missing.to_string()) {
                return Err(self.error("JMAP repair get returned unexpected notFound"));
            }
        }
        let account = self.mail.id_str();
        let state = ServerVersion::jmap_state(account, O::TYPE, response.state().to_string());
        let mut entries = Vec::new();
        for object in response.into_list() {
            if !object
                .native_id()
                .is_some_and(|id| !id.is_empty() && pending.remove(&id))
            {
                return Err(
                    self.error("JMAP repair get returned an unexpected or duplicate object")
                );
            }
            entries.push(object.entry(&state, account, self.shared));
        }
        if !pending.is_empty() {
            return Err(self.error("JMAP repair get omitted requested ids"));
        }
        Ok(entries)
    }

    async fn drain<O: RepairObject>(
        &self,
        start: &str,
        target: &str,
    ) -> Result<Option<Delta>, AccountError> {
        let mut since = start.to_owned();
        let mut walk = ChangesWalk::changes(self.scope.clone(), start);
        let mut delta = Delta::default();
        for _ in 0..MAX_CHANGE_PAGES {
            if since == target {
                return Ok(Some(delta));
            }
            let response = O::changes(&self.mail, since.clone(), self.limit)
                .await
                .map_err(|error| {
                    self.wire_error(error, walk.error_context(AccountOperation::SyncInventory))
                })?;
            let next = response.new_state().to_string();
            if response.old_state().as_str() != since || next.is_empty() {
                return Err(self.error("JMAP repair changes returned an invalid state boundary"));
            }
            let more = response.has_more_changes();
            if let Some(fault) = walk.observe_changes_page(&since, &next, more) {
                return Err(self.error(fault.describe("JMAP repair changes")));
            }
            for id in response.created().iter().chain(response.updated()) {
                delta.changed.insert(id.to_string());
            }
            for id in response.destroyed() {
                let id = id.to_string();
                delta.changed.remove(&id);
                delta.destroyed.insert(id);
            }
            since = next;
            if !more && since != target {
                return Ok(None);
            }
        }
        Ok((since == target).then_some(delta))
    }

    async fn close<O: RepairObject>(
        &self,
        initial: &str,
        sightings: &BTreeMap<String, BTreeSet<String>>,
        target: &str,
    ) -> Result<Option<Correction>, AccountError> {
        let Some(mut delta) = self.drain::<O>(initial, target).await? else {
            return Ok(None);
        };
        for (state, ids) in sightings {
            if state == initial {
                continue;
            }
            let Some(page_delta) = self.drain::<O>(state, target).await? else {
                return Ok(None);
            };
            // A transient creation may be omitted from the initial delta,
            // but its destruction cannot be omitted from a state that held it.
            delta
                .changed
                .extend(page_delta.changed.intersection(ids).cloned());
            delta
                .destroyed
                .extend(page_delta.destroyed.intersection(ids).cloned());
        }
        let changed: Vec<_> = delta
            .changed
            .difference(&delta.destroyed)
            .cloned()
            .collect();
        let mut entries = Vec::new();
        for ids in changed.chunks(self.limit.get()) {
            let response = O::get(&self.mail, ids.to_vec())
                .await
                .map_err(|error| self.wire_error(error, self.get_context()))?;
            if response.state().as_str() != target {
                return Ok(None);
            }
            entries.push(self.entries(response, ids.iter().cloned().collect(), false)?);
        }
        let removed = delta
            .destroyed
            .into_iter()
            .map(|id| ObjectId(foreign::encode_object(self.mail.id_str(), &id)))
            .collect();
        Ok(Some(Correction { entries, removed }))
    }
}

#[derive(Default)]
struct Delta {
    changed: BTreeSet<String>,
    destroyed: BTreeSet<String>,
}

struct Correction {
    entries: Vec<Vec<InventoryEntry>>,
    removed: Vec<ObjectId>,
}

fn walk<O: RepairObject>(
    slot: Slot,
    scope: CursorScope,
    shared: bool,
) -> AccountStream<InventoryEvent> {
    let events = async_stream::try_stream! {
        let (mail, tally) = slot.mail.metered();
        let repair = Repair { mail, scope: scope.clone(), limit: slot.limits.max_objects_in_get, shared };
        let domain = CoverageDomain::full(scope.clone());
        let coverage = InventoryCoverageReport::complete(domain.clone());
        let page = |items, removed, started: Instant| {
            let mut batch = InventoryBatch::try_new(
                items, PageBoundary::Page, started.elapsed(), tally.take(), None, coverage.clone(),
            ).expect("a checkpoint-free page is valid");
            batch.removed = removed;
            InventoryEvent::Batch(batch)
        };
        let initial = repair.state::<O>().await?;
        let mut walk = InventoryWalk::inventory(scope.clone());
        let mut query_state = None;
        let mut listed = BTreeSet::<String>::new();
        let mut sightings = BTreeMap::<String, BTreeSet<String>>::new();
        loop {
            let started = Instant::now();
            let (query, get) = O::page(&repair.mail, walk.inventory_anchor(), repair.limit.get()).await
                .map_err(|error| repair.wire_error(error, walk.query_error_context(AccountOperation::SyncInventory)))?;
            // Mailbox name and sortOrder are mutable. An anchor that moves
            // could skip an unchanged mailbox, which /changes cannot restore.
            if O::PIN_QUERY && query_state.get_or_insert_with(|| query.query_state().to_string()) != query.query_state().as_str() {
                Err(repair.error("Mailbox/query changed ordering during repair"))?;
            }
            let ids = query.ids();
            if let Some(fault) = walk.observe_inventory_page(ids) {
                Err(repair.error(fault.describe("JMAP repair query")))?;
            }
            let pending: BTreeSet<_> = ids.iter().map(ToString::to_string).collect();
            // Anchored pages of one stable listing never repeat an id; a
            // server cycling between anchors would otherwise never finish.
            if pending.iter().any(|id| !listed.insert(id.clone())) {
                Err(repair.error("JMAP repair query repeated an id across pages"))?;
            }
            if pending.len() != ids.len() || pending.contains("") || ids.len() > repair.limit.get() {
                Err(repair.error("JMAP repair query returned invalid page ids"))?;
            }
            let get = get.map_err(|error| repair.wire_error(error, repair.get_context()))?;
            let state = get.state().to_string();
            let entries = repair.entries(get, pending, true)?;
            if ids.is_empty() {
                break;
            }
            if !entries.is_empty() {
                sightings.entry(state).or_default().extend(entries.iter().map(|entry| {
                    foreign::native_object(&entry.id.0).to_owned()
                }));
                yield page(entries, Vec::new(), started);
            }
        }

        for _ in 0..ROUNDS {
            let started = Instant::now();
            let target = repair.state::<O>().await?;
            let Some(correction) = repair.close::<O>(&initial, &sightings, &target).await? else {
                continue;
            };
            for entries in correction.entries {
                yield page(entries, Vec::new(), started);
            }
            for removed in correction.removed.chunks(repair.limit.get()) {
                yield page(Vec::new(), removed.to_vec(), started);
            }
            let cursor = state::cursor_for_scope(scope.clone(), repair.mail.id_str(), target)
                .expect("the domain classifier accepts only supported scopes");
            yield InventoryEvent::Done(InventoryCompletion::complete(
                domain, Some(Checkpoint::Change(cursor)), PartitionEnd::Exhausted,
            ));
            return;
        }
        Err(repair.error("JMAP repair could not converge on one object state"))?;
    };
    Box::pin(events.map(|event| event.unwrap_or_else(InventoryEvent::Terminated)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{Account as _, Change, ObjectChangeKind, SyncEvent};
    use serde_json::{Value, json};

    #[tokio::test]
    async fn repair_closes_transient_sightings_and_live_replays_from_the_rebase() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let server = crate::test_wire::api_server(move |request| {
            let calls_json = request["methodCalls"].as_array().unwrap();
            let get = |state, list: Value| json!({"accountId": "primary", "state": state, "list": list, "notFound": []});
            let query = |ids: Value, position| {
                json!({"accountId": "primary", "queryState": "q", "position": position,
                "canCalculateChanges": false, "ids": ids})
            };
            let changes = |old, new, created: Value, destroyed: Value| {
                json!({"accountId": "primary", "oldState": old,
                "newState": new, "hasMoreChanges": false, "created": created, "updated": [], "destroyed": destroyed})
            };
            let call = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let answers = match call {
                0 | 3 => {
                    assert_eq!(calls_json[0][1]["ids"], json!([]));
                    vec![get(if call == 0 { "s0" } else { "s2" }, json!([]))]
                }
                1 | 2 => {
                    assert_eq!(calls_json.len(), 2);
                    assert_eq!(calls_json[0][0], "Email/query");
                    assert_eq!(calls_json[1][0], "Email/get");
                    assert_eq!(calls_json[1][1]["#ids"]["resultOf"], calls_json[0][2]);
                    assert_eq!(calls_json[1][1]["#ids"]["path"], "/ids");
                    if call == 1 {
                        vec![
                            query(json!(["gone", "later"]), 0),
                            get("s1", json!([{"id":"gone"}, {"id":"later"}])),
                        ]
                    } else {
                        assert_eq!(calls_json[0][1]["anchor"], "later");
                        vec![query(json!([]), 2), get("s2", json!([]))]
                    }
                }
                4 => {
                    assert_eq!(calls_json[0][1]["sinceState"], "s0");
                    // The initial delta omits the create and delete of gone.
                    vec![changes("s0", "s2", json!(["later"]), json!([]))]
                }
                5 => {
                    assert_eq!(calls_json[0][1]["sinceState"], "s1");
                    vec![changes("s1", "s2", json!([]), json!(["gone"]))]
                }
                6 => {
                    assert_eq!(calls_json[0][1]["ids"], json!(["later"]));
                    vec![get("s2", json!([{"id":"later"}]))]
                }
                7 => {
                    assert_eq!(calls_json[0][1]["sinceState"], "s2");
                    vec![changes("s2", "s3", json!([]), json!(["later"]))]
                }
                _ => panic!("unexpected repair request {request}"),
            };
            let replies: Vec<_> = calls_json
                .iter()
                .zip(answers)
                .map(|(call, answer)| json!([call[0], answer, call[2]]))
                .collect();
            crate::test_wire::ok_json(
                &json!({"methodResponses": replies, "sessionState": "session-1"}),
            )
        });
        let session = super::super::changes::tests::test_session();
        let client = crate::test_wire::client(&server, session.clone());
        let scope = CursorScope::Type(ObjectType::Email);
        let installed = state::cursor_for_scope(scope.clone(), "primary", "installed").unwrap();
        let mut slot = Slot::new(client.clone(), "primary");
        slot.scopes.push((scope, installed.server_state.clone()));
        let registry = std::sync::Arc::new(super::super::registry::Registry::new(slot));
        let support = super::super::capabilities::PimSupport {
            attachment_upload: false,
            submission: false,
            max_delayed_send: 0,
            foreign_submission: false,
            vacation: false,
            quota: false,
            sieve: false,
            contacts: false,
            calendar: false,
            shared_contacts: false,
            shared_calendar: false,
        };
        let (caps, _) = super::super::capabilities::build(&session, support).unwrap();
        let ws = super::super::push::WsState::new(
            false,
            Default::default(),
            std::sync::Arc::new(super::super::push::PushRouting::from_registry(
                std::sync::Arc::clone(&registry),
            )),
        );
        let account = super::super::account::JmapAccount::new(
            client,
            registry,
            Vec::new(),
            caps,
            ws,
            Default::default(),
            Default::default(),
        );
        let old_primary =
            state::cursor_for_scope(installed.scope.clone(), "old", "same-state").unwrap();
        assert!(account.cursor_selection_changed(&old_primary));
        assert!(!account.cursor_selection_changed(&installed));
        let events = account
            .rebaseline_stream(&installed)
            .collect::<Vec<_>>()
            .await;
        let Some(InventoryEvent::Done(done)) = events.last() else {
            panic!("expected complete repair, got {events:?}");
        };
        assert!(done.coverage.is_complete());
        assert_eq!(
            done.coverage.domain,
            CoverageDomain::full(installed.scope.clone())
        );
        assert_eq!(done.end, PartitionEnd::Exhausted);
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.offered() else {
            panic!("repair must supply its closed state");
        };
        assert_eq!(state::decode_cursor(rebased).unwrap().2, "s2");
        let gone = ObjectId(foreign::encode_object("primary", "gone"));
        let later = ObjectId(foreign::encode_object("primary", "later"));
        let InventoryEvent::Batch(first) = &events[0] else {
            panic!("missing listing page")
        };
        assert!(first.items.iter().any(|entry| entry.id == gone));
        assert!(events.iter().any(
            |event| matches!(event, InventoryEvent::Batch(batch) if batch.removed == [gone.clone()])
        ));
        let live = account
            .changes_stream(rebased.clone())
            .collect::<Vec<_>>()
            .await;
        assert!(live.iter().any(
            |event| matches!(event, SyncEvent::Batch(batch) if batch.items.iter().any(
                |change| matches!(change, Change::ObjectChange(change)
                    if change.id == later && change.kind == ObjectChangeKind::Destroyed)
            ))
        ));
    }
}
