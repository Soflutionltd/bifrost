use std::time::Duration;

use bifrost_types::{
    AccountOperation, AccountStream, Batch, ChangeCursor, Checkpoint, CursorScope, ErrorScope,
    Fingerprint, InventoryEntry, MembershipScope, ObjectId, PageBoundary, ServerVersion, SyncEvent,
};
use serde_json::Value;

use crate::etag::GraphETag;
use crate::origin::AdmittedUrl;

use super::GraphAccount;
use super::cursor::{GraphCursorPayload, GraphPageMarker};
#[cfg(test)]
use super::cursor::{encode_cursor, kind_for_scope};
use super::graph_error::{CursorErrorContext, GraphErrorContext, cursor_error_to_account_error};
#[cfg(test)]
use bifrost_types::{FolderId, ObjectType};

pub(super) const MESSAGE_SYNC_SELECT: &str = "\
id,parentFolderId,isRead,flag,categories,changeKey,conversationId,\
internetMessageHeaders,internetMessageId";

#[cfg(test)]
pub(crate) fn inventory_stream(
    account: GraphAccount,
    scope: CursorScope,
) -> AccountStream<bifrost_types::InventoryEvent> {
    let parsed = super::scope::GraphScope::parse(&scope);
    inventory_stream_admitted(account, scope, parsed, ProofExtent::Scope)
}

/// What a clean fresh walk's coverage proof speaks for.
///
/// An events scope is a calendarView delta over a window anchored at the
/// walk's start, so the two differ only there. The fusion walk installs its
/// window as the scope's view (its terminal cursor becomes the change
/// cursor), so its proof is the whole scope: see `coverage_of`. A backfill
/// walk installs nothing; the change cursor keeps following the older window
/// it was established under, so a whole-scope proof from the backfill would
/// discharge debt for events in that older window the backfill never read.
/// It proves only the window it queried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProofExtent {
    /// The walk installs its view: prove the whole scope.
    Scope,
    /// The walk installs nothing: prove only the calendar window it queried.
    QueriedWindow,
    /// Enumerates the installed domain and offers a fresh cursor at completion.
    Rebaseline(Option<bifrost_types::TimeWindow>),
}

pub(crate) fn inventory_stream_admitted(
    account: GraphAccount,
    scope: CursorScope,
    parsed: Result<super::scope::GraphScope, super::cursor::CursorError>,
    extent: ProofExtent,
) -> AccountStream<bifrost_types::InventoryEvent> {
    inventory_stream_from(account, scope, parsed, None, extent)
}

/// The single acceptance condition for resuming a stored inventory page.
///
/// `Account::is_inventory_cursor` delegates to `resume_inventory_stream`, so
/// this is the single acceptance condition for both classification and resume.
fn resumable_inventory(
    cursor: &ChangeCursor,
) -> Option<(GraphCursorPayload, super::scope::GraphScope)> {
    let parsed = super::scope::GraphScope::parse(&cursor.scope).ok()?;
    let payload = match super::cursor::decode_cursor(cursor) {
        Ok(payload) => payload,
        // Keep recognizing an inventory row with no acknowledged position.
        // Resume reports a scoped restart without consuming its inner marker.
        Err(super::cursor::CursorError::InventoryInProgress) => {
            serde_json::from_slice(&cursor.server_state.bytes).ok()?
        }
        Err(_) => return None,
    };
    (payload.inventory_in_progress() && parsed.matches_payload(&payload))
        .then_some((payload, parsed))
}

#[cfg(test)]
fn resumable_inventory_payload(cursor: &ChangeCursor) -> Option<GraphCursorPayload> {
    resumable_inventory(cursor).map(|(payload, _)| payload)
}

pub(crate) fn resume_inventory_stream(
    account: GraphAccount,
    cursor: ChangeCursor,
) -> Option<AccountStream<bifrost_types::InventoryEvent>> {
    let (payload, parsed) = resumable_inventory(&cursor)?;
    if cursor.advanced_through.is_none() {
        return Some(Box::pin(async_stream::stream! {
            let ctx = CursorErrorContext::new(AccountOperation::SyncInventory, cursor.scope);
            yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(
                super::cursor::CursorError::InventoryInProgress, ctx,
            ));
        }));
    }
    Some(inventory_stream_from(
        account,
        cursor.scope,
        Ok(parsed),
        Some(payload),
        // A resumed walk continues the fusion walk the cursor belongs to,
        // which installs its window as the scope's view.
        ProofExtent::Scope,
    ))
}

pub(super) fn rebaseline_domain(
    cursor: &ChangeCursor,
) -> Result<bifrost_types::RebaselineDomain, bifrost_types::AccountError> {
    rebaseline_selection(cursor).map(|(_, _, domain)| domain)
}

/// A public-folder cursor whose baseline stopped standing for the consumer
/// (`PublicFolderCursor::continuous` cleared: degraded over the cap, or a
/// tracked row with no recorded ChangeKey, or never repaired) cannot carry a
/// continuation proof. Same decode and scope/payload match as
/// [`rebaseline_selection`]; a cursor that does not select is no known loss,
/// and keeps the recovery its decode fault already has.
pub(super) fn cursor_continuity_lost(cursor: &ChangeCursor) -> bool {
    matches!(
        rebaseline_selection(cursor),
        Ok((_, GraphCursorPayload::PublicFolder(pf), _)) if !pf.continuous
    )
}

fn rebaseline_selection(
    cursor: &ChangeCursor,
) -> Result<
    (
        super::scope::GraphScope,
        GraphCursorPayload,
        bifrost_types::RebaselineDomain,
    ),
    bifrost_types::AccountError,
> {
    use super::cursor::CursorError;
    use super::scope::GraphScope;
    use bifrost_types::{ObjectType, RebaselineDomain, TimeWindow};

    let select = || {
        let parsed = GraphScope::parse(&cursor.scope)?;
        let payload = super::cursor::decode_cursor(cursor)?;
        if !parsed.matches_payload(&payload) {
            return Err(CursorError::ScopeMismatch);
        }
        if payload.inventory_in_progress() {
            return Err(CursorError::InventoryInProgress);
        }
        let folder = parsed.folder().clone();
        let domain = match parsed {
            GraphScope::Events { .. } => {
                // v6 minted both UTC bounds from the same instant, 455 days
                // apart. The opaque server link need not expose either bound.
                let end = payload
                    .calendar_window_end()
                    .ok_or(CursorError::Unsupported)?;
                let start = end
                    .checked_sub(super::scope::CALENDAR_WINDOW_SECONDS)
                    .ok_or(CursorError::Unsupported)?;
                jiff::Timestamp::from_second(start).map_err(|_| CursorError::Unsupported)?;
                jiff::Timestamp::from_second(end).map_err(|_| CursorError::Unsupported)?;
                let window =
                    TimeWindow::new(Some(start), Some(end)).ok_or(CursorError::Unsupported)?;
                RebaselineDomain::GraphCalendarView { folder, window }
            }
            GraphScope::Mail { .. } | GraphScope::PublicFolder { .. } => RebaselineDomain::Folder {
                folder,
                ty: ObjectType::Email,
            },
            GraphScope::Contacts { .. } => RebaselineDomain::Folder {
                folder,
                ty: ObjectType::Contact,
            },
        };
        Ok((parsed, payload, domain))
    };
    select().map_err(|error| {
        cursor_error_to_account_error(
            error,
            CursorErrorContext::new(AccountOperation::SyncInventory, cursor.scope.clone()),
        )
    })
}

pub(super) fn rebaseline_stream(
    account: GraphAccount,
    cursor: &ChangeCursor,
) -> AccountStream<bifrost_types::InventoryEvent> {
    use bifrost_types::{InventoryEvent, RebaselineDomain};

    match rebaseline_selection(cursor) {
        Ok((_, GraphCursorPayload::PublicFolder(pf), _)) => {
            super::public_folder::public_folder_rebaseline_stream(
                account,
                cursor.scope.clone(),
                *pf,
            )
        }
        Ok((parsed, _, domain)) => {
            let window = match domain {
                RebaselineDomain::GraphCalendarView { window, .. } => Some(window),
                _ => None,
            };
            inventory_stream_from(
                account,
                cursor.scope.clone(),
                Ok(parsed),
                None,
                ProofExtent::Rebaseline(window),
            )
        }
        Err(error) => Box::pin(futures::stream::once(async {
            InventoryEvent::Terminated(error)
        })),
    }
}

fn inventory_stream_from(
    account: GraphAccount,
    scope: CursorScope,
    parsed: Result<super::scope::GraphScope, super::cursor::CursorError>,
    resume: Option<GraphCursorPayload>,
    extent: ProofExtent,
) -> AccountStream<bifrost_types::InventoryEvent> {
    Box::pin(async_stream::stream! {
        let sync_ctx = CursorErrorContext::new(AccountOperation::SyncInventory, scope.clone());
        let parsed = match parsed.and_then(|parsed| parsed.kind().map(|_| parsed)) {
            Ok(parsed) => parsed,
            Err(error) => {
                yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(error, sync_ctx));
                return;
            }
        };
        let client = match parsed.client(&account) {
            Ok(client) => client.clone(),
            Err(error) => {
                yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(
                    super::cursor::routing_error(error),
                    sync_ctx,
                ));
                return;
            }
        };
        let rebaseline = matches!(extent, ProofExtent::Rebaseline(_));
        let start = match resume {
            // The persisted page link is re-admitted onto this scope's
            // client: it is the consumer's durable state, and following a
            // link that does not admit would send the bearer wherever it
            // names.
            Some(payload) => match payload.advanced_through() {
                Some(marker) => super::cursor::admit_resume_url(&client, &marker.next_link)
                    .map(|url| (url, payload.calendar_window_end(), None)),
                None => {
                    yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(
                        // The envelope and payload are understood. The
                        // engine acknowledged no outer page marker, so this
                        // is a scope-local restart, not an account-wide
                        // schema reset.
                        super::cursor::CursorError::InventoryInProgress,
                        sync_ctx,
                    ));
                    return;
                }
            },
            None => match match extent {
                ProofExtent::Rebaseline(Some(window)) => parsed
                    .calendar_delta_path(&client.api_path_prefix(), window)
                    .map(|path| (path, Some(window))),
                _ => parsed.delta_path(&account, jiff::Timestamp::now()),
            } {
                Ok((path, window)) => match client.api_url(&path) {
                    Ok(url) => Ok((url, window.and_then(bifrost_types::TimeWindow::to), window)),
                    Err(error) => {
                        yield bifrost_types::InventoryEvent::Terminated(super::graph_error::into_account_error(
                            error,
                            GraphErrorContext::graph(AccountOperation::SyncInventory)
                                .with_scope(ErrorScope::Cursor(scope.clone())),
                        ));
                        return;
                    }
                },
                Err(error) => Err(error),
            },
        };
        let (current_url, calendar_window_end, window) = match start {
            Ok(start) => start,
            Err(error) => {
                yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(error, sync_ctx));
                return;
            }
        };
        let proof = match (extent, window) {
            (ProofExtent::QueriedWindow, Some(window)) => bifrost_types::CoverageDomain::for_partition(
                scope.clone(), &bifrost_types::InventoryPartition::Time(window),
            ),
            _ => bifrost_types::CoverageDomain::full(scope.clone()),
        };
        use futures::StreamExt;
        let mut walk = super::delta::walk(
            account, scope, parsed, client, current_url,
            super::delta::DeltaLane::Inventory { calendar_window_end, proof, rebaseline },
        );
        while let Some(event) = walk.next().await {
            match event {
                super::delta::DeltaEvent::Page(page) => yield inventory_batch(
                    page.entries, page.removed, page.boundary, page.cursor,
                    page.coverage, page.bytes_in,
                ),
                super::delta::DeltaEvent::Terminated(error) => {
                    yield bifrost_types::InventoryEvent::Terminated(error);
                }
                super::delta::DeltaEvent::Done(checkpoint, coverage) => {
                    yield bifrost_types::InventoryEvent::Done(bifrost_types::InventoryCompletion::new(
                        checkpoint, coverage, bifrost_types::PartitionEnd::Exhausted,
                    ));
                }
            }
        }
    })
}

pub(crate) fn inventory_entry_from_value(
    scope: &CursorScope,
    value: &Value,
) -> Option<InventoryEntry> {
    let parsed = super::scope::GraphScope::parse(scope).ok()?;
    let item = super::wire_item::GraphItem::decode(value);
    let id = item.id.filter(|id| parsed.admits_item_id(id))?;
    let membership = parsed.membership(item.parent_folder)?;
    Some(inventory_entry_from_admitted(
        &parsed,
        value,
        item,
        parsed.mint_object_id(id),
        membership,
    ))
}

pub(super) fn inventory_entry_from_admitted(
    scope: &super::scope::GraphScope,
    value: &Value,
    item: super::wire_item::GraphItem<'_>,
    id: ObjectId,
    membership: MembershipScope,
) -> InventoryEntry {
    let etag = graph_etag(value);
    let (protocol, object_type) = match scope {
        super::scope::GraphScope::Mail { .. } => (
            bifrost_types::Protocol::Graph,
            bifrost_types::ObjectType::Email,
        ),
        super::scope::GraphScope::Events { .. } => (
            bifrost_types::Protocol::Graph,
            bifrost_types::ObjectType::CalendarEvent,
        ),
        super::scope::GraphScope::Contacts { .. } => (
            bifrost_types::Protocol::Graph,
            bifrost_types::ObjectType::Contact,
        ),
        super::scope::GraphScope::PublicFolder { .. } => (
            bifrost_types::Protocol::Ews,
            bifrost_types::ObjectType::Email,
        ),
    };
    let fingerprint = Fingerprint {
        server_version: etag
            .map(|etag| ServerVersion::etag(protocol, object_type, etag.into_entity_tag()))
            .unwrap_or(ServerVersion::Unavailable),
        size: None,
        flags_hash: flags_hash(value),
    };
    let message_id = internet_header(value, "Message-ID").or_else(|| {
        value
            .get("internetMessageId")
            .and_then(Value::as_str)
            .map(str::to_string)
    });
    let references = internet_header(value, "References")
        .map(|header| header.split_whitespace().map(str::to_string).collect())
        .unwrap_or_default();
    let in_reply_to = internet_header(value, "In-Reply-To");
    let thread_id = item.conversation.and_then(|thread| scope.thread_id(thread));

    InventoryEntry {
        id,
        memberships: vec![membership],
        blob_id: None,
        fingerprint,
        thread_id,
        message_id,
        references,
        in_reply_to,
    }
}

#[cfg(test)]
pub(crate) fn membership_from_value(scope: &CursorScope, value: &Value) -> MembershipScope {
    super::scope::GraphScope::parse(scope)
        .expect("supported scope")
        .membership(super::wire_item::GraphItem::decode(value).parent_folder)
        .expect("valid parent")
}

#[cfg(test)]
pub(crate) fn sync_scope_readable(scope: &CursorScope) -> bool {
    super::scope::GraphScope::parse(scope).is_ok_and(|parsed| parsed.kind().is_ok())
}

#[cfg(test)]
pub(crate) fn sync_object_id(scope: &CursorScope, id: &str) -> ObjectId {
    super::scope::GraphScope::parse(scope)
        .expect("supported scope")
        .mint_object_id(id)
}

pub(crate) fn graph_etag(value: &Value) -> Option<GraphETag> {
    // Both observations retain their distinct wire meaning.
    let item = super::wire_item::GraphItem::decode(value);
    item.etag
        .map(GraphETag::from_odata_annotation)
        .or_else(|| item.change_key.map(graph_change_key_etag))
}

/// Turn Graph's opaque change key into the weak HTTP entity-tag used by
/// `If-Match` when the provider omitted its `@odata.etag` annotation.
pub(crate) fn graph_change_key_etag(change_key: &str) -> GraphETag {
    GraphETag::from_change_key(change_key)
}

/// A page marker names a resumable page, so it takes an admitted link: an
/// unadmitted server link cannot be persisted.
pub(crate) fn page_marker(
    next_link: &AdmittedUrl,
    last_seen_id: Option<String>,
) -> GraphPageMarker {
    GraphPageMarker {
        next_link: next_link.as_str().to_string(),
        last_seen_id,
    }
}

#[cfg(test)]
pub(crate) fn initial_delta_url(
    account: &GraphAccount,
    scope: &CursorScope,
) -> Result<String, super::cursor::CursorError> {
    initial_delta_request(account, scope, jiff::Timestamp::now()).map(|(url, _)| url)
}

#[cfg(test)]
fn initial_delta_request(
    account: &GraphAccount,
    scope: &CursorScope,
    now: jiff::Timestamp,
) -> Result<(String, Option<bifrost_types::TimeWindow>), super::cursor::CursorError> {
    let parsed = super::scope::GraphScope::parse(scope)?;
    parsed.delta_path(account, now)
}

/// A `calendarView` window bound, `days` from `now`. A bound that runs off the
/// representable range falls back to `now` rather than widening the window
/// unpredictably.
pub(super) fn calendar_view_timestamp(now: jiff::Timestamp, days: i64) -> jiff::Timestamp {
    // A Timestamp is an absolute UTC instant, so its arithmetic accepts fixed
    // durations rather than calendar-day spans. Treat these UTC window bounds
    // as exact 24-hour days; adding a Span with a non-zero `days` component
    // fails and silently falls back to `now`, producing a zero-width window.
    let seconds = days.saturating_mul(24 * 60 * 60);
    now.checked_add(jiff::SignedDuration::from_secs(seconds))
        .unwrap_or(now)
}

pub(super) fn format_calendar_timestamp(at: jiff::Timestamp) -> String {
    jiff::tz::Offset::UTC
        .to_datetime(at)
        .strftime("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

/// Inventory page carrying the coverage it advances across.
///
/// Separate from the generic `batch` helper because that one is also used for
/// change streams, where coverage is meaningless.
pub(crate) fn inventory_batch(
    items: Vec<InventoryEntry>,
    removed: Vec<ObjectId>,
    page_boundary: PageBoundary,
    cursor: Option<ChangeCursor>,
    coverage: bifrost_types::InventoryCoverageReport,
    bytes_in: u64,
) -> bifrost_types::InventoryEvent {
    bifrost_types::InventoryEvent::Batch(bifrost_types::InventoryBatch {
        items,
        removed,
        page_boundary,
        server_latency: Duration::default(),
        bytes_in,
        checkpoint: bifrost_types::PageCheckpoint::new(cursor.map(Checkpoint::Change), &coverage),
        coverage,
        identity: None,
    })
}

/// Coverage for a checkpoint emitted after `obligations` were observed.
///
/// The domain is the whole scope: a Graph delta enumeration walks the scope in
/// one logical pass, paging through it, rather than serving engine-chosen
/// partitions. A page's report over the whole scope is not an over-claim the
/// engine acts on, because it records a page's report as debt only; the
/// walk's `Done` is its one proof. That `Done` carries only the final page's
/// obligations, which is cumulative only because the one obligation this walk
/// raises (an id-less value's barrier) ends the walk on the page that raised
/// it, so a walk that reaches `Done` raised nothing earlier. A walk that went
/// on past an obligation would have to accumulate them.
///
/// An events scope is a calendarView delta over a window anchored at the walk's
/// start, so two fresh walks of one scope enumerate different windows under one
/// `Full` domain, and a later walk's proof discharges debt in a day that has
/// since left the window. That is deliberate. The scope IS the rolling window
/// the consumer syncs, and the event that aged out is no longer in the view an
/// Outlook user sees, so it is no longer owed. A `TimeRange` domain would
/// instead leave that debt open for ever (the window only moves forward),
/// withholding the scope's completion and repair over an event nobody can see.
/// This holds only where the clean walk installs the new window as the scope's
/// view, as the fusion walk's change cursor does. A backfill walk installs
/// nothing, so its clean pages and `Done` prove only the window they queried
/// (`ProofExtent::QueriedWindow`). Its obligation-bearing pages still raise
/// debt over the whole scope, through this function: Graph documents
/// `@removed` records for events outside the queried window, and a value with
/// no usable id cannot be placed inside it. A barrier a backfill raises in the
/// part of its window a later, forward-shifted backfill no longer reads is
/// therefore settled by the next fusion walk (the horizon reseed at the
/// latest) or a waiver, not by the shifted backfill, which never read it.
pub(crate) fn coverage_of(
    scope: &CursorScope,
    obligations: &[bifrost_types::InventoryObligation],
) -> bifrost_types::InventoryCoverageReport {
    bifrost_types::InventoryCoverageReport::from_obligations(
        bifrost_types::CoverageDomain::full(scope.clone()),
        obligations,
    )
}

pub(crate) fn batch<T>(
    items: Vec<T>,
    page_boundary: PageBoundary,
    cursor: Option<ChangeCursor>,
    bytes_in: u64,
) -> SyncEvent<T> {
    SyncEvent::Batch(Batch {
        items,
        page_boundary,
        server_latency: Duration::default(),
        bytes_in,
        checkpoint: cursor.map(Checkpoint::Change),
    })
}

#[cfg(test)]
pub(crate) fn scope_matches_payload(scope: &CursorScope, payload: &GraphCursorPayload) -> bool {
    super::scope::GraphScope::parse(scope).is_ok_and(|parsed| parsed.matches_payload(payload))
}

fn internet_header(value: &Value, name: &str) -> Option<String> {
    let headers = value.get("internetMessageHeaders")?.as_array()?;
    headers.iter().find_map(|header| {
        let header_name = header.get("name")?.as_str()?;
        header_name.eq_ignore_ascii_case(name).then(|| {
            header
                .get("value")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        })
    })
}

fn flags_hash(value: &Value) -> u64 {
    let flags = super::wire_item::GraphItem::decode(value).flags;
    tracked_flags_hash(flags.read, flags.status, flags.categories)
}

pub(crate) fn tracked_flags_hash<'a>(
    is_read: Option<bool>,
    flag_status: Option<&str>,
    categories: impl IntoIterator<Item = &'a str>,
) -> u64 {
    // This is a provider-state fingerprint, not a set of writable flag tokens.
    // Preserve false versus missing and complete versus notFlagged: collapsing
    // those into the read projection would hide real observed state changes.
    let mut flags = Vec::new();
    if let Some(is_read) = is_read {
        flags.push(format!("isread={is_read}"));
    }
    if let Some(status) = flag_status {
        flags.push(format!("flag={}", status.to_ascii_lowercase()));
    }
    flags.extend(
        categories
            .into_iter()
            .map(|category| format!("category={}", category.to_ascii_lowercase())),
    );
    bifrost_types::canonical_flags_hash(flags)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bifrost_types::QueryId;
    use futures::StreamExt;
    use serde_json::json;

    use crate::client::GraphClient;

    use super::super::PushMode;
    use super::*;
    use crate::client::ScriptedRestResponse;

    fn test_account() -> GraphAccount {
        GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::GraphSubscriptions)
    }

    #[tokio::test]
    async fn graph_rebaseline_calendar_walk_rebases_at_installed_bounds() {
        use bifrost_types::{
            Account, CoverageDomain, InventoryEvent, PageCheckpoint, PartitionEnd,
        };

        let account = test_account();
        let client = account.mailboxes.primary();
        client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [], "@odata.deltaLink": "https://graph.microsoft.com/v1.0/repaired"
            }),
        )]);
        let scope = CursorScope::FolderType {
            folder: FolderId("calendar".into()),
            ty: ObjectType::CalendarEvent,
        };
        let installed_end: jiff::Timestamp = "2026-04-01T12:00:00Z".parse().unwrap();
        let cursor = encode_cursor(
            scope.clone(),
            GraphCursorPayload::new(
                kind_for_scope(&scope).unwrap(),
                &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/installed"),
                None,
            )
            .with_calendar_window_end_option(Some(installed_end.as_second())),
        )
        .unwrap();
        let events: Vec<_> = account.rebaseline_stream(&cursor).collect().await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = events.as_slice() else {
            panic!("expected quiet rebaseline to complete: {events:?}");
        };
        assert!(matches!(page.checkpoint, PageCheckpoint::None));
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("calendar repair must supply a live cursor");
        };
        assert_eq!(
            account.rebaseline_domain(rebased).unwrap(),
            account.rebaseline_domain(&cursor).unwrap(),
        );
        assert_eq!(done.coverage.domain, CoverageDomain::full(scope));
        assert!(done.coverage.is_complete());
        assert_eq!(done.end, PartitionEnd::Exhausted);
        assert_eq!(done.identity, account.cursor_identity(&cursor));

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 1);
        let url = reqwest::Url::parse(&requests[0].url).unwrap();
        assert!(
            url.path()
                .ends_with("/calendars/calendar/calendarView/delta")
        );
        let query: HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(query["startDateTime"], "2025-01-01T12:00:00Z");
        assert_eq!(query["endDateTime"], "2026-04-01T12:00:00Z");
    }

    #[tokio::test]
    async fn graph_rebaseline_rest_removes_mail_added_before_repair_and_deleted_after() {
        use bifrost_types::{
            Account, Change, InventoryEvent, PageCheckpoint, ScopeChangeKind, SyncEvent,
        };

        let account = test_account();
        let client = account.mailboxes.primary();
        let installed_url = "https://graph.microsoft.com/v1.0/installed";
        let next_url = "https://graph.microsoft.com/v1.0/next-page";
        let repair_url = "https://graph.microsoft.com/v1.0/repaired";
        client.script_rest([
            ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({
                "value": [{"id": "added", "parentFolderId": "inbox"}], "@odata.nextLink": next_url
            })),
            ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({
                "value": [], "@odata.deltaLink": repair_url
            })),
            ScriptedRestResponse::json(reqwest::StatusCode::OK, json!({
                "value": [{"id": "added", "@removed": {"reason": "deleted"}}],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/after-deletion"
            })),
        ]);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".into()),
            ty: ObjectType::Email,
        };
        let installed = encode_cursor(
            scope.clone(),
            GraphCursorPayload::new(
                kind_for_scope(&scope).unwrap(),
                &AdmittedUrl::for_tests(installed_url),
                None,
            ),
        )
        .unwrap();

        let repair: Vec<_> = account.rebaseline_stream(&installed).collect().await;
        let [
            InventoryEvent::Batch(page),
            InventoryEvent::Batch(final_page),
            InventoryEvent::Done(done),
        ] = repair.as_slice()
        else {
            panic!("expected two repair pages and completion: {repair:?}");
        };
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id.0, "added");
        assert_eq!(page.checkpoint, PageCheckpoint::None);
        assert_eq!(final_page.checkpoint, PageCheckpoint::None);
        assert_eq!(final_page.page_boundary, PageBoundary::Final);
        assert!(done.coverage.is_complete());
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("repair must supply a live cursor");
        };

        let changes: Vec<_> = account.changes_stream(rebased.clone()).collect().await;
        let [SyncEvent::Batch(batch), SyncEvent::CaughtUp { .. }] = changes.as_slice() else {
            panic!("expected a complete live delta round: {changes:?}");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [Change::ScopeChange(change)] if change.id.0 == "added"
                && change.kind == ScopeChangeKind::Removed
                && scope.covers(&change.membership)
        ));
        let requests = client.take_rest_requests();
        assert!(
            requests[0]
                .url
                .contains("/mailFolders/inbox/messages/delta")
        );
        assert_eq!(requests[1].url, next_url);
        assert_eq!(requests[2].url, repair_url);
    }

    #[test]
    fn initial_delta_url_supports_email_scope() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let url = initial_delta_url(&account, &scope).expect("email scope is supported");
        assert!(url.starts_with("/me/mailFolders/inbox/messages/delta?"));
    }

    #[test]
    fn client_for_scope_routes_foreign_prefix() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let foreign_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMk"),
            ty: ObjectType::Email,
        };
        let primary_scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        // The foreign scope routes through the shared client, whose
        // prefix targets `/users/{mailbox}`.
        assert_eq!(
            account
                .client_for_scope(&foreign_scope)
                .expect("configured")
                .api_path_prefix(),
            "/users/shared%40contoso.com"
        );
        // A primary scope stays on `/me`.
        assert_eq!(
            account
                .client_for_scope(&primary_scope)
                .expect("primary")
                .api_path_prefix(),
            "/me"
        );
        let unconfigured = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("other@contoso.com", "AAMk"),
            ty: ObjectType::Email,
        };
        assert!(matches!(
            account.client_for_scope(&unconfigured),
            Err(crate::error::GraphError::Configuration { .. })
        ));
    }

    /// The engine-facing half of that rejection: a persisted scope whose
    /// shared mailbox left the configuration must quarantine ONE scope, not
    /// escalate. `ScopeRevoked` carrying `ErrorScope::Cursor` derives
    /// `DisableScope`; the same kind without a scope would derive
    /// `RestartAccount` and re-run discovery for every other mailbox over a
    /// condition discovery cannot fix.
    ///
    /// Hermetic: the scope is refused before the first delta request.
    #[tokio::test]
    async fn a_stale_foreign_scope_disables_only_itself() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let stale = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("gone@contoso.com", "AAMk"),
            ty: ObjectType::Email,
        };
        let mut stream = inventory_stream(account, stale.clone());
        let bifrost_types::InventoryEvent::Terminated(error) =
            stream.next().await.expect("an event")
        else {
            panic!("expected InventoryEvent::Terminated");
        };
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::ScopeRevoked
            )
        ));
        assert_eq!(error.scope(), Some(&ErrorScope::Cursor(stale.clone())));
        match error.recovery() {
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(
                scope,
            )) => assert_eq!(scope, &stale),
            other => panic!("expected DisableScope, got {other:?}"),
        }
        assert!(stream.next().await.is_none(), "Terminated ends the walk");
    }

    #[tokio::test]
    async fn inventory_walks_the_absolute_next_link_and_rejects_a_page_without_either_link() {
        let client = GraphClient::new("token");
        client.script_rest([
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id": "one", "changeKey": "ck-one"}],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
                }),
            ),
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id": "two", "changeKey": "ck-two"}]
                }),
            ),
        ]);
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let mut stream = inventory_stream(account, scope);
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        let Some(bifrost_types::InventoryEvent::Batch(batch)) = stream.next().await else {
            panic!("the malformed final page still delivers its sibling");
        };
        assert_eq!(batch.items[0].id.0, "two");
        assert!(batch.checkpoint.accepted(false).is_none());
        let bifrost_types::InventoryEvent::Terminated(error) =
            stream.next().await.expect("neither-link failure")
        else {
            panic!("expected termination")
        };
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        ));
        assert!(stream.next().await.is_none(), "Terminated ends the walk");
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[0]
                .url
                .contains("/me/mailFolders/inbox/messages/delta?")
        );
        assert_eq!(
            requests[1].url,
            "https://graph.microsoft.com/v1.0/next?page=2"
        );
    }

    /// A delta server that hands back a `nextLink` the walk has already
    /// fetched would spin the inventory forever - `PageWalk` must refuse
    /// the repeat and project the refusal as `Terminated`, exactly like the
    /// folder-list walk (`a_repeated_next_link_refuses_the_folder_walk`).
    #[tokio::test]
    async fn a_repeated_next_link_refuses_the_inventory_delta_walk() {
        let client = GraphClient::new("token");
        client.script_rest([
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id": "one", "changeKey": "ck-one"}],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
                }),
            ),
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id": "two", "changeKey": "ck-two"}],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
                }),
            ),
        ]);
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let mut stream = inventory_stream(account, scope);
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        let bifrost_types::InventoryEvent::Terminated(error) =
            stream.next().await.expect("repeated-link refusal")
        else {
            panic!("expected termination")
        };
        // A repeated link is a semantic breach of the paging contract by a
        // response that parsed fine, not a parse failure.
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        ));
        assert!(stream.next().await.is_none(), "Terminated ends the walk");
        let requests = client.take_rest_requests();
        assert_eq!(
            requests.len(),
            2,
            "the repeated link is refused before a third fetch"
        );
    }

    #[tokio::test]
    async fn an_acked_inventory_page_resumes_at_its_next_link() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let first_client = GraphClient::new("token");
        first_client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [{"id": "one", "changeKey": "ck-one"}],
                "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
            }),
        )]);
        let first = GraphAccount::new_for_tests(first_client, PushMode::GraphSubscriptions);
        let mut stream = inventory_stream(first, scope.clone());
        let bifrost_types::InventoryEvent::Batch(batch) = stream.next().await.expect("first page")
        else {
            panic!("expected first inventory batch");
        };
        let bifrost_types::PageCheckpoint::Advance(Checkpoint::Change(cursor)) = batch.checkpoint
        else {
            panic!("mid-inventory page must checkpoint");
        };

        let resumed_client = GraphClient::new("token");
        resumed_client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [{"id": "two", "changeKey": "ck-two"}],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta"
            }),
        )]);
        let resumed =
            GraphAccount::new_for_tests(resumed_client.clone(), PushMode::GraphSubscriptions);
        let mut stream =
            resume_inventory_stream(resumed, cursor).expect("Graph inventory cursor resumes");
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Done(_))
        ));
        let requests = resumed_client.take_rest_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].url,
            "https://graph.microsoft.com/v1.0/next?page=2"
        );
    }

    #[tokio::test]
    async fn inventory_tombstone_evicts_its_cached_etag() {
        let client = GraphClient::new("token");
        client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [{"id":"gone", "@removed":{"reason":"deleted"}}],
                "@odata.deltaLink":"https://graph.microsoft.com/v1.0/delta"
            }),
        )]);
        let account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
        account
            .etag_index
            .lock()
            .insert("gone".to_string(), GraphETag::from_odata_annotation("old"));
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let mut stream = inventory_stream(account.clone(), scope);
        let Some(bifrost_types::InventoryEvent::Batch(batch)) = stream.next().await else {
            panic!("the tombstone page still completes inventory");
        };
        assert!(
            batch.items.is_empty(),
            "a tombstone is not a live inventory entry"
        );
        assert_eq!(batch.removed, vec![ObjectId("gone".into())]);
        assert!(batch.checkpoint.accepted(false).is_some());
        let _ = stream.next().await;
        assert_eq!(account.etag_index.lock().get("gone"), None);
    }

    #[tokio::test]
    async fn inventory_tombstones_keep_the_scope_object_identity_on_page_checkpoints() {
        for (scope, expected) in [
            (
                CursorScope::FolderType {
                    folder: super::super::foreign::encode_foreign("owner", "inbox"),
                    ty: ObjectType::Email,
                },
                ObjectId(super::super::foreign::encode_foreign("owner", "gone").0),
            ),
            (
                CursorScope::FolderType {
                    folder: FolderId("calendar".into()),
                    ty: ObjectType::CalendarEvent,
                },
                ObjectId("calendar::gone".into()),
            ),
        ] {
            let client = GraphClient::new("token");
            client.script_rest([ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{"id":"gone", "@removed":{"reason":"deleted"}}],
                    "@odata.nextLink":"https://graph.microsoft.com/v1.0/next"
                }),
            )]);
            let account = GraphAccount::new_for_tests_with_shared(
                client,
                PushMode::GraphSubscriptions,
                &["owner".into()],
            );
            let mut stream = inventory_stream(account, scope.clone());
            let Some(bifrost_types::InventoryEvent::Batch(batch)) = stream.next().await else {
                panic!("expected tombstone page")
            };
            assert!(batch.items.is_empty());
            assert_eq!(batch.removed, vec![expected]);
            let Some(Checkpoint::Change(cursor)) = batch.checkpoint.accepted(false) else {
                panic!("removal and page checkpoint must travel together")
            };
            assert_eq!(cursor.scope, scope);
            assert!(resumable_inventory_payload(cursor).is_some());
        }
    }

    #[tokio::test]
    async fn an_inventory_cursor_without_its_outer_marker_restarts_only_its_scope() {
        let client = GraphClient::new("token");
        client.script_rest([]);
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let payload = GraphCursorPayload::inventory_page(
            kind_for_scope(&scope).expect("email scope maps"),
            GraphPageMarker {
                next_link: "https://graph.microsoft.com/v1.0/next?page=2".to_string(),
                last_seen_id: Some("m1".to_string()),
            },
            None,
        );
        let mut cursor = encode_cursor(scope.clone(), payload).expect("cursor encodes");
        // The outer field is authoritative even when the payload copy has a
        // marker: an unacknowledged page position must not be resumed.
        cursor.advanced_through = None;

        let mut stream = resume_inventory_stream(account, cursor).expect("inventory cursor");
        let Some(bifrost_types::InventoryEvent::Terminated(error)) = stream.next().await else {
            panic!("a cleared in-progress cursor must terminate for scoped restart");
        };
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::CursorInvalid
            )
        ));
        assert!(matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Engine(
                bifrost_types::EngineDirective::RestartScope(restarted)
            ) if restarted == &scope
        ));
        assert_eq!(client.wire_attempts(), 0, "no cursor URL is followed");
    }

    #[test]
    fn initial_delta_url_uses_shared_mailbox_prefix() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &["shared@contoso.com".to_string()],
        );
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMk"),
            ty: ObjectType::Email,
        };
        let url = initial_delta_url(&account, &scope).expect("foreign email scope is supported");
        // The mailbox rides in the `/users/{id}` segment; the native
        // folder id (the foreign prefix stripped) rides in
        // `/mailFolders/{id}`.
        assert!(
            url.starts_with("/users/shared%40contoso.com/mailFolders/AAMk/messages/delta?"),
            "unexpected url: {url}"
        );
    }

    /// Every page of a foreign inventory walk rides the OWNING mailbox's
    /// client, including the absolute `@odata.nextLink` continuation.
    ///
    /// The primary client is armed with an empty script, so a walk that
    /// falls back to it panics at the offending request rather than
    /// answering from a queue it shares with the shared client. Asserting
    /// the URL alone would prove nothing here: `initial_delta_url` has
    /// always built the `/users/{mailbox}` prefix off `client_for_scope`,
    /// and the continuation URL is whatever Graph minted, so both are
    /// identical whichever client carries them.
    #[tokio::test]
    async fn every_page_of_a_foreign_inventory_walk_rides_the_owner_client() {
        let primary = GraphClient::new("primary-token");
        // Armed, empty: the primary must not be asked for anything.
        primary.script_rest([]);
        let shared = GraphClient::new("shared-token").for_shared_mailbox("shared@contoso.com");
        shared.script_rest([
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{ "id": "m1", "changeKey": "ck1" }],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/shared%40contoso.com/delta?$skiptoken=p2"
                }),
            ),
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [],
                    "@odata.deltaLink": "https://graph.microsoft.com/v1.0/users/shared%40contoso.com/delta?$deltatoken=d1"
                }),
            ),
        ]);
        let account = GraphAccount::new_for_tests_with_shared_clients(
            primary.clone(),
            PushMode::GraphSubscriptions,
            HashMap::from([("shared@contoso.com".to_string(), shared.clone())]),
        );
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMk"),
            ty: ObjectType::Email,
        };

        let mut stream = inventory_stream(account, scope);
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Batch(_))
        ));
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Done(_))
        ));

        let requests = shared.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[0]
                .url
                .contains("/users/shared%40contoso.com/mailFolders/AAMk/messages/delta?"),
            "unexpected first URL: {}",
            requests[0].url,
        );
        assert_eq!(
            requests[1].url,
            "https://graph.microsoft.com/v1.0/users/shared%40contoso.com/delta?$skiptoken=p2"
        );
        assert!(
            primary.take_rest_requests().is_empty(),
            "the primary client must not see a foreign-scope request"
        );
    }

    #[test]
    fn initial_delta_url_supports_event_scope() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("calendar".to_string()),
            ty: ObjectType::CalendarEvent,
        };
        let now = jiff::Timestamp::new(1_700_000_000, 0).expect("fixed test timestamp");
        let (url, window) =
            initial_delta_request(&account, &scope, now).expect("event scope is supported");
        let window = window.expect("an events scope queries a window");
        assert_eq!(
            window.from(),
            Some(
                now.checked_sub(jiff::SignedDuration::from_secs(90 * 24 * 60 * 60))
                    .expect("ninety days back is representable")
                    .as_second()
            ),
            "the window a backfill proves must start where the URL's start bound does"
        );
        let end = window.to();
        assert!(url.starts_with("/me/calendars/calendar/calendarView/delta?"));
        assert!(url.contains("startDateTime="), "{url}");
        assert!(url.contains("endDateTime="), "{url}");
        assert!(
            !url.contains("$select"),
            "event delta does not support $select: {url}"
        );
        assert_eq!(
            end,
            Some(
                now.checked_add(jiff::SignedDuration::from_secs(365 * 24 * 60 * 60))
                    .expect("one year is representable")
                    .as_second()
            ),
            "the stored calendar horizon must match the URL's future end bound"
        );
    }

    #[tokio::test]
    async fn event_inventory_sends_documented_preferences_on_each_delta_page() {
        let client = GraphClient::new("token");
        client.script_rest([
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [{ "id": "event-1", "changeKey": "ck1" }],
                    "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
                }),
            ),
            ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [],
                    "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?token=done"
                }),
            ),
        ]);
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("calendar".to_string()),
            ty: ObjectType::CalendarEvent,
        };

        let events: Vec<_> = inventory_stream(account, scope).collect().await;
        assert!(matches!(
            events.last(),
            Some(bifrost_types::InventoryEvent::Done(_))
        ));
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert!(!requests[0].url.contains("$select"), "{}", requests[0].url);
        for request in requests {
            assert_eq!(
                request.prefer.as_deref(),
                Some("odata.maxpagesize=50, outlook.timezone=\"UTC\"")
            );
        }
    }

    /// A backfill walk installs no change cursor, so its clean proof must be
    /// the calendar window it queried, never the whole scope the installed
    /// (older) window also belongs to. The fusion door keeps the whole scope,
    /// and a page carrying an unplaceable value raises whole-scope debt on
    /// either door.
    #[tokio::test]
    async fn event_backfill_proves_only_the_window_it_queried() {
        use bifrost_types::{Account as _, CoverageCoordinate, InventoryEvent, InventoryPartition};
        fn walk_pages() -> [ScriptedRestResponse; 2] {
            [
                ScriptedRestResponse::json(
                    reqwest::StatusCode::OK,
                    json!({
                        "value": [{ "id": "event-1", "changeKey": "ck1" }],
                        "@odata.nextLink": "https://graph.microsoft.com/v1.0/next?page=2"
                    }),
                ),
                ScriptedRestResponse::json(
                    reqwest::StatusCode::OK,
                    json!({
                        "value": [],
                        "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?token=done"
                    }),
                ),
            ]
        }
        fn domains(events: &[InventoryEvent]) -> Vec<CoverageCoordinate> {
            events
                .iter()
                .filter_map(|event| match event {
                    InventoryEvent::Batch(batch) => Some(batch.coverage.domain.coordinate.clone()),
                    InventoryEvent::Done(done) => Some(done.coverage.domain.coordinate.clone()),
                    _ => None,
                })
                .collect()
        }
        let scope = CursorScope::FolderType {
            folder: FolderId("calendar".to_string()),
            ty: ObjectType::CalendarEvent,
        };
        let client = GraphClient::new("token");
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);

        client.script_rest(walk_pages());
        let backfill: Vec<_> = account
            .inventory_partition_stream(scope.clone(), InventoryPartition::Full)
            .collect()
            .await;
        assert!(matches!(backfill.last(), Some(InventoryEvent::Done(_))));
        let backfill = domains(&backfill);
        assert_eq!(backfill.len(), 3, "two pages and Done: {backfill:?}");
        for coordinate in &backfill {
            assert!(
                matches!(coordinate, CoverageCoordinate::TimeRange(window)
                    if window.from().is_some() && window.to().is_some()),
                "a backfill proof must be the bounded window it queried: {coordinate:?}"
            );
        }

        client.script_rest(walk_pages());
        let fusion: Vec<_> = account.inventory_stream(scope.clone()).collect().await;
        assert!(
            domains(&fusion)
                .iter()
                .all(|coordinate| *coordinate == CoverageCoordinate::Full),
            "the fusion walk installs its window as the view and proves the scope"
        );

        client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [{ "changeKey": "no-id" }],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?token=done"
            }),
        )]);
        let barrier: Vec<_> = account
            .inventory_partition_stream(scope, InventoryPartition::Full)
            .collect()
            .await;
        let InventoryEvent::Batch(page) = &barrier[0] else {
            panic!("the barrier page is delivered first: {barrier:?}");
        };
        assert!(page.coverage.has_barrier());
        assert_eq!(
            page.coverage.domain.coordinate,
            CoverageCoordinate::Full,
            "an unplaceable value may lie outside the queried window, so its debt is whole-scope"
        );
    }

    #[test]
    fn initial_delta_url_supports_contact_scope() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("team-folder".to_string()),
            ty: ObjectType::Contact,
        };
        let url = initial_delta_url(&account, &scope).expect("contact scope is supported");
        assert!(url.starts_with("/me/contactFolders/team-folder/contacts/delta?"));
    }

    #[test]
    fn initial_delta_url_rejects_account_scope() {
        let account = test_account();
        assert!(initial_delta_url(&account, &CursorScope::Account).is_err());
    }

    #[test]
    fn initial_delta_url_rejects_query_scope() {
        let account = test_account();
        let scope = CursorScope::Query(QueryId("q1".to_string()));
        assert!(initial_delta_url(&account, &scope).is_err());
    }

    #[test]
    fn initial_delta_url_rejects_bare_folder_scope() {
        let account = test_account();
        let scope = CursorScope::Folder(FolderId("inbox".to_string()));
        assert!(initial_delta_url(&account, &scope).is_err());
    }

    #[test]
    fn initial_delta_url_rejects_unsupported_object_type() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Mailbox,
        };
        assert!(initial_delta_url(&account, &scope).is_err());
    }

    #[test]
    fn scope_matches_payload_rejects_unrelated_object_types() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let other_scope = CursorScope::FolderType {
            folder: FolderId("calendar".to_string()),
            ty: ObjectType::CalendarEvent,
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&other_scope).expect("event scope maps"),
            &crate::origin::AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );

        assert!(!scope_matches_payload(&scope, &payload));
    }

    #[test]
    fn scope_matches_payload_rejects_calendar_events_for_different_folders() {
        use super::super::cursor::GraphCursorKind;

        let payload = GraphCursorPayload::new(
            GraphCursorKind::Events {
                calendar_id: "calendar-a".to_string(),
            },
            &crate::origin::AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        let scope = CursorScope::FolderType {
            folder: FolderId("calendar-b".to_string()),
            ty: ObjectType::CalendarEvent,
        };
        assert!(!scope_matches_payload(&scope, &payload));
    }

    #[tokio::test]
    async fn inventory_rejects_account_scope_with_fatal() {
        let account = test_account();
        let mut stream = inventory_stream(account, CursorScope::Account);
        let first = stream.next().await.expect("fatal event");
        assert!(matches!(
            first,
            bifrost_types::InventoryEvent::Terminated(_)
        ));
        assert!(stream.next().await.is_none(), "Terminated ends the walk");
    }

    #[tokio::test]
    async fn inventory_rejects_query_scope_with_fatal() {
        let account = test_account();
        let scope = CursorScope::Query(QueryId("q1".to_string()));
        let mut stream = inventory_stream(account, scope);
        let first = stream.next().await.expect("fatal event");
        assert!(matches!(
            first,
            bifrost_types::InventoryEvent::Terminated(_)
        ));
        assert!(stream.next().await.is_none(), "Terminated ends the walk");
    }

    #[tokio::test]
    async fn inventory_rejects_unsupported_folder_type_with_fatal() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Mailbox,
        };
        let mut stream = inventory_stream(account, scope);
        let first = stream.next().await.expect("fatal event");
        assert!(matches!(
            first,
            bifrost_types::InventoryEvent::Terminated(_)
        ));
    }

    #[test]
    fn membership_scope_uses_parent_folder_id() {
        let scope = CursorScope::FolderType {
            folder: FolderId("fallback".to_string()),
            ty: ObjectType::Email,
        };
        let value = json!({
            "id": "m1",
            "parentFolderId": "actual-parent"
        });
        assert_eq!(
            membership_from_value(&scope, &value),
            MembershipScope::Folder(FolderId("actual-parent".to_string()))
        );
    }

    #[test]
    fn membership_scope_foreign_encodes_for_foreign_scope() {
        // A foreign (shared) scope must emit the parentFolderId
        // foreign-encoded so it reconciles with discovery
        // (`Folder(encode_foreign(mailbox, native))`) and a foreign
        // native id colliding with a primary id cannot conflate into the
        // primary mailbox's membership set.
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkRoot"),
            ty: ObjectType::Email,
        };
        let value = json!({
            "id": "m1",
            "parentFolderId": "inbox"
        });
        assert_eq!(
            membership_from_value(&scope, &value),
            MembershipScope::Folder(super::super::foreign::encode_foreign(
                "shared@contoso.com",
                "inbox"
            ))
        );
    }

    #[test]
    fn membership_scope_primary_stays_native() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let value = json!({ "id": "m1", "parentFolderId": "inbox" });
        assert_eq!(
            membership_from_value(&scope, &value),
            MembershipScope::Folder(FolderId("inbox".to_string()))
        );
    }

    #[test]
    fn inventory_entry_id_encodes_foreign_scope_and_leaves_primary_bare() {
        // Foreign scope: the entry id carries the owning mailbox so later
        // hydration / blob reads route to `/users/{owner}`.
        let foreign_scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let value = json!({ "id": "AAMkmsg", "changeKey": "ck1" });
        let entry = inventory_entry_from_value(&foreign_scope, &value).expect("entry");
        assert_eq!(entry.id.0, "shared@contoso.com\u{1f}AAMkmsg");

        // Primary scope: the id stays bare. One encoding per logical item.
        let primary_scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let entry = inventory_entry_from_value(&primary_scope, &value).expect("entry");
        assert_eq!(entry.id.0, "AAMkmsg");
    }

    #[test]
    fn inventory_entry_thread_id_encodes_foreign_scope() {
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkfolder"),
            ty: ObjectType::Email,
        };
        let entry = inventory_entry_from_value(
            &scope,
            &json!({ "id": "AAMkmsg", "conversationId": "conversation-1" }),
        )
        .expect("entry");
        assert_eq!(
            entry.thread_id.expect("thread").0,
            "shared@contoso.com\u{1f}conversation-1"
        );
    }

    #[test]
    fn membership_falls_back_to_the_scope_folder_when_parent_is_absent() {
        // A delta `@removed` tombstone carries only `{id, @removed}`, so the
        // fallback is the only membership source for a deletion.
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        for value in [
            json!({ "id": "m1" }),
            json!({ "id": "m1", "parentFolderId": "" }),
            json!({ "id": "m1", "@removed": { "reason": "deleted" } }),
        ] {
            assert_eq!(
                membership_from_value(&scope, &value),
                MembershipScope::Folder(FolderId("inbox".to_string()))
            );
        }
    }

    #[test]
    fn foreign_scope_membership_uses_the_native_fallback_when_parent_is_absent() {
        let scope = CursorScope::FolderType {
            folder: super::super::foreign::encode_foreign("shared@contoso.com", "AAMkRoot"),
            ty: ObjectType::Email,
        };
        let tombstone = json!({ "id": "m1", "@removed": { "reason": "deleted" } });

        assert_eq!(
            membership_from_value(&scope, &tombstone),
            MembershipScope::Folder(super::super::foreign::encode_foreign(
                "shared@contoso.com",
                "AAMkRoot"
            ))
        );
    }

    #[tokio::test]
    async fn non_mail_sync_ids_match_typed_doors_and_leave_mail_cache_alone() {
        for ty in [ObjectType::CalendarEvent, ObjectType::Contact] {
            let client = GraphClient::new("token");
            let page = json!({
                "value": [{"id": "item", "@removed": {"reason": "deleted"}},
                    {"id": "item", "changeKey": "CK1"}],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta"
            });
            client.script_rest([
                ScriptedRestResponse::json(reqwest::StatusCode::OK, page.clone()),
                ScriptedRestResponse::json(reqwest::StatusCode::OK, page),
            ]);
            let account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
            account.etag_index.lock().insert(
                "item".into(),
                GraphETag::from_odata_annotation("mail-version"),
            );
            let scope = CursorScope::FolderType {
                folder: FolderId("collection".into()),
                ty,
            };
            let events: Vec<_> = inventory_stream(account.clone(), scope).collect().await;
            let batch = events
                .into_iter()
                .find_map(|event| match event {
                    bifrost_types::InventoryEvent::Batch(batch) => Some(batch),
                    _ => None,
                })
                .expect("inventory batch");
            let expected = if ty == ObjectType::Contact {
                "item"
            } else {
                "collection::item"
            };
            assert_eq!(batch.items[0].id.0, expected);
            assert!(batch.removed.is_empty());
            let bifrost_types::PageCheckpoint::Advance(Checkpoint::Change(cursor)) =
                batch.checkpoint
            else {
                panic!("checkpoint");
            };
            let payload =
                super::super::cursor::decode_cursor(&cursor).expect("inventory cursor decodes");
            assert!(
                !payload.inventory_in_progress(),
                "unexpected inventory cursor: {payload:?}"
            );
            assert!(
                super::super::inventory::scope_matches_payload(&cursor.scope, &payload),
                "cursor scope and payload differ: {payload:?}"
            );
            let changes: Vec<_> = super::super::changes::changes_stream(account.clone(), cursor)
                .collect()
                .await;
            let ids: Vec<_> = changes
                .iter()
                .filter_map(|event| match event {
                    SyncEvent::Batch(batch) => Some(&batch.items),
                    _ => None,
                })
                .flatten()
                .map(|change| match change {
                    bifrost_types::Change::ObjectChange(change) => change.id.clone(),
                    bifrost_types::Change::ScopeChange(change) => change.id.clone(),
                    _ => panic!("unexpected change"),
                })
                .collect();
            let event_summary: Vec<_> = changes
                .iter()
                .map(|event| match event {
                    SyncEvent::Batch(batch) => {
                        format!(
                            "batch(items={}, boundary={:?})",
                            batch.items.len(),
                            batch.page_boundary
                        )
                    }
                    SyncEvent::Terminated(error) => {
                        format!("terminated({error:?})")
                    }
                    other => format!("{other:?}"),
                })
                .collect();
            assert!(!ids.is_empty(), "changes stream events: {event_summary:?}");
            assert!(ids.iter().all(|id| id.0 == expected));
            assert_eq!(
                account.etag_index.lock().get("item").as_deref(),
                Some("mail-version")
            );
        }
    }

    #[tokio::test]
    async fn foreign_non_mail_scopes_have_no_typed_read_route() {
        for ty in [ObjectType::CalendarEvent, ObjectType::Contact] {
            let folder = super::super::foreign::encode_foreign("shared@example.com", "collection");
            let scope = CursorScope::FolderType {
                folder: folder.clone(),
                ty,
            };
            assert!(!sync_scope_readable(&scope));
            let client = GraphClient::new("token");
            client.script_rest([]);
            let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
            let events: Vec<_> = inventory_stream(account.clone(), scope.clone())
                .collect()
                .await;
            assert!(matches!(
                events.as_slice(),
                [bifrost_types::InventoryEvent::Terminated(_)]
            ));
            // Simulate a stored cursor from before shared non-mail admission
            // was unified; the current parser deliberately cannot mint it.
            let kind = match ty {
                ObjectType::Contact => super::super::cursor::GraphCursorKind::Contacts {
                    folder_id: folder.0,
                },
                _ => super::super::cursor::GraphCursorKind::Events {
                    calendar_id: folder.0,
                },
            };
            let payload = GraphCursorPayload::new(
                kind,
                &crate::origin::AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
                None,
            );
            let cursor = encode_cursor(scope, payload).expect("cursor");
            let events: Vec<_> = super::super::changes::changes_stream(account, cursor)
                .collect()
                .await;
            assert!(matches!(events.as_slice(), [SyncEvent::Terminated(_)]));
            assert!(client.take_rest_requests().is_empty());
        }
        assert_eq!(
            graph_etag(&json!({"changeKey": "CK1"})).as_deref(),
            Some("W/\"CK1\"")
        );
    }

    #[test]
    fn graph_etag_prefers_the_http_entity_tag() {
        assert_eq!(
            graph_etag(&json!({ "changeKey": "CK1", "@odata.etag": "W/\"E1\"" })).as_deref(),
            Some("W/\"E1\"")
        );
        assert_eq!(
            graph_etag(&json!({ "@odata.etag": "W/\"E1\"" })).as_deref(),
            Some("W/\"E1\"")
        );
        assert_eq!(graph_etag(&json!({ "id": "m1" })), None);
    }

    #[test]
    fn removed_tombstones_are_detected_and_keep_their_id() {
        let removed = json!({ "id": "m1", "@removed": { "reason": "deleted" } });
        use super::super::wire_item::{DeltaState, GraphItem};
        let item = GraphItem::decode(&removed);
        assert!(matches!(item.state, DeltaState::Removed));
        assert_eq!(item.id, Some("m1"));
        assert!(matches!(
            GraphItem::decode(&json!({ "id": "m1" })).state,
            DeltaState::Live
        ));
        assert_eq!(GraphItem::decode(&json!({ "@removed": {} })).id, None);
    }

    #[test]
    fn internet_message_id_falls_back_to_the_odata_property() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let value = json!({
            "id": "m1",
            "internetMessageId": "<fallback@example.test>"
        });
        let entry = inventory_entry_from_value(&scope, &value).expect("entry");
        assert_eq!(entry.message_id.as_deref(), Some("<fallback@example.test>"));

        // The header wins when both are present.
        let both = json!({
            "id": "m1",
            "internetMessageId": "<fallback@example.test>",
            "internetMessageHeaders": [
                { "name": "message-id", "value": "<header@example.test>" }
            ]
        });
        let entry = inventory_entry_from_value(&scope, &both).expect("entry");
        assert_eq!(entry.message_id.as_deref(), Some("<header@example.test>"));
    }

    #[test]
    fn missing_change_key_projects_server_version_unavailable() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let entry =
            inventory_entry_from_value(&scope, &json!({ "id": "m1" })).expect("entry expected");
        assert!(matches!(
            entry.fingerprint.server_version,
            ServerVersion::Unavailable
        ));
    }

    /// A value with no usable id yields no ENTRY - it cannot, there is nothing
    /// to key it by.
    ///
    /// What that must NOT mean is that the walk forgets it. The caller turns
    /// this `None` into a `Region` obligation so the delta link cannot advance
    /// past the value while claiming complete coverage; this test pins only the
    /// projection half. It previously read as `an_entry_without_an_id_is_dropped`
    /// and, together with the caller's silent `if let Some`, pinned the drop
    /// itself as correct behaviour.
    #[test]
    fn a_value_without_an_id_yields_no_entry() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        assert!(inventory_entry_from_value(&scope, &json!({ "changeKey": "CK1" })).is_none());
    }

    /// An id-less value poisons the page's coverage rather than vanishing.
    ///
    /// The old behaviour dropped it and advanced the delta link, which violates
    /// the checkpoint contract outright: nothing could name, retry, or later
    /// reconcile the skipped value, and the cursor moved past it for good.
    ///
    /// It is a `Region`, not an `Object`, and that is the honest classification:
    /// an absent id may mean one malformed value, a schema mismatch affecting
    /// many, or a truncated page, so claiming a single-object loss would assert
    /// knowledge the walk does not have.
    ///
    /// And it is a CHECKPOINT BARRIER, not a durable replay. The only token at
    /// page granularity is a continuation of this delta session, which dies
    /// when the walk takes its deltaLink - so recording it as repairable would
    /// create debt nothing can ever discharge. An earlier revision did exactly
    /// that, and this assertion is what stops it coming back.
    #[tokio::test]
    async fn an_id_less_value_becomes_a_barrier_region_obligation() {
        let client = GraphClient::new("token");
        client.script_rest([ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({
                "value": [
                    { "id": "m1", "changeKey": "CK1" },
                    { "changeKey": "CK2" },
                ],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?token=final"
            }),
        )]);
        let account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };

        let events: Vec<_> = inventory_stream(account, scope).collect().await;

        let batch = events
            .iter()
            .find_map(|event| match event {
                bifrost_types::InventoryEvent::Batch(batch) => Some(batch),
                _ => None,
            })
            .expect("the walk must deliver its barrier page");
        assert!(
            !batch.coverage.is_complete(),
            "an id-less value must not be reported as complete coverage"
        );
        let obligations = batch.coverage.obligations();
        let region = obligations
            .iter()
            .find_map(|obligation| match obligation {
                bifrost_types::InventoryObligation::Region { recovery, key, .. } => {
                    Some((recovery, key))
                }
                _ => None,
            })
            .unwrap_or_else(|| {
                panic!("an unidentifiable value is a region, not a named object: {obligations:?}")
            });
        assert!(
            region.0.is_barrier(),
            "a delta-session page link is not durable replay, so the cursor must not cross it"
        );
        assert!(
            batch.coverage.has_barrier(),
            "the report must surface the barrier so the engine can refuse the checkpoint"
        );
        // Identity is the page, not the failure class: a waiver keyed on
        // "this scope has id-less values" would accept every future one.
        let key = String::from_utf8_lossy(&region.1.0);
        assert!(
            key.contains("/messages/delta"),
            "the obligation key must name the specific page: {key}"
        );
    }

    #[tokio::test]
    async fn an_unusable_inventory_identity_reports_a_scoped_contract_violation() {
        for value in [
            json!({"changeKey": "ck"}),
            json!({"@removed": {}}),
            json!({"id": ""}),
            json!({"id": "", "@removed": {}}),
            json!({"id": "shared@example.com\u{1f}m1", "changeKey": "ck"}),
            json!({"id": "folder\u{1e}m1", "@removed": {}}),
            json!({"id": "m1", "parentFolderId": "shared@example.com\u{1f}inbox"}),
            json!({"id": "m1", "parentFolderId": "folder\u{1e}inbox", "@removed": {}}),
        ] {
            let client = GraphClient::new("token");
            client.script_rest([ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({
                    "value": [value],
                    "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?token=final"
                }),
            )]);
            let account = GraphAccount::new_for_tests(client, PushMode::GraphSubscriptions);
            let scope = CursorScope::FolderType {
                folder: FolderId("inbox".into()),
                ty: ObjectType::Email,
            };
            let events: Vec<_> = inventory_stream(account, scope.clone()).collect().await;
            let batch = events
                .iter()
                .find_map(|event| match event {
                    bifrost_types::InventoryEvent::Batch(batch) => Some(batch),
                    _ => None,
                })
                .expect("inventory barrier page");
            let error = batch
                .coverage
                .obligations()
                .iter()
                .find_map(|obligation| match obligation {
                    bifrost_types::InventoryObligation::Region { error, .. } => Some(error),
                    _ => None,
                })
                .expect("an unrouteable observation creates a region obligation");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation,
                ),
            );
            assert_eq!(error.scope(), Some(&ErrorScope::Cursor(scope)));
            assert!(batch.coverage.has_barrier());
        }
    }

    #[test]
    fn flags_hash_is_stable_under_category_order_and_case() {
        let a = json!({ "isRead": true, "categories": ["Blue", "Red"] });
        let b = json!({ "isRead": true, "categories": ["red", "BLUE"] });
        assert_eq!(flags_hash(&a), flags_hash(&b));
    }

    #[test]
    fn flags_hash_moves_when_any_tracked_flag_moves() {
        let base = json!({ "isRead": true, "flag": { "flagStatus": "notFlagged" } });
        let read_cleared = json!({ "isRead": false, "flag": { "flagStatus": "notFlagged" } });
        let flagged = json!({ "isRead": true, "flag": { "flagStatus": "flagged" } });
        let categorized = json!({ "isRead": true, "flag": { "flagStatus": "notFlagged" }, "categories": ["Work"] });

        let base_hash = flags_hash(&base);
        assert_ne!(base_hash, flags_hash(&read_cleared));
        assert_ne!(base_hash, flags_hash(&flagged));
        assert_ne!(base_hash, flags_hash(&categorized));
    }

    #[test]
    fn flags_hash_ignores_untracked_fields() {
        // Subject / body churn must not look like a flag change, or every
        // edit would re-hydrate the message.
        let a = json!({ "isRead": true, "subject": "one" });
        let b = json!({ "isRead": true, "subject": "two" });
        assert_eq!(flags_hash(&a), flags_hash(&b));
    }

    #[test]
    fn the_message_inventory_select_is_narrow_and_carries_every_field_it_reads() {
        let account = test_account();
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let url = initial_delta_url(&account, &scope).expect("email scope is supported");
        // `parentFolderId` drives membership, `isRead`/`categories`/`flag`
        // drive the flags hash, `conversationId` the thread id, and
        // `internetMessageHeaders` the threading headers. Losing any of
        // them degrades sync silently rather than failing.
        for field in [
            "parentFolderId",
            "isRead",
            "categories",
            "flag",
            "conversationId",
            "internetMessageHeaders",
            "internetMessageId",
        ] {
            assert!(url.contains(field), "{field} missing from {url}");
        }
        for unused in ["body", "bodyPreview", "uniqueBody", "toRecipients"] {
            assert!(
                !url.contains(unused),
                "{unused} unnecessarily selected: {url}"
            );
        }
        assert!(url.contains("$top=50"));
        // `changeKey` is the documented concurrency token. The OData etag
        // remains a useful fallback, but inventory must request it directly.
        assert!(url.contains("changeKey"), "{url}");
    }

    #[test]
    fn initial_delta_url_percent_encodes_opaque_folder_ids() {
        let account = test_account();
        // Graph mail-folder ids are URL-safe base64 but can carry `=`
        // padding, which must not leak into the path unencoded.
        let scope = CursorScope::FolderType {
            folder: FolderId("AAMkAGI2/x=".to_string()),
            ty: ObjectType::Email,
        };
        let url = initial_delta_url(&account, &scope).expect("email scope is supported");
        assert!(!url.contains("AAMkAGI2/x="), "unencoded id in {url}");
        assert!(url.starts_with("/me/mailFolders/"));
    }

    #[test]
    fn inventory_entry_omits_graph_message_size() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let value = json!({
            "id": "m1",
            "changeKey": "ck1",
            "conversationId": "thread1",
            "internetMessageHeaders": [
                { "name": "Message-ID", "value": "<m1@example.test>" },
                { "name": "References", "value": "<a> <b>" },
                { "name": "In-Reply-To", "value": "<b>" }
            ],
            "isRead": true,
            "categories": ["Blue"]
        });

        let entry = inventory_entry_from_value(&scope, &value).expect("entry expected");
        assert!(entry.fingerprint.size.is_none());
        assert_eq!(entry.message_id.as_deref(), Some("<m1@example.test>"));
        assert_eq!(entry.references.len(), 2);
        assert!(matches!(
            entry.fingerprint.server_version,
            ServerVersion::ETag(_)
        ));
    }
}
