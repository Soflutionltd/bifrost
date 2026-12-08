//! Read-only public calendar routing and bounded expanded-view continuation.
use super::*;
use crate::account::foreign;
use crate::ews::{self, contacts::Node};
use bifrost_types::{ErrorScope, FolderId};
use futures::{StreamExt, stream};
use jiff::civil;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

// Local EWS GetItem request bound, independent of Graph JSON batching.
const HYDRATE_CHUNK: usize = 20;
const HYDRATE_CONCURRENCY: usize = 4;

const CAP: u32 = 250;
/// Cumulative FindItem requests one range or search continuation may issue.
/// It bounds a runaway walk (a split storm, an offset that keeps moving), not
/// the walk's total cost: hydration is linear in what is walked, since a
/// range hydrates each seen id once (at most `MAX_IDS`, two GetItems each)
/// and a search hydrates each FindItem row once, in whole chunks under
/// `SEARCH_CALL_REQUESTS`. Counting GetItems here would end a healthy
/// small-page walk of a large calendar part way.
const MAX_FIND_REQUESTS: u32 = 10_000;
const MAX_IDS: usize = 100_000;
/// Logical EWS requests (FindItem pages and hydration GetItems; transport
/// retries not counted) one search call may issue before it returns what it
/// has, possibly an empty non-final page, with a continuation. Without it a
/// search whose candidates the local matcher rejects would walk the whole
/// folder inside one call.
const SEARCH_CALL_REQUESTS: usize = 16;

pub(super) async fn calendars(account: &GraphAccount) -> Vec<Calendar> {
    let discovery = account.public_folders.snapshot().await;
    let routing = &discovery.routing;
    let meta = &discovery.metadata;
    let mut result: Vec<_> = meta
        .iter()
        .filter(|(id, meta)| {
            routing.contains_key(*id)
                && meta.effective_rights.read
                && ews::EwsItemKind::from_folder_class(meta.folder_class.as_deref().unwrap_or(""))
                    == ews::EwsItemKind::Calendar
        })
        .map(|(id, meta)| Calendar {
            id: foreign::public_calendar(&id.0),
            native_id: id.0.clone(),
            name: meta.display_name.clone(),
            color: None,
            provenance: CalendarProvenance {
                provider: ProtocolKind::Graph,
                native: id.0.clone(),
                calendar_native: None,
            },
            is_default: false,
            can_create_events: false,
            can_update_events: false,
            can_delete_events: false,
        })
        .collect();
    result.sort_by(|a, b| a.id.0.cmp(&b.id.0));
    result
}

pub(super) fn reject_calendar(id: &CalendarId, op: AccountOperation) -> Result<(), AccountError> {
    if foreign::parse_public_calendar(&id.0).is_some() {
        return Err(graph_error::unsupported_account_error(op));
    }
    Ok(())
}
pub(super) fn reject_event(id: &EventId, op: AccountOperation) -> Result<(), AccountError> {
    if foreign::parse_public_calendar(&id.0).is_some() {
        return Err(graph_error::unsupported_account_error(op));
    }
    Ok(())
}
async fn routing(
    account: &GraphAccount,
    folder: &str,
    op: AccountOperation,
) -> Result<ews::EwsHeaders, AccountError> {
    account
        .public_folders
        .public_folder_routing(&FolderId(folder.into()))
        .await
        .map(|r| r.headers())
        .ok_or_else(|| {
            account
                .public_folders
                .missing_public_collection_route_error(
                    op,
                    &FolderId(folder.into()),
                    ErrorScope::Calendar {
                        id: foreign::public_calendar(folder),
                    },
                    bifrost_types::ResourceKind::Calendar,
                    &foreign::public_calendar(folder).0,
                )
        })
}
fn context(op: AccountOperation, folder: &str) -> GraphErrorContext {
    GraphErrorContext::ews(op).with_scope(ErrorScope::Calendar {
        id: foreign::public_calendar(folder),
    })
}
fn limit(folder: &str) -> AccountError {
    graph_error::into_account_error(
        crate::error::GraphError::LimitExceeded {
            message: "public CalendarView density or continuation budget exceeded".into(),
        },
        context(AccountOperation::EventsInRange, folder),
    )
}
fn malformed(message: &str) -> ews::EwsError {
    ews::EwsError::MalformedXml(bifrost_types::DiagnosticText::support_only(
        message.to_string(),
    ))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    public_calendar_v1: String,
    start: String,
    end: String,
    start_zone: Option<String>,
    end_zone: Option<String>,
    // Integer 100ns ticks preserve Exchange date-time precision. Both children
    // include the split boundary; stable instance ids deduplicate overlap.
    windows: Vec<(i64, i64)>,
    /// The query's bounds in ticks. Two passes of a fall-back hour share a
    /// wall clock and zone, so the spelled bounds alone cannot tell a cursor
    /// begun on one from a query on the other. They are also what binds the
    /// viewer zone: a floating or date bound planned on another viewer's
    /// clock lands on other ticks, so a reused cursor restarts paging.
    /// Required: a cursor without them could not be checked, and a stale
    /// cursor restarting is the accepted cost.
    bounds: (i64, i64),
    seen: BTreeSet<String>,
    ready: Vec<String>,
    requests: u32,
}
/// A window instant (`graph_range_window`: a floating or date bound on the
/// viewer's clock, a zoned one in its own zone) in CalendarView ticks.
fn ticks(instant: jiff::Timestamp, op: AccountOperation) -> Result<i64, AccountError> {
    let nanos = instant.as_nanosecond();
    if nanos % 100 != 0 {
        return Err(graph_error::invalid_argument_account_error(
            op,
            "range",
            "CalendarView boundaries need 100ns precision",
        ));
    }
    i64::try_from(nanos / 100)
        .map_err(|_| graph_error::invalid_account_error(op, "CalendarView boundary out of range"))
}
fn stamp(ticks: i64) -> Result<String, ews::EwsError> {
    jiff::Timestamp::from_nanosecond(i128::from(ticks) * 100)
        .map(|t| t.to_string())
        .map_err(|_| malformed("invalid CalendarView cursor boundary"))
}

pub(super) async fn range(
    account: &GraphAccount,
    folder: &str,
    query: &EventRange,
    window: &bifrost_types::calendar::RangeWindow,
) -> Result<Page<CalendarEvent>, AccountError> {
    let op = AccountOperation::EventsInRange;
    let map = |e| graph_error::ews_error_to_account_error(e, context(op, folder));
    let start = ticks(window.start(), op)?;
    let end = ticks(window.end(), op)?;
    if start >= end {
        return Err(graph_error::invalid_argument_account_error(
            op,
            "range",
            "CalendarView end must follow start",
        ));
    }
    let mut pos = if let Some(bytes) = &query.page_cursor {
        let p: Position = crate::paging::decode_cursor(bytes, &account.public_page_owner, op)
            .map_err(|_| {
                AccountError::invalid_page_cursor(
                    op,
                    bifrost_types::Protocol::Graph,
                    "invalid public CalendarView cursor",
                )
            })?;
        if p.public_calendar_v1 != folder
            || p.start != query.start.value()
            || p.end != query.end.value()
            || p.start_zone.as_deref() != query.start.timezone()
            || p.end_zone.as_deref() != query.end.timezone()
            || p.bounds != (start, end)
            || (p.windows.is_empty() && p.ready.is_empty())
            || p.windows
                .iter()
                .any(|(a, b)| *a < start || *b > end || a >= b)
        {
            return Err(AccountError::invalid_page_cursor(
                op,
                bifrost_types::Protocol::Graph,
                "public CalendarView cursor belongs to another query or has invalid windows",
            ));
        }
        p
    } else {
        Position {
            public_calendar_v1: folder.into(),
            start: query.start.value().to_owned(),
            end: query.end.value().to_owned(),
            start_zone: query.start.timezone().map(str::to_owned),
            end_zone: query.end.timezone().map(str::to_owned),
            windows: vec![(start, end)],
            bounds: (start, end),
            seen: BTreeSet::new(),
            ready: Vec::new(),
            requests: 0,
        }
    };
    let headers = routing(account, folder, op).await?;
    let client = super::super::public_folder::ews_client(account).map_err(map)?;
    let cap = CAP;
    let page_limit = query.limit.unwrap_or(CAP).clamp(1, CAP) as usize;
    while pos.ready.is_empty() {
        let Some((a, b)) = pos.windows.pop() else {
            break;
        };
        if pos.requests >= MAX_FIND_REQUESTS || pos.seen.len() > MAX_IDS {
            return Err(limit(folder));
        }
        pos.requests += 1;
        let xml = client
            .execute(
                &ews::calendar::find_body(
                    folder,
                    &stamp(a).map_err(map)?,
                    &stamp(b).map_err(map)?,
                    cap,
                ),
                &headers,
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await
            .map_err(map)?;
        let page = ews::parse_find_items_response(&xml).map_err(map)?;
        let nodes = ews::contacts::contact_nodes(&xml).map_err(map)?;
        // A full cap is conservatively split even if the server claims final.
        if !page.includes_last || nodes.len() >= cap as usize {
            if b - a <= 1 {
                return Err(limit(folder));
            }
            let mid = a + (b - a) / 2;
            pos.windows.push((mid, b));
            pos.windows.push((a, mid));
            continue;
        }
        for node in nodes {
            if !is_calendar(&node) {
                return Err(graph_error::unsupported_item_error(
                    op,
                    ErrorScope::Calendar {
                        id: foreign::public_calendar(folder),
                    },
                ));
            }
            let native = node
                .child("ItemId")
                .and_then(|n| n.id.as_deref())
                .ok_or_else(|| map(malformed("calendar item missing id")))?;
            if node.value("CalendarItemType").as_deref() == Some("RecurringMaster") {
                return Err(graph_error::into_account_error(
                    crate::error::GraphError::ContractViolation {
                        message: "CalendarView returned an unexpanded master".into(),
                    },
                    context(op, folder),
                ));
            }
            if pos.seen.insert(native.to_string()) {
                pos.ready.push(native.to_string());
            }
        }
        if pos.seen.len() > MAX_IDS {
            return Err(limit(folder));
        }
        break;
    }
    let ready = pos
        .ready
        .drain(..page_limit.min(pos.ready.len()))
        .collect::<Vec<_>>();
    let (items, failed_ids) = hydrate(account, folder, &ready, op, MasterLookup::Instances).await?;
    let next_cursor = if pos.windows.is_empty() && pos.ready.is_empty() {
        None
    } else {
        Some(crate::paging::encode_cursor(
            &account.public_page_owner,
            op,
            &pos,
        ))
    };
    Ok(Page {
        truncated: false,
        items,
        next_cursor,
        estimated_total: None,
        failed_ids,
        skipped_scopes: Vec::new(),
    })
}

pub(super) async fn get(
    account: &GraphAccount,
    folder: &str,
    item: &str,
) -> Result<CalendarEvent, AccountError> {
    let op = AccountOperation::EventGet;
    let scope = ErrorScope::Event {
        id: foreign::public_event(folder, item),
    };
    let map = |e| {
        graph_error::ews_error_to_account_error(
            e,
            GraphErrorContext::ews(op).with_scope(scope.clone()),
        )
    };
    let headers = routing(account, folder, op).await?;
    let client = super::super::public_folder::ews_client(account).map_err(map)?;
    let xml = client
        .execute(
            &ews::calendar::get_body(item),
            &headers,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(map)?;
    let nodes = ews::contacts::contact_nodes(&xml).map_err(map)?;
    if nodes.len() != 1 {
        return Err(map(malformed("GetItem must return exactly one item")));
    }
    // Same race as `hydrate`: the master is a second read, not a snapshot.
    let basis = if keyable_instance(&nodes[0], item) {
        let legs = client
            .get_recurring_masters(&[item.to_string()], &headers)
            .await
            .map_err(map)?;
        let leg = legs
            .into_iter()
            .next()
            .ok_or_else(|| map(malformed("master lookup returned no response")))?;
        series_basis(leg).map_err(map)?
    } else {
        None
    };
    materialize(folder, item, &nodes[0], basis.as_ref(), op)
}

/// The series clock an instance is keyed on: its recurring master's
/// `StartTimeZone`, and the master's all-day mode for the key's type.
///
/// An exception moved to another zone carries that zone as its own
/// `StartTimeZone`, and an occurrence's own zone is not documented to be its
/// master's, so neither row's zone is trusted for the key: the master is read
/// through `RecurringMasterItemId`. Its `StartTimeZone` is also the clock this
/// lane projects a master's start on (search and direct get), so the key and
/// the `DTSTART` a consumer expands agree by construction.
struct SeriesBasis {
    name: String,
    zone: jiff::tz::TimeZone,
    all_day: bool,
}

/// One master-lookup response message. `Err` fails the read as a request
/// failure, so the caller's cursor stays replayable: a throttle, an
/// unavailable mailbox or a lost credential must not permanently cost an
/// instance its key. `Ok(None)` is a series that cannot be read or does not
/// say its clock (the master is gone or denied to this caller, or answered
/// without a resolvable zone or all-day mode): the instance is still
/// delivered, keyless and `incomplete`, because an Outlook user expects the
/// meeting on the calendar even when its series link is lost, and nothing is
/// guessed.
fn series_basis(leg: Result<Node, ews::EwsError>) -> Result<Option<SeriesBasis>, ews::EwsError> {
    let node = match leg {
        Ok(node) => node,
        Err(ews::EwsError::SoapFault {
            code: ews::SoapFaultCode::ErrorItemNotFound | ews::SoapFaultCode::ErrorAccessDenied,
            ..
        }) => {
            tracing::warn!("recurring master unreadable; occurrence key left absent");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let basis = (is_calendar(&node)
        && node.value("CalendarItemType").as_deref() == Some("RecurringMaster"))
    .then(|| {
        let (name, zone) = node
            .child("StartTimeZone")
            .and_then(|n| n.id.as_deref())
            .and_then(series_zone_named)?;
        Some(SeriesBasis {
            name,
            zone,
            all_day: all_day_flag(&node)?,
        })
    })
    .flatten();
    if basis.is_none() {
        tracing::warn!(
            "recurring master names no resolvable series clock; occurrence key left absent"
        );
    }
    Ok(basis)
}

/// `xs:boolean`, both spellings; `None` when absent or malformed.
fn all_day_flag(node: &Node) -> Option<bool> {
    match node.value("IsAllDayEvent").as_deref() {
        Some("true" | "1") => Some(true),
        Some("false" | "0") => Some(false),
        _ => None,
    }
}

fn is_instance(node: &Node) -> bool {
    matches!(
        node.value("CalendarItemType").as_deref(),
        Some("Occurrence" | "Exception")
    )
}

/// `original` (an instant) as the occurrence key on the series clock: the
/// date there for an all-day series, the wall clock otherwise (`None` on the
/// second pass of a fall-back hour, which has no key of its own).
fn instance_key(at: jiff::Timestamp, basis: &SeriesBasis) -> Option<OccurrenceKey> {
    if basis.all_day {
        Some(OccurrenceKey::Date(basis.zone.to_datetime(at).date()))
    } else {
        SeriesClock::named(basis.name.as_str(), Some(basis.zone.clone()))
            .key_of_instant(at)
            .map(OccurrenceKey::DateTime)
    }
}

fn materialize(
    folder: &str,
    item: &str,
    node: &Node,
    basis: Option<&SeriesBasis>,
    op: AccountOperation,
) -> Result<CalendarEvent, AccountError> {
    let scope = ErrorScope::Event {
        id: foreign::public_event(folder, item),
    };
    if node.child("ItemId").and_then(|n| n.id.as_deref()) != Some(item) {
        return Err(graph_error::into_account_error(
            crate::error::GraphError::ContractViolation {
                message: "public calendar GetItem returned a different identity".into(),
            },
            GraphErrorContext::ews(op).with_scope(scope),
        ));
    }
    if !is_calendar(node) {
        return Err(graph_error::unsupported_item_error(op, scope));
    }
    project(folder, node, basis).map_err(|e| {
        graph_error::ews_error_to_account_error(e, GraphErrorContext::ews(op).with_scope(scope))
    })
}

/// Whether hydration reads the recurring master of each instance row.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MasterLookup {
    /// The range door: CalendarView expands occurrences and exceptions, and
    /// each is keyed on its master's clock.
    Instances,
    /// The search door: indexed FindItem lists stored singles and recurring
    /// masters only, so no master is read. An instance row that turns up
    /// anyway is delivered keyless and `incomplete`, and every chunk costs
    /// exactly one GetItem, which the per-call search allowance relies on.
    Never,
}

/// A row whose master is worth reading: the requested calendar item, an
/// occurrence or exception, with an `OriginalStart` instant to key. Anything
/// else is decided by its own row (an identity or kind failure is that row's
/// failure, a missing or unreadable original start is a keyless instance), so
/// a throttled lookup the row cannot use never fails the read.
fn keyable_instance(node: &Node, id: &str) -> bool {
    node.child("ItemId").and_then(|n| n.id.as_deref()) == Some(id)
        && is_calendar(node)
        && is_instance(node)
        && original_start(node).is_some()
}

/// The instance's `OriginalStart` instant, when present and readable.
fn original_start(node: &Node) -> Option<jiff::Timestamp> {
    node.value("OriginalStart")?.parse().ok()
}

/// Request failures leave the caller's saved cursor replayable. A response
/// message belongs to one id, so its failure is consumed along with that id.
///
/// The master is read with a second GetItem after the instance, and EWS has
/// no snapshot across two items: a series edited between the two reads can
/// key one returned instance on a clock the series no longer has (or no
/// longer had). This is accepted. The view is live and stateless, so the
/// next read derives the key again, and the only detection on offer (an
/// occurrence's `ChangeKey` matching its master's, which Microsoft documents
/// for plain occurrences but not exceptions) is unverified against a live
/// server; a retry built on it would, if wrong, cost every instance its key.
async fn hydrate(
    account: &GraphAccount,
    folder: &str,
    ids: &[String],
    op: AccountOperation,
    lookup: MasterLookup,
) -> Result<(Vec<CalendarEvent>, Vec<String>), AccountError> {
    let headers = routing(account, folder, op).await?;
    let client = super::super::public_folder::ews_client(account)
        .map_err(|e| graph_error::ews_error_to_account_error(e, context(op, folder)))?;
    let client = std::sync::Arc::new(client);
    let chunks = ids
        .chunks(HYDRATE_CHUNK)
        .map(<[String]>::to_vec)
        .collect::<Vec<_>>();
    let mut pending = stream::iter(chunks)
        .map(move |chunk| {
            let client = std::sync::Arc::clone(&client);
            let headers = headers.clone();
            // Both reads run inside the chunk's future, so the master lookup
            // shares the HYDRATE_CONCURRENCY in-flight bound.
            async move {
                let rows = client.get_calendar_items(&chunk, &headers).await?;
                let instances = chunk
                    .iter()
                    .zip(&rows)
                    .filter(|(id, row)| {
                        lookup == MasterLookup::Instances
                            && row.as_ref().is_ok_and(|node| keyable_instance(node, id))
                    })
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>();
                let mut bases = std::collections::HashMap::new();
                if !instances.is_empty() {
                    let legs = client.get_recurring_masters(&instances, &headers).await?;
                    for (id, leg) in instances.into_iter().zip(legs) {
                        bases.insert(id, series_basis(leg)?);
                    }
                }
                Ok::<_, ews::EwsError>((chunk, rows, bases))
            }
        })
        .buffered(HYDRATE_CONCURRENCY);
    let mut items = Vec::new();
    let mut failed = Vec::new();
    while let Some(response) = pending.next().await {
        let (chunk, rows, bases) = response
            .map_err(|e| graph_error::ews_error_to_account_error(e, context(op, folder)))?;
        for (native, row) in chunk.iter().zip(rows) {
            let basis = bases.get(native).and_then(Option::as_ref);
            let result = row
                .map_err(|e| {
                    graph_error::ews_error_to_account_error(
                        e,
                        GraphErrorContext::ews(op).with_scope(ErrorScope::Event {
                            id: foreign::public_event(folder, native),
                        }),
                    )
                })
                .and_then(|node| materialize(folder, native, &node, basis, op));
            match result {
                Ok(item) => items.push(item),
                Err(error) => {
                    tracing::warn!(
                        message_key = error.message_key(),
                        "public calendar item hydration failed"
                    );
                    failed.push(native.clone());
                }
            }
        }
    }
    Ok((items, failed))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchPosition {
    public_event_search_v1: String,
    query: String,
    include_cancelled: bool,
    offset: u32,
    next_offset: Option<u32>,
    ready: Vec<String>,
    requests: u32,
}

pub(super) async fn search(
    account: &GraphAccount,
    folder: &str,
    request: &EventSearchRequest,
) -> Result<Page<CalendarEvent>, AccountError> {
    let op = AccountOperation::EventSearch;
    let map = |e| graph_error::ews_error_to_account_error(e, context(op, folder));
    let mut pos = if let Some(bytes) = &request.page_cursor {
        let pos: SearchPosition =
            crate::paging::decode_cursor(bytes, &account.public_page_owner, op).map_err(|_| {
                AccountError::invalid_page_cursor(
                    op,
                    bifrost_types::Protocol::Graph,
                    "invalid public event search cursor",
                )
            })?;
        if pos.public_event_search_v1 != folder
            || pos.query != request.query
            || pos.include_cancelled != request.include_cancelled
        {
            return Err(AccountError::invalid_page_cursor(
                op,
                bifrost_types::Protocol::Graph,
                "public event search cursor belongs to another query",
            ));
        }
        pos
    } else {
        SearchPosition {
            public_event_search_v1: folder.into(),
            query: request.query.clone(),
            include_cancelled: request.include_cancelled,
            offset: 0,
            next_offset: Some(0),
            ready: Vec::new(),
            requests: 0,
        }
    };
    let headers = routing(account, folder, op).await?;
    let client = super::super::public_folder::ews_client(account).map_err(map)?;
    // Zero limit: the empty terminal page after the local checks (cursor,
    // routing snapshot) and before any EWS request, as on every search
    // surface (reference/types/mail.md, "Zero-limit search").
    if request.limit == Some(0) {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let limit = request.limit.unwrap_or(CAP).min(CAP) as usize;
    let needle = request.query.to_ascii_lowercase();
    let mut items = Vec::new();
    let mut failed_ids = Vec::new();
    // Checked before an offset is taken or a ready id drained, so yielding
    // never drops work the cursor still owes; a fresh call always has budget
    // for one request, so every non-final call consumes a FindItem page or at
    // least one ready row.
    let mut spent = 0usize;
    while items.len() < limit && spent < SEARCH_CALL_REQUESTS {
        if pos.ready.is_empty() {
            let Some(offset) = pos.next_offset.take() else {
                break;
            };
            if pos.requests >= MAX_FIND_REQUESTS {
                return Err(graph_error::into_account_error(
                    crate::error::GraphError::LimitExceeded {
                        message: "public event search page budget exceeded".into(),
                    },
                    context(op, folder),
                ));
            }
            pos.requests += 1;
            spent += 1;
            pos.offset = offset;
            let xml = client
                .execute(
                    &ews::calendar::search_body(folder, offset, &request.query),
                    &headers,
                    bifrost_net::ReplayPolicy::Idempotent,
                )
                .await
                .map_err(map)?;
            let page = ews::parse_find_items_response(&xml).map_err(map)?;
            if !page.includes_last {
                pos.next_offset = Some(page.next_offset.filter(|next| *next > offset).ok_or_else(
                    || {
                        graph_error::into_account_error(
                            crate::error::GraphError::ContractViolation {
                                message: "public event search did not advance indexed offset"
                                    .into(),
                            },
                            context(op, folder),
                        )
                    },
                )?);
            }
            for node in ews::contacts::contact_nodes(&xml).map_err(map)? {
                let id = node
                    .child("ItemId")
                    .and_then(|n| n.id.clone())
                    .ok_or_else(|| map(malformed("search item has no id")))?;
                pos.ready.push(id);
            }
            // The allowance is checked again before hydrating.
            continue;
        }
        // Whole chunks sized to the slots still open: a small limit still
        // reads twenty candidates per GetItem when matches are sparse, and a
        // dense search re-reads at most one chunk's overflow.
        let chunks = (limit - items.len())
            .div_ceil(HYDRATE_CHUNK)
            .min(HYDRATE_CONCURRENCY)
            .min(SEARCH_CALL_REQUESTS - spent);
        let count = (chunks * HYDRATE_CHUNK).min(pos.ready.len());
        let ids = pos.ready.drain(..count).collect::<Vec<_>>();
        spent += count.div_ceil(HYDRATE_CHUNK);
        let (hydrated, failures) = hydrate(account, folder, &ids, op, MasterLookup::Never).await?;
        failed_ids.extend(failures);
        // Matches past the limit go back to the front of the ready list in
        // their order, to be read again next call: never lost, never doubled.
        // Hydration keeps successful rows in request order and verifies each
        // one's id, so the overflow is exactly those ids.
        let mut overflow = Vec::new();
        for event in hydrated {
            if !((request.include_cancelled || event.status != EventStatus::Cancelled)
                && event_matches(&event, &needle))
            {
                continue;
            }
            if items.len() < limit {
                items.push(event);
            } else {
                overflow.push(event.native_id);
            }
        }
        pos.ready.splice(0..0, overflow);
    }
    let next_cursor = if pos.ready.is_empty() && pos.next_offset.is_none() {
        None
    } else {
        Some(crate::paging::encode_cursor(
            &account.public_page_owner,
            op,
            &pos,
        ))
    };
    Ok(Page {
        truncated: false,
        items,
        failed_ids,
        next_cursor,
        estimated_total: None,
        skipped_scopes: Vec::new(),
    })
}

fn is_calendar(node: &Node) -> bool {
    node.name == "CalendarItem"
        && node
            .value("ItemClass")
            .is_some_and(|class| ews::is_subclass(&class, "IPM.Appointment"))
}
fn response(value: Option<String>) -> RsvpStatus {
    match value.as_deref() {
        Some("Accept") => RsvpStatus::Accepted,
        Some("Decline") => RsvpStatus::Declined,
        Some("Tentative") => RsvpStatus::Tentative,
        Some("NoResponseReceived") => RsvpStatus::NeedsAction,
        _ => RsvpStatus::Unknown,
    }
}

fn calendar_mailbox_address(mailbox: &Node) -> Option<CalendarAddress> {
    let address = mailbox.value("EmailAddress")?;
    let routing = mailbox.value("RoutingType");
    let routing = routing.as_deref().unwrap_or("SMTP");
    if routing.eq_ignore_ascii_case("SMTP") {
        return Some(CalendarAddress::Email(address));
    }
    if bifrost_types::calendar::is_scheduling_uri(&address) {
        return Some(CalendarAddress::Uri(address));
    }

    // Outlook users expect to see Exchange-only organizers and attendees.
    // Keep a typed identity even when EWS supplies only
    // a routing type and an opaque address such as a legacy DN.
    let scheme = if routing.eq_ignore_ascii_case("EX") {
        "x500".to_string()
    } else {
        routing.to_ascii_lowercase()
    };
    let uri = format!(
        "{scheme}:{}",
        bifrost_net::url::encode_query_value(&address)
    );
    bifrost_types::calendar::is_scheduling_uri(&uri).then_some(CalendarAddress::Uri(uri))
}

/// The series an EWS `Recurrence` describes, read the way the REST lane reads
/// Graph's `patternedRecurrence`: a part that cannot be read is left out and
/// the recurrence marked `incomplete`, never a failed row. An Outlook user
/// expects a meeting the server holds as recurring on the calendar, as a
/// series, however oddly the server spells it. A pattern element this crate
/// does not know (or none at all), and a master that omits its `Recurrence`,
/// read as a series with no rule; a missing or unknown range element leaves
/// the end unknown and the rule inexact.
fn recurrence_rule(node: &Node) -> Result<Option<SeriesProjection>, ews::EwsError> {
    let Some(rule) = node.child("Recurrence") else {
        if node.value("CalendarItemType").as_deref() == Some("RecurringMaster") {
            tracing::warn!("EWS recurring master omitted Recurrence; delivered with no rule");
            return Ok(Some(SeriesProjection::Unreadable));
        }
        return Ok(None);
    };
    let Some(pattern) = rule.children.first() else {
        tracing::warn!("EWS Recurrence is empty; delivered with no rule");
        return Ok(Some(SeriesProjection::Unreadable));
    };
    let kind = match pattern.name.as_str() {
        "DailyRecurrence" => "daily",
        "WeeklyRecurrence" => "weekly",
        "AbsoluteMonthlyRecurrence" => "absoluteMonthly",
        "RelativeMonthlyRecurrence" => "relativeMonthly",
        "AbsoluteYearlyRecurrence" => "absoluteYearly",
        "RelativeYearlyRecurrence" => "relativeYearly",
        other => {
            tracing::warn!(
                pattern = other,
                "unknown EWS recurrence pattern; delivered with no rule"
            );
            return Ok(Some(SeriesProjection::Unreadable));
        }
    };
    let days = pattern.value("DaysOfWeek").map(|days| {
        days.split_whitespace()
            .flat_map(|day| match day {
                "Day" => vec![
                    "sunday",
                    "monday",
                    "tuesday",
                    "wednesday",
                    "thursday",
                    "friday",
                    "saturday",
                ],
                "Weekday" => vec!["monday", "tuesday", "wednesday", "thursday", "friday"],
                "WeekendDay" => vec!["sunday", "saturday"],
                _ => vec![day],
            })
            .map(str::to_ascii_lowercase)
            .collect::<Vec<_>>()
    });
    let month = pattern.value("Month").and_then(|month| {
        [
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ]
        .iter()
        .position(|name| *name == month)
        .map(|n| n + 1)
    });
    let range = rule.children.get(1);
    // An unknown range element is sent as a range with no kind, which the
    // projection reads as an unknown end, like a missing range.
    let range_kind = range.and_then(|range| match range.name.as_str() {
        "NoEndRecurrence" => Some("noEnd"),
        "NumberedRecurrence" => Some("numbered"),
        "EndDateRecurrence" => Some("endDate"),
        _ => None,
    });
    let number = |node: &Node, field: &str| node.value(field).and_then(|n| n.parse::<u32>().ok());
    // EWS yearly patterns have no Interval element: they recur every year.
    // Elsewhere a missing or unreadable interval stays absent, and the
    // projection marks the rule incomplete.
    let interval = match kind {
        "absoluteYearly" | "relativeYearly" => Some(1),
        _ => number(pattern, "Interval"),
    };
    let wire: GraphRecurrence = serde_json::from_value(json!({
        "pattern": { "type": kind, "interval": interval, "month": month,
            "dayOfMonth": number(pattern,"DayOfMonth"), "daysOfWeek": days,
            "firstDayOfWeek": pattern.value("FirstDayOfWeek").map(|d|d.to_ascii_lowercase()),
            "index": pattern.value("DayOfWeekIndex").map(|d|d.to_ascii_lowercase()) },
        "range": range.map(|range| json!({ "type": range_kind, "startDate": range.value("StartDate"), "endDate": range.value("EndDate"), "numberOfOccurrences": number(range,"NumberOfOccurrences") }))
    })).map_err(|_|malformed("invalid calendar recurrence"))?;
    Ok(Some(project_graph_rule(&wire)))
}

fn project(
    folder: &str,
    node: &Node,
    basis: Option<&SeriesBasis>,
) -> Result<CalendarEvent, ews::EwsError> {
    if !is_calendar(node) {
        return Err(malformed("CalendarView returned a non-calendar item"));
    }
    let id = node
        .child("ItemId")
        .ok_or_else(|| malformed("calendar item missing ItemId"))?;
    let native = id
        .id
        .clone()
        .ok_or_else(|| malformed("calendar item missing id"))?;
    let all_day = all_day_flag(node) == Some(true);
    let time = |field: &str, zone: &str| -> Result<EventTime, ews::EwsError> {
        let mut value = node
            .value(field)
            .ok_or_else(|| malformed("calendar item missing time"))?;
        let timezone = node.child(zone).and_then(|n| n.id.clone());
        if all_day {
            // EWS defaults response timestamps to UTC, including all-day
            // boundaries. Recover the calendar date in the item's own zone.
            if let Ok(instant) = value.parse::<jiff::Timestamp>() {
                let zone = timezone
                    .as_deref()
                    .and_then(resolve_time_zone)
                    .ok_or_else(|| malformed("all-day calendar timezone cannot be resolved"))?;
                value = instant.to_zoned_datetime(zone).date().to_string();
            } else {
                value = value
                    .parse::<civil::DateTime>()
                    .map_err(|_| malformed("invalid all-day time"))?
                    .date()
                    .to_string();
            }
        }
        Ok(EventTime::from_observed(value, timezone))
    };
    let mut attendees = Vec::new();
    for (field, role) in [
        ("RequiredAttendees", AttendeeRole::Required),
        ("OptionalAttendees", AttendeeRole::Optional),
        ("Resources", AttendeeRole::Resource),
    ] {
        if let Some(group) = node.child(field) {
            for row in &group.children {
                if let Some(mailbox) = row.child("Mailbox")
                    && let Some(address) = calendar_mailbox_address(mailbox)
                {
                    attendees.push(EventAttendee {
                        address,
                        name: mailbox.value("Name"),
                        role,
                        status: response(row.value("ResponseType")),
                    });
                }
            }
        }
    }
    let master = node.value("CalendarItemType").as_deref() == Some("RecurringMaster");
    // A timed master's start is put on its `StartTimeZone` wall clock (EWS
    // sends the instant in UTC): that wall clock is the `DTSTART` a consumer
    // expands the rule on, and the clock every instance key below is on.
    let on_own_clock = |time: EventTime, zone: &str| -> EventTime {
        let named = node
            .child(zone)
            .and_then(|n| n.id.as_deref())
            .and_then(series_zone_named);
        match (master && !all_day, time.resolved_instant(), named) {
            (true, Some(at), Some((name, zone))) => {
                EventTime::zoned_at(zone.to_datetime(at), name, at)
            }
            _ => time,
        }
    };
    let start = on_own_clock(time("Start", "StartTimeZone")?, "StartTimeZone");
    // `OriginalStart` is an instant; the shared key is on the series clock
    // (`SeriesBasis`), never the row's own `StartTimeZone`, which an exception
    // moved to another zone carries instead of the series'.
    // An instance with no readable `OriginalStart` is still delivered, keyless
    // and `incomplete`, like one whose master is gone: an Outlook user expects
    // the meeting on the calendar even when its series link is lost, and no
    // key is invented for it.
    let recurrence_id = if is_instance(node) {
        let key = original_start(node)
            .zip(basis)
            .and_then(|(at, basis)| instance_key(at, basis));
        if key.is_none() {
            tracing::warn!(
                original_start = ?node.value("OriginalStart"),
                "EWS OriginalStart absent or not on the series clock; recurrence_id left absent"
            );
        }
        key
    } else {
        None
    };
    let projection = recurrence_rule(node)?;
    Ok(CalendarEvent {
        id: foreign::public_event(folder, &native),
        calendar_id: foreign::public_calendar(folder),
        native_id: native.clone(),
        uid: node.value("UID"),
        // This change key belongs to EWS, not the REST If-Match door.
        version: id.change_key.clone().map(|tag| {
            bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Ews,
                bifrost_types::ObjectType::CalendarEvent,
                tag,
            )
        }),
        provenance: CalendarProvenance {
            provider: ProtocolKind::Graph,
            native,
            calendar_native: Some(folder.into()),
        },
        title: node.value("Subject"),
        description: node.value("Body").or_else(|| node.value("Preview")),
        location: node.value("Location"),
        start,
        end: node
            .value("End")
            .map(|_| time("End", "EndTimeZone").map(|end| on_own_clock(end, "EndTimeZone")))
            .transpose()?,
        status: if node.value("IsCancelled").as_deref() == Some("true") {
            EventStatus::Cancelled
        } else {
            EventStatus::Confirmed
        },
        availability: match node.value("LegacyFreeBusyStatus").as_deref() {
            Some("Free") => EventAvailability::Free,
            Some("Busy") => EventAvailability::Busy,
            Some("Tentative") => EventAvailability::Tentative,
            Some("OOF") => EventAvailability::OutOfOffice,
            _ => EventAvailability::Unknown,
        },
        visibility: match node.value("Sensitivity").as_deref() {
            Some("Private" | "Personal") => EventVisibility::Private,
            Some("Confidential") => EventVisibility::Confidential,
            _ => EventVisibility::Default,
        },
        self_response: response(node.value("MyResponseType")),
        organizer: node
            .child("Organizer")
            .and_then(|organizer| organizer.child("Mailbox"))
            .and_then(|mailbox| {
                Some(EventOrganizer {
                    address: calendar_mailbox_address(mailbox)?,
                    name: mailbox.value("Name"),
                })
            }),
        attendees,
        reminders: Vec::new(),
        recurrence: EventRecurrence {
            rrule: projection
                .as_ref()
                .and_then(SeriesProjection::rule)
                .map(str::to_string),
            // An occurrence whose original slot has no key lost its link to
            // the series; a rule that could not name the stored series
            // exactly, or a series with no readable rule, is partial too.
            incomplete: (is_instance(node) && recurrence_id.is_none())
                || projection
                    .as_ref()
                    .is_some_and(SeriesProjection::incomplete),
            recurrence_id,
            ..Default::default()
        },
        html_link: None,
        raw_ical: None,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
    use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
    use bifrost_types::{AccountErrorKind, InternalErrorKind, ResourceKind};
    use std::sync::Arc;

    fn account(answers: Vec<String>) -> (Arc<ScriptedDispatch>, GraphAccount) {
        account_canned(
            answers
                .into_iter()
                .map(|body| Canned::Response {
                    status: reqwest::StatusCode::OK,
                    headers: reqwest::header::HeaderMap::new(),
                    body: bytes::Bytes::from(body),
                })
                .collect(),
        )
    }
    fn account_canned(answers: Vec<Canned>) -> (Arc<ScriptedDispatch>, GraphAccount) {
        let script = ScriptedDispatch::new(answers);
        let token: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token),
            RetryPolicy::disabled(),
        );
        let client =
            crate::client::GraphClient::with_account_net(net, "https://graph.test/v1.0", token);
        (
            script,
            GraphAccount::new_for_tests(client, crate::account::PushMode::GraphSubscriptions),
        )
    }
    async fn seed(account: &GraphAccount, folder: &str, class: &str, read: bool) {
        account
            .seed_public_folder_meta_for_tests(
                FolderId(folder.into()),
                crate::account::cursor::PublicFolderRouting {
                    anchor_mailbox: "anchor@example.test".into(),
                    public_folder_mailbox: Some("content@example.test".into()),
                },
                crate::account::public_folder::PublicFolderMeta {
                    display_name: folder.into(),
                    folder_class: Some(class.into()),
                    parent: None,
                    effective_rights: ews::EwsEffectiveRights {
                        read,
                        ..Default::default()
                    },
                },
            )
            .await;
    }
    fn soap(items: &str, last: bool) -> String {
        format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"><s:Body><m:FindItemResponse><m:ResponseMessages><m:FindItemResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:RootFolder IncludesLastItemInRange="{last}"><t:Items>{items}</t:Items></m:RootFolder></m:FindItemResponseMessage></m:ResponseMessages></m:FindItemResponse></s:Body></s:Envelope>"#
        )
    }
    fn get_soap(items: &str) -> String {
        soap(items, true)
            .replace("FindItem", "GetItem")
            .replace("<m:RootFolder IncludesLastItemInRange=\"true\">", "")
            .replace("</m:RootFolder>", "")
            .replace("t:Items", "m:Items")
    }
    fn item(id: &str, kind: &str) -> String {
        format!(
            r#"<t:CalendarItem><t:ItemId Id="{id}" ChangeKey="v1"/><t:ItemClass>IPM.Appointment.Custom</t:ItemClass><t:CalendarItemType>{kind}</t:CalendarItemType><t:UID>series</t:UID><t:Subject>Design &amp; build</t:Subject><t:Start>2026-10-20T10:00:00Z</t:Start><t:End>2026-10-20T12:00:00Z</t:End><t:OriginalStart>2026-10-20T09:00:00Z</t:OriginalStart><t:StartTimeZone Id="UTC"/><t:EndTimeZone Id="UTC"/><t:IsAllDayEvent>false</t:IsAllDayEvent><t:Location>Room</t:Location><t:Preview>Short</t:Preview><t:Body>Full text</t:Body><t:LegacyFreeBusyStatus>OOF</t:LegacyFreeBusyStatus><t:MyResponseType>Accept</t:MyResponseType><t:Organizer><t:Mailbox><t:Name>Ada</t:Name><t:EmailAddress>ada@example.test</t:EmailAddress><t:RoutingType>SMTP</t:RoutingType></t:Mailbox></t:Organizer><t:RequiredAttendees><t:Attendee><t:Mailbox><t:Name>Grace</t:Name><t:EmailAddress>grace@example.test</t:EmailAddress></t:Mailbox><t:ResponseType>Tentative</t:ResponseType></t:Attendee></t:RequiredAttendees></t:CalendarItem>"#
        )
    }
    /// One master-lookup response message: the series' start zone and
    /// all-day mode, as `RecurringMasterItemId` returns them.
    fn master_leg(zone: &str, all_day: &str) -> String {
        get_soap(&format!(
            r#"<t:CalendarItem><t:ItemId Id="series-master" ChangeKey="m1"/><t:ItemClass>IPM.Appointment</t:ItemClass><t:CalendarItemType>RecurringMaster</t:CalendarItemType><t:StartTimeZone Id="{zone}"/><t:IsAllDayEvent>{all_day}</t:IsAllDayEvent></t:CalendarItem>"#
        ))
    }
    fn utc_master() -> String {
        master_leg("UTC", "false")
    }
    fn batch_soap(responses: &[String]) -> String {
        let frames = responses
            .iter()
            .map(|xml| {
                let start = xml.find("<m:GetItemResponseMessage ").unwrap();
                let end = xml.find("</m:GetItemResponseMessage>").unwrap()
                    + "</m:GetItemResponseMessage>".len();
                &xml[start..end]
            })
            .collect::<String>();
        get_soap("").replace("<m:GetItemResponseMessage ResponseClass=\"Success\"><m:ResponseCode>NoError</m:ResponseCode><m:Items></m:Items></m:GetItemResponseMessage>", &frames)
    }
    fn item_error(code: &str) -> String {
        get_soap("")
            .replace("ResponseClass=\"Success\"", "ResponseClass=\"Error\"")
            .replace("NoError", code)
    }
    fn query() -> EventRange {
        EventRange {
            calendar_id: foreign::public_calendar("cal"),
            start: EventTime::from_observed("2026-10-20T00:00:00Z", None),
            end: EventTime::from_observed("2026-10-22T00:00:00Z", None),
            viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
            page_cursor: None,
            limit: Some(2),
        }
    }
    fn bodies(script: &ScriptedDispatch) -> Vec<String> {
        script
            .requests()
            .iter()
            .map(|r| String::from_utf8(r.body.as_ref().unwrap().to_vec()).unwrap())
            .collect()
    }
    #[tokio::test]
    async fn nc2c_lists_readable_public_calendars_without_pins() {
        let (script, account) = account(vec![r#"{"value":[]}"#.into()]);
        for (id, class, read) in [
            ("cal", "IPF.Appointment.Custom", true),
            ("wrong", "IPF.AppointmentBook", true),
            ("people", "IPF.Contact", true),
            ("denied", "IPF.Appointment", false),
        ] {
            seed(&account, id, class, read).await;
        }
        let list = super::super::calendars_list(account).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, foreign::public_calendar("cal"));
        assert_eq!(list[0].native_id, "cal");
        assert_eq!(list[0].provenance.native, "cal");
        assert!(
            !list[0].can_create_events && !list[0].can_update_events && !list[0].can_delete_events
        );
        assert_eq!(script.requests().len(), 1);
    }
    #[tokio::test]
    async fn public_event_get_preserves_non_smtp_attendees() {
        let item = item("meeting", "Single").replace(
            "</t:CalendarItem>",
            concat!(
                "<t:OptionalAttendees><t:Attendee><t:Mailbox><t:Name>Lin</t:Name>",
                "<t:EmailAddress>sip:lin@example.test</t:EmailAddress><t:RoutingType>SIP</t:RoutingType>",
                "</t:Mailbox><t:ResponseType>Accept</t:ResponseType></t:Attendee></t:OptionalAttendees>",
                "<t:Resources><t:Attendee><t:Mailbox><t:Name>Room</t:Name>",
                "<t:EmailAddress>/o=Org/cn=Meeting Room</t:EmailAddress><t:RoutingType>EX</t:RoutingType>",
                "</t:Mailbox><t:ResponseType>Decline</t:ResponseType></t:Attendee></t:Resources>",
                "</t:CalendarItem>",
            ),
        );
        let (_, account) = account(vec![get_soap(&item)]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let event =
            bifrost_types::Account::event_get(&account, foreign::public_event("cal", "meeting"))
                .await
                .unwrap();
        assert_eq!(
            event.attendees,
            [
                EventAttendee {
                    address: CalendarAddress::Email("grace@example.test".into()),
                    name: Some("Grace".into()),
                    role: AttendeeRole::Required,
                    status: RsvpStatus::Tentative,
                },
                EventAttendee {
                    address: CalendarAddress::Uri("sip:lin@example.test".into()),
                    name: Some("Lin".into()),
                    role: AttendeeRole::Optional,
                    status: RsvpStatus::Accepted,
                },
                EventAttendee {
                    address: CalendarAddress::Uri("x500:%2Fo%3DOrg%2Fcn%3DMeeting%20Room".into()),
                    name: Some("Room".into()),
                    role: AttendeeRole::Resource,
                    status: RsvpStatus::Declined,
                },
            ]
        );
    }

    #[tokio::test]
    async fn public_event_get_preserves_non_smtp_organizer() {
        let item = item("meeting", "Single").replace(
            "<t:EmailAddress>ada@example.test</t:EmailAddress><t:RoutingType>SMTP</t:RoutingType>",
            "<t:EmailAddress>/o=Org/cn=Ada</t:EmailAddress><t:RoutingType>EX</t:RoutingType>",
        );
        let (_, account) = account(vec![get_soap(&item)]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let event =
            bifrost_types::Account::event_get(&account, foreign::public_event("cal", "meeting"))
                .await
                .unwrap();
        assert_eq!(
            event.organizer,
            Some(EventOrganizer {
                address: CalendarAddress::Uri("x500:%2Fo%3DOrg%2Fcn%3DAda".into()),
                name: Some("Ada".into()),
            })
        );
    }

    #[tokio::test]
    async fn nc2c_expands_instances_and_resolves_each_occurrence_independently() {
        let a = item("occurrence-1", "Occurrence");
        // An exception moved to another zone: its own `StartTimeZone` is not
        // the series'. Its key must still be on the master's clock.
        let b = item("exception-2", "Exception").replacen(
            r#"<t:StartTimeZone Id="UTC"/>"#,
            r#"<t:StartTimeZone Id="Pacific Standard Time"/>"#,
            1,
        );
        let berlin = || master_leg("W. Europe Standard Time", "false");
        let (script, account) = account(vec![
            soap(&format!("{a}{b}"), true),
            batch_soap(&[get_soap(&a), get_soap(&b)]),
            batch_soap(&[berlin(), berlin()]),
            get_soap(&a),
            berlin(),
            get_soap(&b),
            berlin(),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let page = super::super::events_in_range(account.clone(), query())
            .await
            .unwrap();
        assert!(page.next_cursor.is_none());
        assert_eq!(page.items.len(), 2);
        assert_ne!(page.items[0].id, page.items[1].id);
        for event in page.items {
            assert_eq!(event.title.as_deref(), Some("Design & build"));
            assert_eq!(event.description.as_deref(), Some("Full text"));
            assert_eq!(event.location.as_deref(), Some("Room"));
            assert_eq!(event.end.as_ref().unwrap().value(), "2026-10-20T12:00:00Z");
            // `OriginalStart` 09:00Z on the series' Berlin clock (CEST),
            // whatever zone the row itself carries.
            assert_eq!(
                event
                    .recurrence
                    .recurrence_id
                    .map(|key| key.to_string())
                    .as_deref(),
                Some("2026-10-20T11:00:00")
            );
            assert!(!event.recurrence.incomplete);
            assert_eq!(
                event.organizer.as_ref().unwrap().address.email(),
                Some("ada@example.test")
            );
            assert_eq!(event.attendees[0].status, RsvpStatus::Tentative);
            assert_eq!(event.self_response, RsvpStatus::Accepted);
            assert_eq!(event.availability, EventAvailability::OutOfOffice);
            assert_eq!(
                super::super::get(account.clone(), event.id.clone())
                    .await
                    .unwrap(),
                event
            );
        }
        let bodies = bodies(&script);
        assert!(bodies[0].contains("<m:CalendarView"));
        assert!(bodies[0].contains("MaxEntriesReturned=\"250\""));
        assert!(bodies[0].contains("StartDate=\"2026-10-20T00:00:00Z\""));
        assert!(bodies[0].contains("EndDate=\"2026-10-22T00:00:00Z\""));
        assert!(!bodies[0].contains("IndexedPageItemView"));
        assert!(bodies[2].contains(
            "<t:RecurringMasterItemId OccurrenceId=\"occurrence-1\"/><t:RecurringMasterItemId OccurrenceId=\"exception-2\"/>"
        ));
        assert!(bodies[2].contains("calendar:StartTimeZone") && !bodies[2].contains("item:Body"));
        assert!(bodies[3].contains("<t:ItemId Id=\"occurrence-1\""));
        assert!(bodies[4].contains("OccurrenceId=\"occurrence-1\""));
        assert!(bodies[5].contains("<t:ItemId Id=\"exception-2\""));
        assert!(bodies[6].contains("OccurrenceId=\"exception-2\""));
        assert!(
            bodies[1].contains("calendar:RequiredAttendees") && bodies[1].contains("item:Body")
        );
        assert!(!bodies[1].contains("message:"));
        for request in script.requests() {
            assert_eq!(request.url.path(), "/EWS/Exchange.asmx");
            assert_eq!(
                request.headers["X-PublicFolderMailbox"],
                "content@example.test"
            );
            assert_eq!(request.headers["X-AnchorMailbox"], "anchor@example.test");
        }
    }
    #[tokio::test]
    async fn nc2c_split_cursor_deduplicates_overlap_and_binds_original_query() {
        let a = item("spanning", "Single");
        let b = item("later", "Exception");
        let (script, account) = account(vec![
            soap(&a, false),
            soap(&a, true),
            get_soap(&a),
            soap(&format!("{a}{b}"), true),
            get_soap(&b),
            utc_master(),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let first = super::super::events_in_range(account.clone(), query())
            .await
            .unwrap();
        assert_eq!(first.items.len(), 1);
        let bytes = first.next_cursor.unwrap();
        for changed in 0..4 {
            let mut q = query();
            q.page_cursor = Some(bytes.clone());
            match changed {
                0 => q.calendar_id = foreign::public_calendar("other"),
                1 => {
                    q.start = EventTime::from_observed(
                        "2026-10-19T00:00:00Z",
                        q.start.timezone().map(str::to_owned),
                    );
                }
                2 => {
                    q.end = EventTime::from_observed(
                        "2026-10-23T00:00:00Z",
                        q.end.timezone().map(str::to_owned),
                    );
                }
                _ => q.start = q.start.clone().with_timezone(Some("UTC".into())),
            }
            seed(&account, "other", "IPF.Appointment", true).await;
            let error = super::super::events_in_range(account.clone(), q)
                .await
                .unwrap_err();
            assert!(matches!(error.kind(), AccountErrorKind::Request(_)));
        }
        let mut q = query();
        q.page_cursor = Some(bytes);
        let second = super::super::events_in_range(account, q).await.unwrap();
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].native_id, "later");
        assert!(second.next_cursor.is_none());
        let b = bodies(&script);
        assert_eq!(b.len(), 6);
        assert!(b[1].contains("EndDate=\"2026-10-21T00:00:00Z\""));
        assert!(b[3].contains("StartDate=\"2026-10-21T00:00:00Z\""));
    }
    #[tokio::test]
    async fn nc2c_small_pages_drain_accepted_window_without_requery() {
        let a = item("a", "Occurrence");
        let b = item("b", "Exception");
        let (script, account) = account(vec![
            soap(&format!("{a}{b}"), true),
            get_soap(&a),
            utc_master(),
            get_soap(&b),
            utc_master(),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(1);
        let first = super::super::events_in_range(account.clone(), q.clone())
            .await
            .unwrap();
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].native_id, "a");
        q.page_cursor = first.next_cursor;
        assert!(q.page_cursor.is_some());
        let next = super::super::events_in_range(account, q).await.unwrap();
        assert_eq!(next.items.len(), 1);
        assert_eq!(next.items[0].native_id, "b");
        assert!(next.next_cursor.is_none());
        assert_eq!(
            bodies(&script)
                .iter()
                .filter(|b| b.contains("<m:FindItem"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn nc2c_master_and_truncated_xml_are_not_successful_views() {
        for xml in [
            soap(&item("master", "RecurringMaster"), true),
            soap(&item("broken", "Single"), true)
                .trim_end_matches("</s:Envelope>")
                .to_string(),
        ] {
            let (_, account) = account(vec![xml]);
            seed(&account, "cal", "IPF.Appointment", true).await;
            assert!(matches!(
                super::super::events_in_range(account, query())
                    .await
                    .unwrap_err()
                    .kind(),
                AccountErrorKind::Protocol(_)
            ));
        }
    }

    #[tokio::test]
    async fn nc2c_density_and_full_cap_never_report_exhaustion() {
        for last in [true, false] {
            let dense = (0..250)
                .map(|i| item(&format!("instance-{i}"), "Occurrence"))
                .collect::<String>();
            let (script, account) = account(vec![soap(&dense, last)]);
            seed(&account, "cal", "IPF.Appointment", true).await;
            let mut q = query();
            q.limit = Some(1);
            q.end = EventTime::from_observed(
                "2026-10-20T00:00:00.0000001Z",
                q.end.timezone().map(str::to_owned),
            );
            let error = super::super::events_in_range(account, q).await.unwrap_err();
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Internal(InternalErrorKind::LimitExceeded)
            );
            assert_eq!(script.requests().len(), 1);
        }
    }
    #[tokio::test]
    async fn nc2c_get_kind_identity_notfound_and_missing_routing() {
        for body in [
            get_soap(&item("a", "Single").replace("CalendarItem>", "Contact>")),
            get_soap(&item("a", "Single").replace("IPM.Appointment.Custom", "IPM.AppointmentBook")),
        ] {
            let (_, account) = account(vec![body]);
            seed(&account, "cal", "IPF.Appointment", true).await;
            let error = super::super::get(account, foreign::public_event("cal", "a"))
                .await
                .unwrap_err();
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Unsupported(AccountOperation::EventGet)
            );
        }
        let (_, a) = account(vec![get_soap(&item("wrong", "Single"))]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        assert!(matches!(
            super::super::get(a, foreign::public_event("cal", "a"))
                .await
                .unwrap_err()
                .kind(),
            AccountErrorKind::Protocol(_)
        ));
        let notfound = get_soap("")
            .replace("ResponseClass=\"Success\"", "ResponseClass=\"Error\"")
            .replace("NoError", "ErrorItemNotFound");
        let (_, a) = account(vec![notfound]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let id = foreign::public_event("cal", "gone");
        let error = super::super::get(a, id.clone()).await.unwrap_err();
        assert_eq!(
            error.kind(),
            &AccountErrorKind::NotFound(ResourceKind::Event)
        );
        assert_eq!(error.scope(), Some(&ErrorScope::Event { id }));
        let (script, a) = account(Vec::new());
        assert_eq!(
            super::super::get(a.clone(), foreign::public_event("stale", "a"))
                .await
                .unwrap_err()
                .kind(),
            &AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(
            super::super::events_in_range(a, query())
                .await
                .unwrap_err()
                .kind(),
            &AccountErrorKind::ConcurrencyConflict
        );
        assert!(script.requests().is_empty());
    }
    #[tokio::test]
    async fn nc2c_every_public_write_refuses_before_dispatch() {
        let (script, a) = account(Vec::new());
        let id = foreign::public_event("cal", "a");
        let create = EventCreate {
            calendar_id: foreign::public_calendar("cal"),
            title: None,
            description: None,
            location: None,
            start: query().start,
            end: query().end,
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        };
        let mut errors = vec![
            (
                AccountOperation::EventCreate,
                super::super::create(a.clone(), create).await.unwrap_err(),
            ),
            (
                AccountOperation::EventUpdate,
                super::super::update(a.clone(), id.clone(), EventPatch::default())
                    .await
                    .unwrap_err(),
            ),
            (
                AccountOperation::EventUpdate,
                super::super::update(
                    a.clone(),
                    EventId("personal::a".into()),
                    EventPatch {
                        calendar_id: Some(foreign::public_calendar("cal")),
                        start: Some(EventTime::from_observed(String::new(), None)),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err(),
            ),
            (
                AccountOperation::EventDelete,
                super::super::delete(a.clone(), id.clone())
                    .await
                    .unwrap_err(),
            ),
        ];
        for status in [
            RsvpStatus::Accepted,
            RsvpStatus::Declined,
            RsvpStatus::Tentative,
            RsvpStatus::NeedsAction,
        ] {
            errors.push((
                AccountOperation::EventRsvp,
                super::super::rsvp(a.clone(), id.clone(), status)
                    .await
                    .unwrap_err(),
            ));
        }
        for (op, error) in errors {
            assert_eq!(error.kind(), &AccountErrorKind::Unsupported(op));
        }
        assert!(script.requests().is_empty());
    }
    #[tokio::test]
    async fn nc2c_all_day_uses_local_exclusive_dates_and_preview_fallback() {
        let event = item("day", "Single")
            .replace("2026-10-20T10:00:00Z", "2026-10-19T22:00:00Z")
            .replace("2026-10-20T12:00:00Z", "2026-10-20T22:00:00Z")
            .replace("Id=\"UTC\"", "Id=\"W. Europe Standard Time\"")
            .replace(">false<", ">true<")
            .replace("<t:Body>Full text</t:Body>", "");
        let (_, a) = account(vec![get_soap(&event)]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let result = super::super::get(a, foreign::public_event("cal", "day"))
            .await
            .unwrap();
        assert_eq!(result.start.value(), "2026-10-20");
        assert_eq!(result.end.as_ref().unwrap().value(), "2026-10-21");
        assert_eq!(result.description.as_deref(), Some("Short"));
        assert!(result.is_all_day());
    }
    #[tokio::test]
    async fn instance_key_follows_master_all_day_mode_and_master_starts_on_its_clock() {
        // A timed exception to an all-day series: its key is the date its
        // original slot falls on in the series zone (22:00Z is the 20th in
        // Berlin), not a date-time on its own clock.
        let moved = item("x", "Exception").replace("2026-10-20T09:00:00Z", "2026-10-19T22:00:00Z");
        let (_, a) = account(vec![
            get_soap(&moved),
            master_leg("W. Europe Standard Time", "1"),
        ]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let event = super::super::get(a, foreign::public_event("cal", "x"))
            .await
            .unwrap();
        assert_eq!(
            event.recurrence.recurrence_id,
            Some(OccurrenceKey::Date("2026-10-20".parse().unwrap()))
        );
        // The master's timed start is its `StartTimeZone` wall clock, the
        // clock the instance keys above are on.
        let master = item("m", "RecurringMaster")
            .replace("Id=\"UTC\"", "Id=\"W. Europe Standard Time\"")
            .replace("<t:Subject>", "<t:Recurrence><t:DailyRecurrence><t:Interval>1</t:Interval></t:DailyRecurrence><t:NoEndRecurrence><t:StartDate>2026-10-20</t:StartDate></t:NoEndRecurrence></t:Recurrence><t:Subject>");
        let (script, a) = account(vec![get_soap(&master)]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let event = super::super::get(a, foreign::public_event("cal", "m"))
            .await
            .unwrap();
        assert_eq!(event.start.timezone(), Some("Europe/Berlin"));
        assert_eq!(
            event.start.local_datetime(),
            Some("2026-10-20T12:00:00".parse().unwrap())
        );
        assert_eq!(
            event.start.resolved_instant(),
            Some("2026-10-20T10:00:00Z".parse().unwrap())
        );
        // A master is not an instance: no lookup for its own master.
        assert_eq!(script.requests().len(), 1);
    }

    /// A master whose recurrence cannot be read in full is delivered as an
    /// incomplete series, never a failed row: an unknown or missing pattern
    /// with no rule, an unknown or missing range with the pattern's rule.
    #[tokio::test]
    async fn unreadable_master_recurrence_is_delivered_incomplete() {
        let daily = "<t:DailyRecurrence><t:Interval>1</t:Interval></t:DailyRecurrence>";
        let no_end = "<t:NoEndRecurrence><t:StartDate>2026-10-20</t:StartDate></t:NoEndRecurrence>";
        let cases = [
            (None, None),
            (Some(String::new()), None),
            (
                Some(format!(
                    "<t:DailyRegeneration><t:Interval>1</t:Interval></t:DailyRegeneration>{no_end}"
                )),
                None,
            ),
            (Some(daily.to_string()), Some("FREQ=DAILY")),
            (
                Some(format!(
                    "{daily}<t:LunarRecurrence><t:StartDate>2026-10-20</t:StartDate></t:LunarRecurrence>"
                )),
                Some("FREQ=DAILY"),
            ),
            (
                Some(format!(
                    "{daily}<t:NumberedRecurrence><t:StartDate>2026-10-20</t:StartDate><t:NumberOfOccurrences>many</t:NumberOfOccurrences></t:NumberedRecurrence>"
                )),
                Some("FREQ=DAILY"),
            ),
        ];
        for (recurrence, rule) in cases {
            let mut master = item("m", "RecurringMaster");
            if let Some(recurrence) = &recurrence {
                master = master.replace(
                    "<t:Subject>",
                    &format!("<t:Recurrence>{recurrence}</t:Recurrence><t:Subject>"),
                );
            }
            let (_, a) = account(vec![get_soap(&master)]);
            seed(&a, "cal", "IPF.Appointment", true).await;
            let event = super::super::get(a, foreign::public_event("cal", "m"))
                .await
                .unwrap();
            assert_eq!(event.recurrence.rrule.as_deref(), rule, "{recurrence:?}");
            assert!(event.recurrence.incomplete, "{recurrence:?}");
        }
        // The readable series stays complete.
        let master = item("m", "RecurringMaster").replace(
            "<t:Subject>",
            &format!("<t:Recurrence>{daily}{no_end}</t:Recurrence><t:Subject>"),
        );
        let (_, a) = account(vec![get_soap(&master)]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let event = super::super::get(a, foreign::public_event("cal", "m"))
            .await
            .unwrap();
        assert_eq!(event.recurrence.rrule.as_deref(), Some("FREQ=DAILY"));
        assert!(!event.recurrence.incomplete);
    }

    #[tokio::test]
    async fn unreadable_series_degrades_the_key_and_a_throttled_lookup_replays() {
        // Gone, denied, or naming no resolvable clock: delivered, keyless and
        // incomplete, never keyed on the row's own clock.
        for leg in [
            item_error("ErrorItemNotFound"),
            item_error("ErrorAccessDenied"),
            master_leg("Not A Zone", "false"),
            master_leg("UTC", "maybe"),
            get_soap(&item("not-a-master", "Single")),
        ] {
            let (_, a) = account(vec![get_soap(&item("x", "Exception")), leg]);
            seed(&a, "cal", "IPF.Appointment", true).await;
            let event = super::super::get(a, foreign::public_event("cal", "x"))
                .await
                .unwrap();
            assert_eq!(event.recurrence.recurrence_id, None);
            assert!(event.recurrence.incomplete);
        }
        // A throttled master lookup fails the page; the saved cursor replays
        // and the retry keys the instance.
        let x = item("x", "Occurrence");
        let y = item("y", "Single");
        let (_, a) = account(vec![
            soap(&format!("{y}{x}"), true),
            get_soap(&y),
            get_soap(&x),
            item_error("ErrorServerBusy"),
            get_soap(&x),
            utc_master(),
        ]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(1);
        q.page_cursor = super::super::events_in_range(a.clone(), q.clone())
            .await
            .unwrap()
            .next_cursor;
        let error = super::super::events_in_range(a.clone(), q.clone())
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Server(bifrost_types::ServerErrorKind::RateLimited)
        );
        let retry = super::super::events_in_range(a, q).await.unwrap();
        assert_eq!(retry.items[0].native_id, "x");
        assert_eq!(
            retry.items[0]
                .recurrence
                .recurrence_id
                .as_ref()
                .map(ToString::to_string)
                .as_deref(),
            Some("2026-10-20T09:00:00")
        );
        assert!(retry.next_cursor.is_none());
    }

    #[tokio::test]
    async fn nc2c_review_saved_ready_deletion_reports_native_failure_and_advances() {
        let a = item("a", "Single");
        let b = item("b", "Occurrence");
        let c = item("c", "Exception");
        let d = item("d", "Single");
        let (script, account) = account(vec![
            soap(&format!("{a}{b}{c}{d}"), true),
            get_soap(&a),
            batch_soap(&[item_error("ErrorItemNotFound"), get_soap(&c)]),
            utc_master(),
            get_soap(&d),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(1);
        let first = super::super::events_in_range(account.clone(), q.clone())
            .await
            .unwrap();
        q.page_cursor = Some(first.next_cursor.unwrap());
        q.limit = Some(2);
        let second = super::super::events_in_range(account.clone(), q.clone())
            .await
            .unwrap();
        assert_eq!(second.failed_ids, ["b"]);
        assert_eq!(
            second
                .items
                .iter()
                .map(|e| e.native_id.as_str())
                .collect::<Vec<_>>(),
            ["c"]
        );
        assert_ne!(second.next_cursor, q.page_cursor);
        q.page_cursor = Some(second.next_cursor.unwrap());
        let last = super::super::events_in_range(account, q).await.unwrap();
        assert_eq!(last.items[0].native_id, "d");
        assert!(last.next_cursor.is_none());
        assert_eq!(
            bodies(&script)
                .iter()
                .filter(|b| b.contains("<m:FindItem"))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn nc2c_review_mixed_batch_errors_kinds_and_identities_are_per_id() {
        let ids = ["denied", "wrong-kind", "wrong-id", "ok"];
        let found = ids.iter().map(|id| item(id, "Single")).collect::<String>();
        let wrong_kind =
            item("wrong-kind", "Single").replace("IPM.Appointment.Custom", "IPM.Contact");
        let (script, account) = account(vec![
            soap(&found, true),
            batch_soap(&[
                item_error("ErrorAccessDenied"),
                get_soap(&wrong_kind),
                get_soap(&item("foreign", "Single")),
                get_soap(&item("ok", "Single")),
            ]),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(4);
        let page = super::super::events_in_range(account, q).await.unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].native_id, "ok");
        assert_eq!(page.failed_ids, ["denied", "wrong-kind", "wrong-id"]);
        assert!(page.next_cursor.is_none());
        assert_eq!(bodies(&script)[1].matches("<t:ItemId ").count(), 4);
    }

    #[tokio::test]
    async fn nc2c_review_request_failures_leave_saved_cursor_replayable() {
        let canned = |xml| Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: bytes::Bytes::from(xml),
        };
        let cases = vec![
            (canned(get_soap(&item("b","Single"))), AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::ParseFailed)),
            (canned("<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><s:Fault><faultcode>s:Server</faultcode><faultstring>unavailable</faultstring></s:Fault></s:Body></s:Envelope>".to_string()), AccountErrorKind::Server(bifrost_types::ServerErrorKind::Unavailable)),
            (canned(item_error("ErrorServerBusy")), AccountErrorKind::Server(bifrost_types::ServerErrorKind::RateLimited)),
            (Canned::Response {status: reqwest::StatusCode::SERVICE_UNAVAILABLE, headers: reqwest::header::HeaderMap::new(),body: bytes::Bytes::new()}, AccountErrorKind::Server(bifrost_types::ServerErrorKind::Unavailable)),
            (Canned::Error(bifrost_net::Error::Timeout {transmission_state: bifrost_types::TransmissionState::Unsent}), AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Timeout)),
        ];
        for (failure, expected) in cases {
            let a = item("a", "Single");
            let b = item("b", "Single");
            let c = item("c", "Single");
            let (_, account) = account_canned(vec![
                canned(soap(&format!("{a}{b}{c}"), true)),
                canned(get_soap(&a)),
                failure,
                canned(batch_soap(&[get_soap(&b), get_soap(&c)])),
            ]);
            seed(&account, "cal", "IPF.Appointment", true).await;
            let mut q = query();
            q.limit = Some(1);
            q.page_cursor = super::super::events_in_range(account.clone(), q.clone())
                .await
                .unwrap()
                .next_cursor;
            q.limit = Some(2);
            assert_eq!(
                super::super::events_in_range(account.clone(), q.clone())
                    .await
                    .unwrap_err()
                    .kind(),
                &expected
            );
            let retry = super::super::events_in_range(account, q).await.unwrap();
            assert_eq!(retry.items.len(), 2);
            assert!(retry.failed_ids.is_empty());
            assert!(retry.next_cursor.is_none());
        }
    }

    #[tokio::test]
    async fn nc2c_review_local_boundaries_accept_windows_zones() {
        let (script, account) = account(vec![soap("", true)]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.start =
            EventTime::from_observed("2026-10-20T00:00:00", q.start.timezone().map(str::to_owned));
        q.end =
            EventTime::from_observed("2026-10-22T00:00:00", q.end.timezone().map(str::to_owned));
        q.start = q
            .start
            .clone()
            .with_timezone(Some("W. Europe Standard Time".into()));
        q.end = q
            .end
            .clone()
            .with_timezone(q.start.timezone().map(str::to_owned));
        let result = super::super::events_in_range(account, q).await.unwrap();
        assert!(result.next_cursor.is_none());
        let body = &bodies(&script)[0];
        assert!(body.contains("StartDate=\"2026-10-19T22:00:00Z\""));
        assert!(body.contains("EndDate=\"2026-10-21T22:00:00Z\""));
    }

    #[tokio::test]
    async fn nc2c_review_hydration_chunks_all_ids_in_order() {
        let rows = (0..101)
            .map(|n| item(&format!("event-{n}"), "Single"))
            .collect::<Vec<_>>();
        let mut responses = vec![soap(&rows.concat(), true)];
        responses.extend(
            rows.chunks(HYDRATE_CHUNK).map(|chunk| {
                batch_soap(&chunk.iter().map(|item| get_soap(item)).collect::<Vec<_>>())
            }),
        );
        let (script, account) = account(responses);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(250);
        let page = super::super::events_in_range(account, q).await.unwrap();
        assert_eq!(
            page.items
                .iter()
                .map(|e| e.native_id.clone())
                .collect::<Vec<_>>(),
            (0..101).map(|n| format!("event-{n}")).collect::<Vec<_>>()
        );
        assert!(page.failed_ids.is_empty());
        assert!(page.next_cursor.is_none());
        let requests = bodies(&script);
        assert_eq!(requests.len(), 7);
        for (n, request) in requests[1..].iter().enumerate() {
            assert_eq!(
                request.matches("<t:ItemId ").count(),
                if n == 5 { 1 } else { 20 }
            );
        }
    }

    #[tokio::test]
    async fn nc2c_review_hydration_starts_four_chunks_and_bounds_fanout() {
        let rows = (0..101)
            .map(|n| item(&format!("event-{n}"), "Single"))
            .collect::<String>();
        let mut responses = vec![Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: bytes::Bytes::from(soap(&rows, true)),
        }];
        responses.extend((0..6).map(|_| Canned::Pending));
        let (script, account) = account_canned(responses);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut q = query();
        q.limit = Some(250);
        let future = super::super::events_in_range(account, q);
        futures::pin_mut!(future);
        for _ in 0..32 {
            assert!(
                std::future::Future::poll(
                    future.as_mut(),
                    &mut std::task::Context::from_waker(futures::task::noop_waker_ref())
                )
                .is_pending()
            );
            tokio::task::yield_now().await;
        }
        // One FindItem plus exactly four blocked GetItem requests. A serial
        // fan-out gives two requests; an unbounded one gives seven.
        assert_eq!(script.requests().len(), 5);
    }

    #[tokio::test]
    async fn nc2c_review_public_search_filters_text_cancelled_and_preserves_master() {
        let subject =
            item("subject", "Single").replace("Full text", &format!("{}needle", "x".repeat(600)));
        let location = item("location", "Single").replace("Room", "needle");
        let cancelled = item("cancelled", "Single").replace(
            "<t:Subject>Design &amp; build</t:Subject>",
            "<t:Subject>needle</t:Subject><t:IsCancelled>true</t:IsCancelled>",
        );
        let master = item("master","RecurringMaster").replace("<t:Subject>Design &amp; build</t:Subject>","<t:Subject>needle</t:Subject><t:Recurrence><t:WeeklyRecurrence><t:Interval>2</t:Interval><t:DaysOfWeek>Monday Wednesday</t:DaysOfWeek><t:FirstDayOfWeek>Monday</t:FirstDayOfWeek></t:WeeklyRecurrence><t:NumberedRecurrence><t:StartDate>2026-10-20</t:StartDate><t:NumberOfOccurrences>5</t:NumberOfOccurrences></t:NumberedRecurrence></t:Recurrence>");
        for include_cancelled in [false, true] {
            let negative = item("not-matching", "Single");
            let all = format!("{subject}{location}{cancelled}{master}{negative}");
            let (script, account) = account(vec![
                soap(&all, true),
                batch_soap(&[
                    get_soap(&subject),
                    get_soap(&location),
                    get_soap(&cancelled),
                    get_soap(&master),
                    get_soap(&negative),
                ]),
            ]);
            seed(&account, "cal", "IPF.Appointment", true).await;
            let request = EventSearchRequest {
                calendar_id: Some(foreign::public_calendar("cal")),
                query: "NEEDLE".into(),
                include_cancelled,
                limit: Some(10),
                page_cursor: None,
            };
            let result = super::super::search(account, request).await.unwrap();
            assert_eq!(result.items.len(), if include_cancelled { 4 } else { 3 });
            assert!(result.failed_ids.is_empty());
            assert!(result.next_cursor.is_none());
            assert_eq!(
                result.items.last().unwrap().recurrence.rrule.as_deref(),
                Some("FREQ=WEEKLY;BYDAY=MO,WE;INTERVAL=2;COUNT=5")
            );
            let body = &bodies(&script)[0];
            assert!(body.contains("IndexedPageItemView"));
            assert!(!body.contains("CalendarView"));
            for field in ["item:Subject", "calendar:Location", "item:Body"] {
                assert!(body.contains(&format!("FieldURI=\"{field}\"")));
            }
            assert!(body.contains("ContainmentMode=\"Substring\""));
            assert!(body.contains("ContainmentComparison=\"IgnoreCase\""));
        }
    }

    #[tokio::test]
    async fn nc2c_review_search_continuation_binds_query_and_advances_failed_rows() {
        let a = item("a", "Single");
        let b = item("b", "Single");
        let c = item("c", "Single");
        let d = item("d", "Single");
        let first_page = soap(&format!("{a}{b}{c}"), false).replace(
            "IncludesLastItemInRange=\"false\"",
            "IncludesLastItemInRange=\"false\" IndexedPagingOffset=\"17\"",
        );
        // A limit of one still hydrates the candidates in one chunk: `b`
        // fails on its own, and `c`, matched past the limit, goes back to the
        // front of the ready list and is read again by the next call.
        let (script, account) = account(vec![
            first_page,
            batch_soap(&[get_soap(&a), item_error("ErrorItemNotFound"), get_soap(&c)]),
            get_soap(&c),
            soap(&d, true),
            get_soap(&d),
        ]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut request = EventSearchRequest {
            calendar_id: Some(foreign::public_calendar("cal")),
            limit: Some(1),
            ..EventSearchRequest::new("")
        };
        let first = super::super::search(account.clone(), request.clone())
            .await
            .unwrap();
        assert_eq!(
            first
                .items
                .iter()
                .map(|e| e.native_id.as_str())
                .collect::<Vec<_>>(),
            ["a"]
        );
        assert_eq!(first.failed_ids, ["b"]);
        assert_eq!(bodies(&script)[1].matches("<t:ItemId ").count(), 3);
        request.page_cursor = first.next_cursor;
        let cursor = request.page_cursor.clone();
        for change in 0..3 {
            let mut other = request.clone();
            match change {
                0 => other.query = "different".into(),
                1 => other.include_cancelled = true,
                _ => {
                    seed(&account, "other", "IPF.Appointment", true).await;
                    other.calendar_id = Some(foreign::public_calendar("other"));
                }
            }
            assert!(matches!(
                super::super::search(account.clone(), other)
                    .await
                    .unwrap_err()
                    .kind(),
                AccountErrorKind::Request(_)
            ));
        }
        request.limit = Some(2);
        let second = super::super::search(account.clone(), request.clone())
            .await
            .unwrap();
        assert!(second.failed_ids.is_empty());
        assert_eq!(
            second
                .items
                .iter()
                .map(|e| e.native_id.as_str())
                .collect::<Vec<_>>(),
            ["c", "d"]
        );
        assert!(second.next_cursor.is_none());
        assert_ne!(cursor, second.next_cursor);
        assert!(bodies(&script)[2].contains("<t:ItemId Id=\"c\""));
        assert!(bodies(&script)[3].contains("Offset=\"17\""));
        assert!(!bodies(&script)[0].contains("<m:Restriction>"));
    }

    #[tokio::test]
    async fn nc2c_review_search_escapes_query_and_refuses_stalled_offsets() {
        let (script, account) = account(vec![soap("", false)]);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let request = EventSearchRequest {
            calendar_id: Some(foreign::public_calendar("cal")),
            ..EventSearchRequest::new("A<&\"'")
        };
        assert!(matches!(
            super::super::search(account, request)
                .await
                .unwrap_err()
                .kind(),
            AccountErrorKind::Protocol(_)
        ));
        assert!(bodies(&script)[0].contains("A&lt;&amp;&quot;&apos;"));
    }

    /// An instance with no readable `OriginalStart` is delivered keyless and
    /// incomplete, and its master is not read: there is nothing to key.
    #[tokio::test]
    async fn instance_without_original_start_is_delivered_keyless_without_a_master_read() {
        for replacement in ["", "<t:OriginalStart>not a time</t:OriginalStart>"] {
            let x = item("x", "Exception").replace(
                "<t:OriginalStart>2026-10-20T09:00:00Z</t:OriginalStart>",
                replacement,
            );
            let (script, a) = account(vec![get_soap(&x)]);
            seed(&a, "cal", "IPF.Appointment", true).await;
            let event = super::super::get(a, foreign::public_event("cal", "x"))
                .await
                .unwrap();
            assert_eq!(event.recurrence.recurrence_id, None);
            assert!(event.recurrence.incomplete);
            assert_eq!(script.requests().len(), 1);
        }
        // On the range door too: the page is one FindItem and one GetItem.
        let y = item("y", "Occurrence").replace(
            "<t:OriginalStart>2026-10-20T09:00:00Z</t:OriginalStart>",
            "",
        );
        let (script, a) = account(vec![soap(&y, true), get_soap(&y)]);
        seed(&a, "cal", "IPF.Appointment", true).await;
        let page = super::super::events_in_range(a, query()).await.unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(page.failed_ids.is_empty());
        assert!(page.items[0].recurrence.incomplete);
        assert_eq!(script.requests().len(), 2);
    }

    /// A search whose candidates the matcher rejects stops after its per-call
    /// allowance with an empty non-final page, and the next call carries on
    /// from the offset the cursor saved.
    #[tokio::test]
    async fn search_call_spends_a_bounded_allowance_and_resumes() {
        let mut answers = Vec::new();
        for n in 0..=SEARCH_CALL_REQUESTS / 2 {
            let row = item(&format!("miss-{n}"), "Single");
            let last = n == SEARCH_CALL_REQUESTS / 2;
            answers.push(soap(&row, last).replace(
                "IncludesLastItemInRange=\"false\"",
                &format!(
                    "IncludesLastItemInRange=\"false\" IndexedPagingOffset=\"{}\"",
                    n + 1
                ),
            ));
            answers.push(get_soap(&row));
        }
        let (script, account) = account(answers);
        seed(&account, "cal", "IPF.Appointment", true).await;
        let mut request = EventSearchRequest {
            calendar_id: Some(foreign::public_calendar("cal")),
            limit: Some(1),
            ..EventSearchRequest::new("needle")
        };
        let first = super::super::search(account.clone(), request.clone())
            .await
            .unwrap();
        assert!(first.items.is_empty());
        assert!(first.next_cursor.is_some());
        assert_eq!(script.requests().len(), SEARCH_CALL_REQUESTS);
        request.page_cursor = first.next_cursor;
        // The next call resumes at the offset the eighth page named and
        // finishes the walk on the ninth, the last.
        let second = super::super::search(account, request).await.unwrap();
        assert!(second.items.is_empty());
        assert!(second.next_cursor.is_none());
        assert_eq!(script.requests().len(), SEARCH_CALL_REQUESTS + 2);
        let offset = format!("Offset=\"{}\"", SEARCH_CALL_REQUESTS / 2);
        assert!(bodies(&script)[SEARCH_CALL_REQUESTS].contains(&offset));
    }
}
