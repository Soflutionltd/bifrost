use crate::calendar::recurrence::*;
use crate::calendar::time_zone::*;
use crate::calendar::wire::*;
use bifrost_types::calendar::{OccurrenceKey, RangeWindow, RecurrenceEndKind, SeriesClock};

#[path = "calendar_public.rs"]
mod public;

use bifrost_types::{
    AccountError, AccountOperation, AttendeeRole, Calendar, CalendarAddress, CalendarEvent,
    CalendarId, CalendarProvenance, EventAttendee, EventAvailability, EventCreate, EventId,
    EventOrganizer, EventPatch, EventRange, EventRecurrence, EventSearchRequest, EventStatus,
    EventTime, EventVisibility, Page, ProtocolKind, RsvpStatus,
};
use serde_json::{Value, json};

use crate::client::Resource;
use crate::etag::GraphETag;
use crate::types::{CalendarEmailAddress, ODataCollection};

use super::GraphAccount;
use super::graph_error::{self, GraphErrorContext};

const DEFAULT_CALENDAR_ID: &str = "calendar";
/// Sentinel calendar segment for composite `EventId`s whose hosting
/// calendar is unknown. Graph event ids are mailbox-unique, so such ids
/// address through `/me/events/{id}` instead of
/// `/me/calendars/{cal}/events/{id}`. The Graph Search API spans the
/// whole mailbox without reporting each hit's calendar, so search hits
/// are minted with this segment to keep `event_get`/`update`/`delete`
/// routing honest.
const MAILBOX_SCOPE: &str = "$mailbox";
const EVENT_SELECT: &str = "id,subject,body,location,start,end,isAllDay,showAs,sensitivity,organizer,attendees,originalStart,originalStartTimeZone,seriesMasterId,webLink,categories,responseStatus,isCancelled,changeKey,recurrence,type";
const EVENT_TIMEZONE_PREFER: &str = "outlook.timezone=\"UTC\"";
const EVENT_SEARCH_FIELDS: &[&str] = &[
    "id",
    "subject",
    "body",
    "location",
    "start",
    "end",
    "isAllDay",
    "showAs",
    "sensitivity",
    "organizer",
    "attendees",
    "originalStart",
    "originalStartTimeZone",
    "seriesMasterId",
    "webLink",
    "categories",
    "responseStatus",
    "isCancelled",
    "changeKey",
    "recurrence",
    "type",
];

pub(crate) async fn calendars_list(account: GraphAccount) -> Result<Vec<Calendar>, AccountError> {
    let mut calendars: Vec<Calendar> = primary_calendars(&account)
        .await?
        .into_iter()
        .map(calendar_from_graph)
        .collect();
    calendars.extend(public::calendars(&account).await);
    Ok(calendars)
}

/// The primary mailbox's REST calendars as wire records, without the EWS
/// public-folder leg. Cursor-scope discovery reads this: public calendars
/// are typed read-only doors, not sync scopes, and their namespaced ids
/// would parse as primary calendar ids. The wire record is returned so
/// discovery can see `isSharedWithMe`, which `Calendar` does not carry.
pub(crate) async fn primary_calendars(
    account: &GraphAccount,
) -> Result<Vec<GraphCalendar>, AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let mut calendars = Vec::new();
    let mut walk = crate::paging::PageWalk::new("calendars");
    let mut next = Some(
        account
            .mailboxes
            .primary()
            .api_url(&format!(
                "{prefix}/calendars?$select=id,name,canEdit,isDefaultCalendar,isSharedWithMe&$top=250"
            ))
            .map_err(|error| into_error(error, AccountOperation::CalendarsList))?,
    );
    while let Some(url) = next {
        walk.enter(&url)
            .map_err(|error| into_error(error, AccountOperation::CalendarsList))?;
        let page: ODataCollection<GraphCalendar> = account
            .mailboxes
            .primary()
            .get(Resource::Outlook, &url)
            .await
            .map_err(|error| into_error(error, AccountOperation::CalendarsList))?;
        calendars.extend(page.value);
        next = account
            .mailboxes
            .primary()
            .admit_next(page.next_link.as_ref())
            .map_err(|error| into_error(error, AccountOperation::CalendarsList))?;
    }
    Ok(calendars)
}

/// What a REST `calendarView` page cursor is bound to: the calendar and the
/// window bounds exactly as sent.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct RangeWalk {
    calendar: String,
    start: String,
    end: String,
}

pub(crate) async fn events_in_range(
    account: GraphAccount,
    range: EventRange,
) -> Result<Page<CalendarEvent>, AccountError> {
    let window = graph_range_window(&range)?;
    if let Some(folder) = super::foreign::parse_public_calendar(&range.calendar_id.0) {
        return public::range(&account, folder, &range, &window).await;
    }
    let operation = AccountOperation::EventsInRange;
    // The nextLink carries the original calendar and interval, so a
    // continuation fetched as is under a changed week or viewer zone would keep
    // walking the old one. The cursor is bound to what reaches the server: the
    // calendar and the window's bounds as sent (the viewer zone acts only
    // through them; responses are pinned to UTC). An Outlook user who flips
    // weeks expects the view to reload, so another walk is the restart-paging
    // signal. The page size is not bound: the original `$top` rides the link.
    let walk = RangeWalk {
        calendar: range.calendar_id.0.clone(),
        start: graph_range_bound(window.start()),
        end: graph_range_bound(window.end()),
    };
    let cursor = crate::paging::decode_bound_link_cursor(
        account.mailboxes.primary(),
        &account.page_owner,
        range.page_cursor,
        operation,
        &walk,
    )
    .map_err(|detail| {
        AccountError::invalid_page_cursor(operation, bifrost_types::Protocol::Graph, detail)
    })?;
    let url = match cursor {
        Some(url) => url,
        None => {
            let prefix = account.mailboxes.primary().api_path_prefix();
            let calendar = bifrost_net::url::encode_path_component(&walk.calendar);
            account
                .mailboxes.primary()
                .api_url(&format!(
                    "{prefix}/calendars/{calendar}/calendarView?startDateTime={}&endDateTime={}&$select={EVENT_SELECT}&$top={}",
                    bifrost_net::url::encode_query_value(&walk.start),
                    bifrost_net::url::encode_query_value(&walk.end),
                    range.limit.unwrap_or(250).clamp(1, 250)
                ))
                .map_err(|error| into_error(error, operation))?
        }
    };
    let page: ODataCollection<GraphEvent> = get_event_page(&account, &url, operation).await?;
    let next_cursor = account
        .mailboxes
        .primary()
        .admit_next(page.next_link.as_ref())
        .map_err(|error| into_error(error, operation))?
        .map(|next| {
            crate::paging::encode_bound_link_cursor(&account.page_owner, operation, &next, &walk)
        });
    Ok(Page {
        truncated: false,
        items: page
            .value
            .into_iter()
            .map(|event| event_from_graph(walk.calendar.clone(), event))
            .collect(),
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

pub(crate) async fn get(
    account: GraphAccount,
    event: EventId,
) -> Result<CalendarEvent, AccountError> {
    if super::foreign::parse_public_calendar(&event.0).is_some() {
        let (folder, item) = super::foreign::parse_public_event(&event.0).ok_or_else(|| {
            graph_error::invalid_account_error(
                AccountOperation::EventGet,
                "public event id requires a folder and item id",
            )
        })?;
        return public::get(&account, folder, item).await;
    }
    let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventGet)?;
    let event = fetch_graph_event(
        &account,
        &calendar_id,
        &event_id,
        AccountOperation::EventGet,
    )
    .await?;
    Ok(event_from_graph(calendar_id, event))
}

async fn fetch_graph_event(
    account: &GraphAccount,
    calendar_id: &str,
    event_id: &str,
    operation: AccountOperation,
) -> Result<GraphEvent, AccountError> {
    let path = event_url(account, calendar_id, event_id);
    account
        .mailboxes
        .primary()
        .get_json_prefer::<GraphEvent>(Resource::Outlook, &path, EVENT_TIMEZONE_PREFER)
        .await
        .map_err(|error| into_error(error, operation))
}

pub(crate) async fn create(
    account: GraphAccount,
    event: EventCreate,
) -> Result<bifrost_types::Created<EventId>, AccountError> {
    public::reject_calendar(&event.calendar_id, AccountOperation::EventCreate)?;
    // A create copied from a read marked `incomplete` has no stored series to
    // be an echo of, so it is refused whatever it carries: an inexact or
    // unreadable pattern would be created as a different schedule or, empty,
    // as a one-off of a series. An Outlook user copying a meeting series
    // expects the copy to repeat as the original does or to be told it
    // cannot. A caller copying one occurrence sends a fresh recurrence.
    if event.recurrence.incomplete {
        return Err(unsupported_error(
            AccountOperation::EventCreate,
            "Graph recurrence copied from an incomplete read cannot be created as a series; \
             a create needs a complete recurrence"
                .to_string(),
        ));
    }
    reject_create_organizer(&event)?;
    reject_uri_attendees(&event.attendees, AccountOperation::EventCreate)?;
    reject_unwritable_status(event.status, AccountOperation::EventCreate)?;
    reject_unusable_write_times(
        AccountOperation::EventCreate,
        Some(&event.start),
        Some(&event.end),
    )?;
    reject_lost_pass(
        AccountOperation::EventCreate,
        Some(&event.start),
        Some(&event.end),
        event.is_all_day(),
    )?;
    validate_event_create_timezones(&event)?;
    let calendar_id = event.calendar_id.0.clone();
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&calendar_id);
    let path = format!("{prefix}/calendars/{encoded}/events");
    let body = graph_event_from_create(&event)?;
    let created = account
        .mailboxes
        .primary()
        .post::<super::created::CreateAnswer, _>(
            Resource::Outlook,
            &path,
            &body,
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .map_err(|error| into_error(error, AccountOperation::EventCreate))?;
    // The native id is validated before it is joined, so an absent or empty
    // one never becomes a composite id that names nothing.
    Ok(super::created::created_or_unidentified(
        created.id,
        AccountOperation::EventCreate,
        "created Graph event has no usable id",
    )
    .map(|id| EventId(join_event_id(&calendar_id, &id))))
}

fn reject_create_organizer(event: &EventCreate) -> Result<(), AccountError> {
    if event.organizer.is_some() {
        return Err(unsupported_error(
            AccountOperation::EventCreate,
            "Graph event organizer is server-derived on event creation".to_string(),
        ));
    }
    Ok(())
}

/// Graph routes invitations to SMTP mailboxes only. An attendee whose
/// scheduling identity is another URI cannot be expressed: dropping the row
/// would report success for a different guest list, and inventing a mailbox
/// would invite someone else, so an Outlook user is told it cannot be saved.
fn reject_uri_attendees(
    attendees: &[EventAttendee],
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if attendees
        .iter()
        .any(|attendee| attendee.address.email().is_none())
    {
        return Err(unsupported_error(
            operation,
            "Graph attendees must be mailboxes; a non-mailbox scheduling address cannot be written"
                .to_string(),
        ));
    }
    Ok(())
}

/// Graph has no information-only attendee, and Graph never reads one, so an
/// edit carrying [`AttendeeRole::Informational`] is an organizer asking to
/// stop requesting someone's attendance. Writing optional would report that
/// change as saved while the attendee is still asked, so it is refused before
/// any I/O. A create writes the role as optional instead (see `graph_attendee`).
fn reject_informational_attendees(
    attendees: &[EventAttendee],
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if attendees
        .iter()
        .any(|attendee| attendee.role == AttendeeRole::Informational)
    {
        return Err(unsupported_error(
            operation,
            "Graph has no information-only attendee role; an attendee edit cannot set one"
                .to_string(),
        ));
    }
    Ok(())
}

/// Graph has no writable event status: `isCancelled` is server-derived
/// from cancellation actions, and there is no confirmed/tentative knob.
/// Accept only `Confirmed` (the state a freshly created or patched Graph
/// event reports) and reject any other requested status before payload
/// construction, mirroring the organizer-on-create rejection rather than
/// silently writing a confirmed event.
fn reject_unwritable_status(
    status: EventStatus,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if matches!(status, EventStatus::Confirmed) {
        return Ok(());
    }
    Err(unsupported_error(
        operation,
        "Graph event status is server-derived; only Confirmed can be expressed".to_string(),
    ))
}

fn is_blank_time(time: &EventTime) -> bool {
    time.is_unspecified()
}

/// Write-side guard for event times, run before any request.
///
/// The read projection yields an empty `start` for "Graph did not say" (a
/// delta tombstone with no `start`, or a `dateTime` that is null), and a
/// consumer doing read-modify-write echoes it back; an unsaid end reads as
/// `None`, but a caller may still pass an empty one. Written as is an empty
/// time reaches the wire as `dateTime: ""` under a defaulted UTC zone, which
/// Graph refuses or, worse, reads as an unintended value. So:
///
/// - an empty `start` is `Request(Malformed)` on create and patch: there is
///   no start to write and none this client may invent;
/// - an empty `end` on a create is `Unsupported`: the caller must supply the
///   end it wants, and no default is invented here;
/// - an empty `end` on a patch is NOT refused: `graph_event_from_patch` omits
///   it, so an echoed event leaves the stored end alone.
fn reject_unusable_write_times(
    operation: AccountOperation,
    start: Option<&EventTime>,
    end: Option<&EventTime>,
) -> Result<(), AccountError> {
    if start.is_some_and(is_blank_time) {
        return Err(graph_error::invalid_argument_account_error(
            operation,
            "start",
            "Graph event `start` must not be empty",
        ));
    }
    if operation == AccountOperation::EventCreate && end.is_some_and(is_blank_time) {
        return Err(unsupported_error(
            operation,
            "Graph event create needs an explicit end; an empty end cannot be written".to_string(),
        ));
    }
    for (field, time) in [("start", start), ("end", end)] {
        if let Some(time) = time.filter(|time| !time.is_unspecified()) {
            time.validate().map_err(|_| {
                graph_error::invalid_argument_account_error(
                    operation,
                    field,
                    "Graph event time is malformed",
                )
            })?;
        }
    }
    // An update orders its pair after the fetch (see `reject_inverted_pair`
    // in `update`), once it knows which bounds go on the wire and as which
    // dates: a copied all-day bound is written as the civil date Graph holds,
    // which can make valid a pair that the UTC-projected copy made empty.
    if operation == AccountOperation::EventCreate {
        reject_inverted_pair(operation, start, end)?;
    }
    Ok(())
}

/// A pair whose end does not follow its start, compared by instant (or by
/// date for all-day), refused as the caller's malformed input.
fn reject_inverted_pair(
    operation: AccountOperation,
    start: Option<&EventTime>,
    end: Option<&EventTime>,
) -> Result<(), AccountError> {
    if let (Some(start), Some(end)) = (start, end.filter(|end| !end.is_unspecified())) {
        resolve_bound(start)
            .validate_end(&resolve_bound(end))
            .map_err(|_| {
                graph_error::invalid_argument_account_error(
                    operation,
                    "end",
                    "Graph event end must follow start in the same time domain",
                )
            })?;
    }
    Ok(())
}

/// The range on the viewer's clock: a floating or date bound is the
/// viewer's, a zoned bound resolves in its own zone (Windows names
/// included), and one whose zone nothing resolves is refused before any
/// request rather than read as UTC.
///
/// The window's timed interval is all the calendarView and the public
/// CalendarView lanes receive. An all-day row on a calendar kept in a zone
/// far from the viewer's can therefore fall outside a June 2 query though it
/// is labelled June 2: Graph's all-day selection basis is not established
/// here, and the REST projection takes an all-day row's dates from the UTC
/// clock it requests, so the labels cannot yet back a covering query's
/// local pruning. The viewer's own zone, the common case, selects exactly.
pub(crate) fn graph_range_window(range: &EventRange) -> Result<RangeWindow, AccountError> {
    let resolve = |time: &EventTime| match time.kind() {
        bifrost_types::EventTimeKind::Zoned(_) => match time
            .timezone()
            .and_then(crate::calendar::time_zone::resolve_time_zone)
        {
            Some(zone) => time.clone().resolved_in(&zone),
            None => time.clone(),
        },
        _ => time.clone(),
    };
    let mut range = range.clone();
    range.start = resolve(&range.start);
    range.end = resolve(&range.end);
    range.window().map_err(|error| {
        graph_error::invalid_argument_account_error(
            AccountOperation::EventsInRange,
            "range",
            error.to_string(),
        )
    })
}

/// A calendarView window bound, as its instant in UTC: Graph reads a
/// zoneless `startDateTime` as UTC.
fn graph_range_bound(at: jiff::Timestamp) -> String {
    jiff::tz::Offset::UTC
        .to_datetime(at)
        .strftime("%Y-%m-%dT%H:%M:%S%.fZ")
        .to_string()
}

/// A bound with the instant its zone gives it, so a pair orders by instant
/// however each bound was spelled. A floating wall clock is read in UTC, the
/// zone this crate sends beside it (`graph_time_zone`) and the one Graph reads
/// a zoneless window bound in.
fn resolve_bound(time: &EventTime) -> EventTime {
    let time = match time.kind() {
        bifrost_types::EventTimeKind::Floating(_) => {
            time.clone().with_timezone(Some("UTC".to_owned()))
        }
        _ => time.clone(),
    };
    match time
        .timezone()
        .and_then(crate::calendar::time_zone::resolve_time_zone)
    {
        Some(zone) => time.resolved_in(&zone),
        None => time,
    }
}

/// Whether a zoned wall clock carries an instant (attached by the provider
/// that projected it, such as an end in the second pass of a fall-back hour)
/// that the same wall clock, sent as a Graph `dateTime` in its zone, would
/// not name. Graph resolves a repeated wall clock to the earlier hour. The
/// zone is judged as it goes on the wire: the Windows name `graph_time_zone`
/// maps it to, resolved through that name's canonical IANA row, since that is
/// the zone Graph reads and its rules may differ from the input zone's.
fn wall_clock_loses_instant(time: &EventTime) -> bool {
    let (bifrost_types::EventTimeKind::Zoned(local), Some(at)) =
        (time.kind(), time.resolved_instant())
    else {
        return false;
    };
    time.timezone()
        .map(|name| graph_time_zone(Some(name)))
        .and_then(|name| crate::calendar::time_zone::resolve_time_zone(&name))
        .is_some_and(|zone| zone.to_timestamp(local).ok() != Some(at))
}

/// A timed bound whose wall clock loses its instant on the wire (see
/// `wall_clock_loses_instant`) is refused rather than written an hour early.
/// An all-day write sends only each bound's date, so the pass of a repeated
/// hour is not on the wire. On update this runs after the fetch, once a
/// copied bound has been told apart from an edited one: a copied bound Graph
/// already holds is left off the wire instead (see `drop_unwritable_echoes`).
fn reject_lost_pass(
    operation: AccountOperation,
    start: Option<&EventTime>,
    end: Option<&EventTime>,
    all_day: bool,
) -> Result<(), AccountError> {
    for (field, time) in [("start", start), ("end", end)] {
        if !all_day && time.is_some_and(wall_clock_loses_instant) {
            return Err(unsupported_error(
                operation,
                format!(
                    "Graph event `{field}` falls in the repeated hour of a daylight-saving change \
                     in its time zone; a Graph dateTime names that wall clock's earlier hour"
                ),
            ));
        }
    }
    Ok(())
}

fn validate_event_create_timezones(event: &EventCreate) -> Result<(), AccountError> {
    validate_graph_time_zone(
        event.start.timezone(),
        "start.timezone",
        AccountOperation::EventCreate,
    )?;
    validate_graph_time_zone(
        event.end.timezone(),
        "end.timezone",
        AccountOperation::EventCreate,
    )
}

fn validate_event_patch_timezones(patch: &EventPatch) -> Result<(), AccountError> {
    if let Some(start) = &patch.start {
        validate_graph_time_zone(
            start.timezone(),
            "start.timezone",
            AccountOperation::EventUpdate,
        )?;
    }
    if let Some(end) = &patch.end {
        validate_graph_time_zone(
            end.timezone(),
            "end.timezone",
            AccountOperation::EventUpdate,
        )?;
    }
    Ok(())
}

pub(crate) async fn update(
    account: GraphAccount,
    event: EventId,
    patch: EventPatch,
) -> Result<(), AccountError> {
    let mut patch = patch.without_recurrence_echo();
    let operation = AccountOperation::EventUpdate;
    public::reject_event(&event, operation)?;
    if let Some(calendar) = &patch.calendar_id {
        public::reject_calendar(calendar, operation)?;
    }
    // End edits keep the stored series clock. Check presence before a copied
    // start can be dropped, so the cutoff always applies to the stored anchor.
    if patch.end_edit().is_some() && (patch.start.is_some() || patch.is_all_day.is_some()) {
        return Err(unsupported_error(
            operation,
            "Graph recurrence end edits cannot include start or is_all_day".to_string(),
        ));
    }
    reject_unusable_write_times(operation, patch.start.as_ref(), patch.end.as_ref())?;
    validate_event_patch_timezones(&patch)?;
    if let Some(status) = patch.status {
        reject_unwritable_status(status, operation)?;
    }
    if let Some(attendees) = &patch.attendees {
        reject_uri_attendees(attendees, operation)?;
        reject_informational_attendees(attendees, operation)?;
    }
    // Prevalidate whole-schedule writes before the fetch. Resolve the range
    // anchor and any Set echo against the fetched event below.
    if let Some(recurrence) = patch.recurrence_write() {
        prevalidate_patch_recurrence(recurrence)
            .map_err(|refusal| refusal.into_account_error(operation))?;
    }
    let (event_calendar_id, native_event_id) = split_event_id(&event.0, operation)?;
    reject_calendar_move(&patch, &event_calendar_id)?;
    // Users expect caller versions to require the advertised atomic update
    // door as well as a native If-Match guard, before any content read or write.
    account.capabilities.mutation.concurrency.gate_version(
        AccountOperation::EventUpdate,
        patch.expected_version.as_ref(),
        bifrost_types::Protocol::Graph,
    )?;
    let etag = patch
        .expected_version
        .as_ref()
        .map(|version| {
            version
                .expected_etag(bifrost_types::error::Protocol::Graph, operation, false)
                .map(ToOwned::to_owned)
        })
        .transpose()?;
    let etag = etag.as_deref();
    // Recurrence serialization may need the existing series anchor. This
    // read supplies content only; it never replaces the caller's validator.
    let current =
        fetch_graph_event(&account, &event_calendar_id, &native_event_id, operation).await?;
    let legacy_etag = current
        .change_key
        .as_deref()
        .filter(|key| usable_change_key(key))
        .map(super::inventory::graph_change_key_etag);
    // Whether the outgoing `If-Match` names this very snapshot: no caller
    // version and a usable fetched change key, or a caller version equal to
    // it. Only then may anything read off the fetch decide the write: the
    // one-bound order check, and leaving a copied bound off the wire. A caller
    // version from an older read skips both, so the stale edit is reported as
    // the conflict it is by `If-Match`, not judged against bounds the caller
    // never saw.
    let snapshot_written = legacy_etag
        .as_deref()
        .is_some_and(|fetched| etag.is_none_or(|caller| caller == fetched));
    // A patch touching the schedule (either bound or the recurrence) is
    // written from the fetch: a copied bound is told apart from an edit by
    // comparing it with the read, a range edit or a moved start sends the
    // stored recurrence back, a replacement anchors on the stored start, and a
    // restated rule matching the stored one is left off. Unguarded, a change a
    // delegate made between the fetch and the write would be silently
    // overwritten or taken as already done, which an Outlook user sharing a
    // calendar does not expect. Graph returns a change key on every event, so
    // this refuses only a read that broke that; a metadata-only edit (title,
    // notes, attendees, ...) reads nothing off the fetch and keeps the
    // unconditional write.
    let touches_schedule = patch.start.is_some()
        || patch.end.as_ref().is_some_and(|end| !is_blank_time(end))
        || patch.changes_recurrence();
    if touches_schedule && etag.is_none() && legacy_etag.is_none() {
        return Err(graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::MissingField,
            operation,
            None,
            bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
            "Graph event read carried no usable changeKey to guard a schedule edit",
        ));
    }
    // The repeat schedule belongs to the series master. An Outlook user
    // editing one meeting of a series expects only that meeting touched, so a
    // rule or a clear sent on an occurrence or exception is refused rather
    // than written as a schedule on that one instance (or redirected to
    // rewrite the series). A copied read carries no rule on an instance and
    // was dropped above as no edit. Judged on the fetched row: Graph ids do
    // not say what they name, and one id does not move between being an
    // instance and not being one.
    if patch.changes_recurrence()
        && graph_row_is_instance(
            current.row_type.as_deref(),
            current.original_start.is_some(),
        )
    {
        return Err(unsupported_error(
            operation,
            "Graph recurrence belongs to the series: an occurrence or exception cannot change \
             its repeat schedule; write the series master instead"
                .to_string(),
        ));
    }
    let series_zone = shown_series_zone(&current);
    let stored_all_day = current.is_all_day.unwrap_or(false);
    let shown = |time: &Option<GraphDateTime>| {
        time.clone()
            .map(|time| shown_bound(time, stored_all_day, series_zone.as_ref()))
    };
    let shown_start = shown(&current.start);
    let shown_end = shown(&current.end);
    if snapshot_written {
        complete_one_all_day_bound(
            &mut patch,
            shown_start.as_ref(),
            shown_end.as_ref(),
            stored_all_day,
            current.original_start_time_zone.as_deref(),
        );
    }
    let echoes = if snapshot_written {
        drop_unwritable_echoes(
            &mut patch,
            shown_start.as_ref(),
            shown_end.as_ref(),
            stored_all_day,
        )
    } else {
        Echoes::default()
    };
    // An all-day event's own clock is read once, shared by the copied
    // bound and any recurrence anchor that needs the stored civil start.
    let writes_back = echoes.mixed_all_day.is_some();
    let read_clock = || {
        read_all_day_clock(
            &account,
            &event_calendar_id,
            &native_event_id,
            &current,
            writes_back,
        )
    };
    let mut clock = None;
    if let Some(copied) = echoes.mixed_all_day {
        let own_clock = read_clock().await?;
        restore_copied_all_day_bound(own_clock.as_ref().map_err(|why| *why), &mut patch, copied)?;
        clock = Some(own_clock);
    }
    reject_inverted_pair(operation, patch.start.as_ref(), patch.end.as_ref())?;
    reject_lost_pass(
        operation,
        patch.start.as_ref(),
        patch.end.as_ref(),
        patch.is_all_day == Some(true),
    )?;
    let civil_start = |clock: &Option<Result<AllDayClock, &str>>| match clock {
        _ if !stored_all_day => CivilStart::Unavailable,
        None => CivilStart::Unread,
        Some(Ok(AllDayClock {
            start: Some(date), ..
        })) => CivilStart::Known(*date),
        Some(_) => CivilStart::Unavailable,
    };
    let series = CurrentSeries {
        // A recovered start is still an echo in the stored mode.
        shown_start: if echoes.mixed_all_day == Some(CopiedBound::Start) {
            patch.start.as_ref()
        } else {
            shown_start.as_ref()
        },
        recurrence: current.recurrence.as_ref(),
        time_zone: current.original_start_time_zone.as_deref(),
        start: current.start.as_ref(),
        is_all_day: current.is_all_day,
        stored_bounds: snapshot_written.then_some(StoredBounds {
            start: current.start.as_ref(),
            end: current.end.as_ref(),
        }),
        row_type: current.row_type.as_deref(),
        unsent_copy: echoes.unsent_start.as_ref(),
        civil_start: civil_start(&clock),
    };
    let planned = match plan_event_patch(&patch, series) {
        // Provisional: the plan consumed an all-day series' first date
        // before it was read. Planned again on the same snapshot with the
        // date the event's own clock shows, or with it unavailable, which
        // the date-needing step then refuses as `Unsupported`.
        Err(PatchPlanError::NeedsCivilStart) => {
            clock = Some(read_clock().await?);
            plan_event_patch(
                &patch,
                CurrentSeries {
                    civil_start: civil_start(&clock),
                    ..series
                },
            )
        }
        planned => planned,
    };
    let body = planned.map_err(|error| match error {
        PatchPlanError::Refused(error) => error,
        // `civil_start` is no longer `Unread`, so this cannot repeat.
        PatchPlanError::NeedsCivilStart => unsupported_error(
            operation,
            "Graph all-day series date could not be established".to_string(),
        ),
    })?;
    // Nothing left to send (every field a copy the snapshot already holds,
    // or a restated rule matching the stored one) under a version that names
    // that snapshot: the event already is what was asked, so no PATCH goes
    // out rather than relying on how Graph treats an empty one.
    if snapshot_written && graph_patch_is_empty(&body) {
        return Ok(());
    }
    let path = event_url(&account, &event_calendar_id, &native_event_id);
    let etag = etag.or(legacy_etag.as_deref());
    let result = if let Some(etag) = etag {
        account
            .mailboxes
            .primary()
            .patch_if_match(
                Resource::Outlook,
                &path,
                &GraphETag::from_odata_annotation(etag),
                &body,
                bifrost_net::ReplayPolicy::Never,
            )
            .await
    } else {
        account
            .mailboxes
            .primary()
            .patch(
                Resource::Outlook,
                &path,
                &body,
                bifrost_net::ReplayPolicy::Never,
            )
            .await
    };
    result.map_err(|error| into_error(error, operation))
}

/// A change key this crate can send back as `W/"<key>"`: only the bytes an
/// HTTP entity tag admits (the set `EntityTag::valid_http` checks a caller
/// tag against), so an empty key, or one holding a quote, a space or a
/// control character, does not count as one.
fn usable_change_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .bytes()
            .all(|byte| byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80)
}

fn graph_patch_is_empty(body: &GraphEventPatch) -> bool {
    serde_json::to_value(body)
        .ok()
        .and_then(|value| value.as_object().map(serde_json::Map::is_empty))
        .unwrap_or(false)
}

/// What `drop_unwritable_echoes` found among the patch's bounds.
#[derive(Debug, Default)]
struct Echoes {
    /// A copied timed start taken off the wire. It is still evidence for the
    /// recurrence planner (see `CurrentSeries::unsent_copy`): an echoed rule
    /// is told apart from a replacement by it, and a replacement with no
    /// other anchor is dated from it.
    unsent_start: Option<EventTime>,
    /// An all-day pair (stored all-day, both bounds supplied) in which exactly
    /// this bound is a copy and the other an edit.
    mixed_all_day: Option<CopiedBound>,
}

/// Which bound of a mixed all-day pair copies the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopiedBound {
    Start,
    End,
}

/// Completes a one-bound all-day edit into a pair by adding the other bound
/// as the read shows it, a copy. Graph wants an all-day event's bounds
/// together at midnight in one zone, so one bound cannot go alone; but an
/// Outlook user dragging only the last day of a multi-day event expects the
/// first kept, not a demand to restate it. With the copy beside it the pair
/// takes the mixed path (`drop_unwritable_echoes`, then
/// `restore_copied_all_day_bound`): the kept bound is written as the civil date read
/// on the event's own clock, the edited one as given, ordered on those dates.
/// A lone bound that itself copies the read is then a whole copy and stays
/// off the wire, as before.
///
/// Only in the stored all-day mode, under a write guarded by the snapshot
/// (the caller checks), with no recurrence change, for an all-day bound
/// with no zone or the event's own zone: a date
/// named on another zone's clock would be a zone change folded into a date
/// edit, and keeps the refusal that asks for both bounds.
fn complete_one_all_day_bound(
    patch: &mut EventPatch,
    shown_start: Option<&EventTime>,
    shown_end: Option<&EventTime>,
    stored_all_day: bool,
    event_zone: Option<&str>,
) {
    if !stored_all_day || patch.is_all_day == Some(false) || patch.changes_recurrence() {
        return;
    }
    let end_supplied = patch.end.as_ref().is_some_and(|end| !is_blank_time(end));
    let supplied = match (patch.start.as_ref(), end_supplied) {
        (Some(start), false) => start,
        (None, true) => patch.end.as_ref().expect("end supplied"),
        _ => return,
    };
    let zone_fits = supplied
        .timezone()
        .filter(|zone| !zone.is_empty())
        .is_none_or(|zone| Some(zone) == event_zone);
    if !supplied.is_all_day() || !zone_fits {
        return;
    }
    if patch.start.is_some() {
        if let Some(end) = shown_end {
            patch.end = Some(end.clone());
        }
    } else if let Some(start) = shown_start {
        patch.start = Some(start.clone());
    }
}

/// Leaves off the wire a copied bound Graph already holds. Runs only under
/// an `If-Match` naming the snapshot the bounds were compared with, so
/// "already holds" stays true up to the write. A bound is copied when it
/// equals the read projection's value for it (`shown_bound`: value, zone
/// and attached instant) in the stored mode.
///
/// - Timed: every copied bound stays off. A one-off is shown on the UTC
///   clock the read's `Prefer` spells it in, so writing a full read copy
///   back sent `timeZone: UTC` beside the same instants and rewrote the zone
///   the event is kept in; an Outlook user changing a meeting's title
///   expects its time zone untouched. A copy in the second pass of a
///   fall-back hour could not be written faithfully at all (see
///   `wall_clock_loses_instant`). An edited bound beside a copy goes alone
///   and is ordered against the stored other bound
///   (`reject_inverted_one_bound`). The dropped start is returned as
///   evidence for the recurrence planner, never written.
/// - All-day: the read is projected on the UTC clock, so a shown date need
///   not be the civil date Graph holds, and writing it back could move the
///   event a day. When every bound the patch carries is a copy they all stay
///   off, so a title edit from an all-day copy (whole, or start only) rewrites
///   no dates. A new rule from a one-off's read copy also keeps the bounds
///   off the wire and uses the stored civil start. An Outlook user making
///   an event repeat expects its first day to stay put. A pair mixing a
///   copied bound with an edit keeps both for civil-date recovery.
fn drop_unwritable_echoes(
    patch: &mut EventPatch,
    shown_start: Option<&EventTime>,
    shown_end: Option<&EventTime>,
    stored_all_day: bool,
) -> Echoes {
    let mut echoes = Echoes::default();
    let mode_changed = patch
        .is_all_day
        .is_some_and(|all_day| all_day != stored_all_day);
    if mode_changed && !stored_all_day {
        return echoes;
    }
    let copied = |time: &Option<EventTime>, shown: Option<&EventTime>| {
        time.as_ref().is_some_and(|time| Some(time) == shown)
    };
    let start_copied = copied(&patch.start, shown_start);
    let end_copied = copied(&patch.end, shown_end);
    if stored_all_day {
        let end_supplied = patch.end.as_ref().is_some_and(|end| !is_blank_time(end));
        let any = patch.start.is_some() || end_supplied;
        let all_copied = (patch.start.is_none() || start_copied) && (!end_supplied || end_copied);
        if any && all_copied && !mode_changed {
            echoes.unsent_start = patch.start.take();
            if end_supplied {
                patch.end = None;
            }
        } else if patch.start.is_some() && end_supplied && start_copied != end_copied {
            echoes.mixed_all_day = Some(if start_copied {
                CopiedBound::Start
            } else {
                CopiedBound::End
            });
        }
        return echoes;
    }
    if start_copied {
        echoes.unsent_start = patch.start.take();
    }
    if end_copied {
        patch.end = None;
    }
    echoes
}

/// What an all-day event's own clock says its bounds are: the event read
/// again under `Prefer: outlook.timezone` naming the zone it was created
/// in. Whatever Graph does to an all-day bound under the UTC `Prefer`, under
/// the event's own zone it returns the stored midnights, so their dates are
/// the civil dates Graph holds.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct AllDayClockRead {
    id: Option<String>,
    change_key: Option<String>,
    is_all_day: Option<bool>,
    start: Option<GraphDateTime>,
    end: Option<GraphDateTime>,
    original_start_time_zone: Option<String>,
    original_end_time_zone: Option<String>,
}

/// An all-day event as its own clock shows it (`read_all_day_clock`): the
/// zone it was read on and the civil dates of its bounds there, each `None`
/// when that bound did not come back at midnight on that zone.
#[derive(Debug)]
struct AllDayClock {
    zone: String,
    start: Option<jiff::civil::Date>,
    end: Option<jiff::civil::Date>,
}

/// Reads an all-day event again under `Prefer: outlook.timezone` naming
/// `originalStartTimeZone`, the zone it was created in: it is the only clock
/// Graph names for an all-day event's midnights, and the assumption is that
/// Exchange keeps the dates on it. Whatever Graph does to an all-day bound
/// under the UTC `Prefer`, on that clock it returns the stored midnights, so
/// their dates are the civil dates Graph holds. One read serves every
/// consumer of an update (a mixed pair's copied bound, a series' first
/// date).
///
/// The outer error is the read itself failing (transport, throttling,
/// authentication keep their own mapping, so an outage is retried, not
/// answered with "restate the schedule"), a second read under another usable
/// change key (`ConcurrencyConflict`: the event changed between the reads)
/// and one with none (`Protocol(MissingField)`). The inner error names why a
/// read, or a zone, cannot establish the dates, and no request is sent when
/// the zone alone settles that: no usable zone, or (`writes_back`) one that
/// does not go back on the wire under its own name. A second read that is not this
/// event, all-day, or whose start and end zones disagree is inner too.
async fn read_all_day_clock(
    account: &GraphAccount,
    calendar_id: &str,
    event_id: &str,
    current: &GraphEvent,
    writes_back: bool,
) -> Result<Result<AllDayClock, &'static str>, AccountError> {
    let operation = AccountOperation::EventUpdate;
    let Some(zone) = current
        .original_start_time_zone
        .as_deref()
        .filter(|zone| !zone.is_empty() && zone.bytes().all(|byte| (0x20..0x7f).contains(&byte)))
        .filter(|zone| !zone.contains('"'))
    else {
        return Ok(Err("the event reports no usable time zone"));
    };
    // Only a caller writing bounds on this zone (`writes_back`, a mixed
    // pair) needs it to go back on the wire under its own name; a series'
    // first date read on an IANA-spelled zone sends no bound.
    if writes_back && graph_time_zone_name(Some(zone)) != Some(zone) {
        return Ok(Err(
            "the event's time zone cannot be written back under its own name",
        ));
    }
    let path = event_url(account, calendar_id, event_id);
    let read = account
        .mailboxes
        .primary()
        .get_json_prefer::<AllDayClockRead>(
            Resource::Outlook,
            &path,
            &format!("outlook.timezone=\"{zone}\""),
        )
        .await
        .map_err(|error| into_error(error, operation))?;
    let fetched_key = current.change_key.as_deref();
    match read
        .change_key
        .as_deref()
        .filter(|key| usable_change_key(key))
    {
        None => {
            return Err(graph_error::protocol_violation(
                bifrost_types::ProtocolErrorKind::MissingField,
                operation,
                None,
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                "Graph event read on its own clock carried no usable changeKey",
            ));
        }
        Some(key) if Some(key) != fetched_key => {
            return Err(graph_error::concurrent_change_error(
                operation,
                "Graph event changed between the reads an all-day update compares",
            ));
        }
        Some(_) => {}
    }
    if read.id.as_deref() != Some(current.id.as_str()) || read.is_all_day != Some(true) {
        return Ok(Err(
            "the read on the event's own clock is not this all-day event",
        ));
    }
    if read
        .original_start_time_zone
        .as_deref()
        .is_some_and(|reported| reported != zone)
        || read
            .original_end_time_zone
            .as_deref()
            .is_some_and(|reported| reported != zone)
    {
        return Ok(Err("the event's start and end time zones disagree"));
    }
    let civil = |time: Option<&GraphDateTime>| {
        let time = time?;
        if time.time_zone.as_deref() != Some(zone) {
            return None;
        }
        let local = time
            .date_time
            .as_deref()?
            .parse::<jiff::civil::DateTime>()
            .ok()?;
        (local.time() == jiff::civil::Time::midnight()).then_some(local.date())
    };
    Ok(Ok(AllDayClock {
        zone: zone.to_string(),
        start: civil(read.start.as_ref()),
        end: civil(read.end.as_ref()),
    }))
}

/// Restore the copied endpoint before recurrence anchoring and encoding.
fn restore_copied_all_day_bound(
    clock: Result<&AllDayClock, &str>,
    patch: &mut EventPatch,
    copied: CopiedBound,
) -> Result<(), AccountError> {
    let clock = clock.map_err(mixed_pair_refusal)?;
    let (copied_bound, date, edited) = match copied {
        CopiedBound::Start => (&mut patch.start, clock.start, &mut patch.end),
        CopiedBound::End => (&mut patch.end, clock.end, &mut patch.start),
    };
    let date = date.ok_or_else(|| {
        mixed_pair_refusal("the read on the event's own clock is not at midnight there")
    })?;
    let edited = edited.as_mut().expect("mixed pair has an edited bound");
    // Outlook users entering a time expect it to survive. A copied date
    // contributes midnight on its own civil clock, while the edited bound
    // supplies its own time and zone in timed mode.
    let all_day = patch.is_all_day.unwrap_or_else(|| edited.is_all_day());
    patch.is_all_day = Some(all_day);
    let zone = Some(clock.zone.clone());
    *copied_bound = Some(
        EventTime::from(date)
            .with_timezone(zone.clone())
            .converted(all_day),
    );
    *edited = if all_day {
        edited.converted(true).with_timezone(zone)
    } else {
        edited.converted(false)
    };
    Ok(())
}

fn mixed_pair_refusal(why: &str) -> AccountError {
    unsupported_error(
        AccountOperation::EventUpdate,
        format!(
            "Graph all-day update mixing a copied bound with an edited one cannot establish the \
             civil date Graph holds: {why}; send both bounds as edits"
        ),
    )
}

/// Graph has no move for events: PATCHing an event under another calendar's
/// path edits it where it is. A patch naming a calendar other than the one the
/// event id carries (including any calendar for a mailbox-scoped search hit,
/// whose calendar is unknown) is refused rather than reported as a move that
/// never happened.
fn reject_calendar_move(patch: &EventPatch, event_calendar_id: &str) -> Result<(), AccountError> {
    match &patch.calendar_id {
        Some(calendar) if calendar.0 != event_calendar_id => Err(unsupported_error(
            AccountOperation::EventUpdate,
            "Graph event update cannot move an event to another calendar".to_string(),
        )),
        _ => Ok(()),
    }
}

pub(crate) async fn delete(account: GraphAccount, event: EventId) -> Result<(), AccountError> {
    delete_if_version(account, event, None).await
}

pub(crate) async fn delete_if_version(
    account: GraphAccount,
    event: EventId,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> Result<(), AccountError> {
    public::reject_event(&event, AccountOperation::EventDelete)?;
    // Users expect caller versions to be enforced only by advertised atomic
    // operations, even if the account's capability declaration changes later.
    account.capabilities.mutation.concurrency.gate_version(
        AccountOperation::EventDelete,
        expected_version.as_ref(),
        bifrost_types::Protocol::Graph,
    )?;
    // A meeting already gone is a NotFound scoped to this event, at the
    // change-key read and at the DELETE alike, as the contact delete answers:
    // an Outlook user deleting a meeting removed elsewhere expects it gone
    // from view, which the consumer does when `permits_absence_inference`
    // holds for the event, while an `Ok(())` would claim this call deleted it.
    let scoped = |error| {
        graph_error::into_account_error(
            error,
            GraphErrorContext::graph(AccountOperation::EventDelete)
                .with_scope(bifrost_types::ErrorScope::Event { id: event.clone() }),
        )
    };
    let etag = if let Some(version) = &expected_version {
        Some(
            version
                .expected_etag(
                    bifrost_types::error::Protocol::Graph,
                    AccountOperation::EventDelete,
                    false,
                )?
                .to_string(),
        )
    } else {
        let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventDelete)?;
        let current = account
            .mailboxes
            .primary()
            .get_json_prefer::<GraphEvent>(
                Resource::Outlook,
                &event_url(&account, &calendar_id, &event_id),
                EVENT_TIMEZONE_PREFER,
            )
            .await
            .map_err(scoped)?;
        // The versionless door deletes this event by identity; the read only
        // lends it a guard against a change made since. A change key Graph
        // omitted leaves the delete unguarded rather than refused: an Outlook
        // user deleting a meeting expects it gone, and refusing over a
        // validator the server never sent (absent or empty) would leave them
        // no way to delete it at all. A change key that came back but cannot be sent as an
        // entity tag is a broken answer, not an absent one, and is refused
        // before the DELETE rather than read as permission to skip the guard.
        match current.change_key.as_deref() {
            None | Some("") => None,
            Some(key) if usable_change_key(key) => Some(
                super::inventory::graph_change_key_etag(key)
                    .as_str()
                    .to_owned(),
            ),
            Some(_) => {
                return Err(graph_error::protocol_violation(
                    bifrost_types::ProtocolErrorKind::MissingField,
                    AccountOperation::EventDelete,
                    None,
                    bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    "Graph event read carried a changeKey that is not a usable entity tag",
                ));
            }
        }
    };
    let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventDelete)?;
    let path = event_url(&account, &calendar_id, &event_id);
    let result = if let Some(etag) = etag.as_deref() {
        account
            .mailboxes
            .primary()
            .delete_if_match(
                Resource::Outlook,
                &path,
                &GraphETag::from_odata_annotation(etag),
                bifrost_net::ReplayPolicy::Never,
            )
            .await
    } else {
        account
            .mailboxes
            .primary()
            .delete(Resource::Outlook, &path, bifrost_net::ReplayPolicy::Never)
            .await
    };
    result.map_err(scoped)
}

pub(crate) async fn rsvp(
    account: GraphAccount,
    event: EventId,
    status: RsvpStatus,
) -> Result<(), AccountError> {
    public::reject_event(&event, AccountOperation::EventRsvp)?;
    let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventRsvp)?;
    let action = rsvp_action(status)?;
    let path = format!("{}/{action}", event_url(&account, &calendar_id, &event_id));
    account
        .mailboxes
        .primary()
        .post_no_response(
            Resource::Outlook,
            &path,
            &GraphRsvpAction {
                comment: None,
                send_response: false,
            },
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .map_err(|error| into_error(error, AccountOperation::EventRsvp))
}

/// What an event-search page cursor is bound to: the criteria the caller
/// asked for, exactly as given. Both lanes need it. A Search API offset
/// counts hits of ONE query under ONE cancelled filter, so resuming an edited
/// query at the old `from` skips its first hits; a local nextLink carries the
/// first request's calendar while the text and cancelled filter apply
/// client-side from the current request, so an edited query resumes at the
/// old skip and an edited calendar walks the old calendar under the new
/// label. An Outlook user who edits the search box or switches calendar
/// expects the result list to reload from the top, so a continuation under
/// other criteria is refused with the restart-paging signal, as the range
/// cursor refuses another window. The text is bound verbatim, so even a
/// case-only edit restarts (the public-folder search does the same). The
/// page size is not bound: offsets and skips count consumed rows.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct SearchWalk {
    /// Required on decode (explicit `null` for unscoped): a cursor that lost
    /// the field must not resume as an unscoped search.
    #[serde(deserialize_with = "Option::deserialize")]
    calendar: Option<String>,
    query: String,
    include_cancelled: bool,
}

impl SearchWalk {
    fn of(request: &EventSearchRequest) -> Self {
        Self {
            calendar: request.calendar_id.as_ref().map(|id| id.0.clone()),
            query: request.query.clone(),
            include_cancelled: request.include_cancelled,
        }
    }
}

/// Where a bound event search resumes: the Search API's raw-hit offset, or
/// a local nextLink walk's page and in-page skip.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
enum SearchPosition {
    SearchApi { from: u32 },
    Local { url: String, skip: usize },
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EventSearchCursor {
    walk: SearchWalk,
    position: SearchPosition,
}

fn encode_search_cursor(
    owner: &str,
    walk: &SearchWalk,
    position: SearchPosition,
) -> bifrost_types::PageCursor {
    #[derive(serde::Serialize)]
    struct Borrowed<'a> {
        walk: &'a SearchWalk,
        position: SearchPosition,
    }
    crate::paging::encode_cursor(
        owner,
        AccountOperation::EventSearch,
        &Borrowed { walk, position },
    )
}

/// Decode an event-search cursor minted for `walk`. Every failure is the
/// restart-paging refusal: a malformed, other-account or other-walk cursor is
/// never reinterpreted as the other lane's position.
fn decode_search_cursor(
    owner: &str,
    cursor: &[u8],
    walk: &SearchWalk,
) -> Result<SearchPosition, String> {
    let EventSearchCursor {
        walk: minted,
        position,
    } = crate::paging::decode_cursor(cursor, owner, AccountOperation::EventSearch)?;
    if &minted != walk {
        return Err("page cursor was minted by a search with other criteria".to_string());
    }
    Ok(position)
}

pub(crate) async fn search(
    account: GraphAccount,
    request: EventSearchRequest,
) -> Result<Page<CalendarEvent>, AccountError> {
    if let Some(folder) = request
        .calendar_id
        .as_ref()
        .and_then(|id| super::foreign::parse_public_calendar(&id.0))
    {
        return public::search(&account, folder, &request).await;
    }
    let operation = AccountOperation::EventSearch;
    let refuse = |detail: String| {
        AccountError::invalid_page_cursor(operation, bifrost_types::Protocol::Graph, detail)
    };
    let walk = SearchWalk::of(&request);
    let position = request
        .page_cursor
        .as_deref()
        .map(|cursor| decode_search_cursor(&account.page_owner, cursor, &walk))
        .transpose()
        .map_err(refuse)?;
    match position {
        // The walk binding already pins the calendar and text; eligibility is
        // rechecked so a Search API offset is only ever served mailbox-wide on
        // the default mailbox, whatever cursor arrives.
        Some(SearchPosition::SearchApi { from }) => {
            if !graph_search_api_supported(&account, &request) {
                return Err(refuse(
                    "Search API page cursor continues a search this route cannot serve".to_string(),
                ));
            }
            search_with_graph_api(account, request, walk, from).await
        }
        Some(SearchPosition::Local { url, skip }) => {
            let url = crate::paging::admit_cursor_url(account.mailboxes.primary(), &url)
                .map_err(refuse)?;
            search_locally(account, request, walk, Some((url, skip))).await
        }
        None if graph_search_api_supported(&account, &request) => {
            search_with_graph_api(account, request, walk, 0).await
        }
        None => search_locally(account, request, walk, None).await,
    }
}

async fn search_locally(
    account: GraphAccount,
    request: EventSearchRequest,
    walk_binding: SearchWalk,
    cursor: Option<(crate::origin::AdmittedUrl, usize)>,
) -> Result<Page<CalendarEvent>, AccountError> {
    let explicit_calendar_id = request.calendar_id.clone();
    let calendar_id = explicit_calendar_id
        .clone()
        .unwrap_or_else(|| CalendarId(DEFAULT_CALENDAR_ID.to_string()));
    let operation = AccountOperation::EventSearch;
    let (mut url, mut skip) = match cursor {
        Some(position) => position,
        None => {
            let prefix = account.mailboxes.primary().api_path_prefix();
            let first = account
                .mailboxes
                .primary()
                .api_url(&format!(
                    "{}?$select={EVENT_SELECT}&$top={}",
                    event_search_path(&prefix, explicit_calendar_id.as_ref()),
                    request.limit.unwrap_or(250).min(250)
                ))
                .map_err(|error| into_error(error, operation))?;
            (first, 0)
        }
    };
    // A zero limit ends the walk with the empty terminal page once every local
    // check has run (cursor binding, link admission, URL build) and before any
    // request: the caller asked for no events, so none are fetched or served.
    // Live state is not consulted, so a zero-limit call makes no claim about
    // whether the cursor would still resume. Same rule on every provider's
    // search surfaces (reference/types/mail.md, "Zero-limit search").
    if request.limit == Some(0) {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let needle = request.query.to_ascii_lowercase();
    let include_cancelled = request.include_cancelled;
    let limit = request
        .limit
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(250)
        .max(1);
    let mut items = Vec::new();
    let mut walk = crate::paging::PageWalk::new("event search");
    let next_cursor;
    loop {
        // Passed through like every other walk: a repeated link is the
        // provider's contract breach and an exhausted budget is this crate's
        // limit, and `PageWalk` already says which.
        walk.enter(&url)
            .map_err(|error| into_error(error, operation))?;
        let page: ODataCollection<GraphEvent> =
            get_event_page(&account, &url, AccountOperation::EventSearch).await?;
        // Admitted at receipt, before it can be followed or minted into the
        // caller's cursor below.
        let next_link = account
            .mailboxes
            .primary()
            .admit_next(page.next_link.as_ref())
            .map_err(|error| into_error(error, operation))?;
        let page_len = page.value.len();
        for (index, value) in page.value.into_iter().enumerate().skip(skip) {
            let event = event_from_graph(calendar_id.0.clone(), value);
            // `isCancelled` is selected on every page, so the cancelled
            // filter is client-side. Dropped events still count toward
            // `consumed`, which indexes the raw page, and `estimated_total`
            // is `None` here so nothing over-counts them.
            if (include_cancelled || event.status != EventStatus::Cancelled)
                && event_matches(&event, &needle)
            {
                items.push(event);
                if items.len() == limit {
                    let consumed = index + 1;
                    let local = |url: &crate::origin::AdmittedUrl, skip| {
                        encode_search_cursor(
                            &account.page_owner,
                            &walk_binding,
                            SearchPosition::Local {
                                url: url.as_str().to_string(),
                                skip,
                            },
                        )
                    };
                    next_cursor = if consumed < page_len {
                        Some(local(&url, consumed))
                    } else {
                        next_link.as_ref().map(|next| local(next, 0))
                    };
                    return Ok(Page {
                        truncated: false,
                        items,
                        next_cursor,
                        estimated_total: None,
                        failed_ids: Vec::new(),
                        skipped_scopes: Vec::new(),
                    });
                }
            }
        }
        let Some(next) = next_link else {
            next_cursor = None;
            break;
        };
        url = next;
        skip = 0;
    }
    Ok(Page {
        truncated: false,
        items,
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

async fn search_with_graph_api(
    account: GraphAccount,
    request: EventSearchRequest,
    walk: SearchWalk,
    from: u32,
) -> Result<Page<CalendarEvent>, AccountError> {
    if request.limit == Some(0) {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let size = request.limit.unwrap_or(250).min(250);
    let body = GraphSearchRequest {
        requests: vec![GraphSearchEntityRequest {
            entity_types: vec!["event"],
            query: GraphSearchQuery {
                query_string: request.query.clone(),
            },
            from,
            size,
            fields: EVENT_SEARCH_FIELDS,
        }],
    };
    let response = account
        .mailboxes
        .primary()
        .post::<GraphSearchResponse, _>(
            Resource::Outlook,
            "/search/query",
            &body,
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(|error| into_error(error, AccountOperation::EventSearch))?;
    // Graph Search pages by `from`/`size`; `moreResultsAvailable` on the
    // hits container signals a further page. Carry the next `from` offset
    // in a sentinel cursor so the next call resumes the Search API rather
    // than capping at one page.
    let more_results = response
        .value
        .iter()
        .flat_map(|set| set.hits_containers.iter())
        .any(|container| container.more_results_available.unwrap_or(false));
    let hits: Vec<_> = response
        .value
        .into_iter()
        .flat_map(|set| set.hits_containers)
        .flat_map(|container| container.hits)
        .collect();
    // The next `from` offset counts the RAW hits the server returned - before
    // a hit without a resource is dropped and before the client-side
    // cancelled filter - or the next page would re-read the dropped hits
    // (and a page of only resource-less hits would end the walk early).
    // `estimated_total` stays `None`, so the filter cannot over-count.
    let raw_len = hits.len();
    let all_items: Vec<CalendarEvent> = hits
        .into_iter()
        .filter_map(|hit| hit.resource)
        .map(|event| event_from_graph(MAILBOX_SCOPE.to_string(), event))
        .collect();
    let items: Vec<CalendarEvent> = if request.include_cancelled {
        all_items
    } else {
        all_items
            .into_iter()
            .filter(|event| event.status != EventStatus::Cancelled)
            .collect()
    };
    // A page with no raw hits that still claims more results cannot advance:
    // re-sending this `from` would loop and guessing a larger one could skip
    // unseen hits. Microsoft documents `moreResultsAvailable` as the paging
    // signal, so this is the provider breaking its contract. It fails the call
    // rather than ending the walk as exhausted (or merely `truncated`, which
    // the engine's page-loss warning does not read): an Outlook user should see
    // "search could not finish", never an ordinary "no more results". Earlier
    // pages the consumer already holds stay valid. A page whose raw hits all
    // filter away (cancelled or resource-less) still advances below.
    if more_results && raw_len == 0 {
        return Err(into_error(
            crate::error::GraphError::ContractViolation {
                message: "Graph event search returned no hits but claimed more results".to_string(),
            },
            AccountOperation::EventSearch,
        ));
    }
    let next_cursor = if more_results {
        // An offset past u32 cannot be sent; a saturated one would replay
        // this page forever, so the walk ends as this crate's limit.
        let next = u32::try_from(raw_len)
            .ok()
            .and_then(|raw| from.checked_add(raw))
            .ok_or_else(|| {
                into_error(
                    crate::error::GraphError::LimitExceeded {
                        message: "Graph event search offset exceeded u32".to_string(),
                    },
                    AccountOperation::EventSearch,
                )
            })?;
        Some(encode_search_cursor(
            &account.page_owner,
            &walk,
            SearchPosition::SearchApi { from: next },
        ))
    } else {
        None
    };
    Ok(Page {
        truncated: false,
        items,
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

/// Whether this search runs on the Graph Search API lane: unscoped, non-blank
/// text, default mailbox. Asked of a first page and again of a Search API
/// continuation, so the lane never depends on the cursor alone.
fn graph_search_api_supported(account: &GraphAccount, request: &EventSearchRequest) -> bool {
    request.calendar_id.is_none()
        && !request.query.trim().is_empty()
        && account.mailboxes.primary().uses_default_mailbox()
}

async fn get_event_page<T: serde::de::DeserializeOwned>(
    account: &GraphAccount,
    url: &crate::origin::AdmittedUrl,
    operation: AccountOperation,
) -> Result<ODataCollection<T>, AccountError> {
    account
        .mailboxes
        .primary()
        .get_prefer(Resource::Outlook, url, EVENT_TIMEZONE_PREFER)
        .await
        .map_err(|error| into_error(error, operation))
}

fn calendar_from_graph(calendar: GraphCalendar) -> Calendar {
    let can_edit = calendar.can_edit.unwrap_or(true);
    Calendar {
        id: CalendarId(calendar.id.clone()),
        native_id: calendar.id.clone(),
        name: calendar.name.unwrap_or(calendar.id.clone()),
        color: None,
        provenance: CalendarProvenance {
            provider: ProtocolKind::Graph,
            native: calendar.id,
            calendar_native: None,
        },
        is_default: calendar.is_default_calendar.unwrap_or(false),
        can_create_events: can_edit,
        can_update_events: can_edit,
        can_delete_events: can_edit,
    }
}

fn event_from_graph(calendar_id: String, event: GraphEvent) -> CalendarEvent {
    let native = join_event_id(&calendar_id, &event.id);
    let self_response = rsvp_status(
        event
            .response_status
            .as_ref()
            .and_then(|status| status.get("response"))
            .and_then(Value::as_str),
    );
    let is_all_day = event.is_all_day.unwrap_or(false);
    let row_type = event.row_type.as_deref();
    let is_master = graph_row_is_master(row_type, event.recurrence.is_some());
    let series_zone = shown_series_zone(&event);
    let project = |time: GraphDateTime| shown_bound(time, is_all_day, series_zone.as_ref());
    let start = event.start.map(project).unwrap_or_else(empty_time);
    let end = event
        .end
        .map(project)
        .filter(|time| !time.value().is_empty());
    let recurrence_id = event.original_start.as_deref().and_then(|original| {
        occurrence_key(
            original,
            &start,
            event.original_start_time_zone.as_deref(),
            is_all_day,
        )
    });
    // A row Graph types `seriesMaster` whose recurrence object is absent or
    // null is still a series, read like one whose pattern cannot be read: no
    // rule, `incomplete`, never a one-off, as the EWS lane reads a
    // `RecurringMaster` lacking its `Recurrence`.
    let projection = match &event.recurrence {
        Some(recurrence) => Some(project_graph_rule(recurrence)),
        None => is_master.then_some(SeriesProjection::Unreadable),
    };
    let is_instance = graph_row_is_instance(row_type, event.original_start.is_some());
    // Outlook users expect a rescheduled meeting to replace its original
    // slot. Share the master's UID while keeping the instance's own row id
    // for operations and originalStart for matching the slot.
    let uid = if is_instance {
        event.series_master_id.filter(|id| !id.is_empty())
    } else {
        Some(event.id)
    };
    let instance_incomplete = is_instance && (uid.is_none() || recurrence_id.is_none());
    CalendarEvent {
        id: EventId(native.clone()),
        calendar_id: CalendarId(calendar_id.clone()),
        native_id: native.clone(),
        uid,
        version: event
            .change_key
            .as_deref()
            .map(super::inventory::graph_change_key_etag)
            .map(|tag| {
                bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::Graph,
                    bifrost_types::ObjectType::CalendarEvent,
                    tag.into_entity_tag(),
                )
            }),
        provenance: CalendarProvenance {
            provider: ProtocolKind::Graph,
            native,
            calendar_native: Some(calendar_id),
        },
        title: event.subject,
        description: event.body.and_then(|body| body.content),
        location: event.location.and_then(|location| location.display_name),
        start,
        // A missing or valueless `end` is no end, not an empty time.
        end,
        status: if event.is_cancelled.unwrap_or(false) {
            EventStatus::Cancelled
        } else {
            EventStatus::Confirmed
        },
        availability: availability(event.show_as.as_deref()),
        visibility: visibility(event.sensitivity.as_deref()),
        self_response,
        organizer: event.organizer.and_then(|recipient| {
            let email = recipient.email_address?;
            Some(EventOrganizer {
                address: CalendarAddress::Email(email.address?),
                name: email.name,
            })
        }),
        attendees: event
            .attendees
            .unwrap_or_default()
            .into_iter()
            .filter_map(attendee_from_graph)
            .collect(),
        // Microsoft Graph reminders are not projected onto the shared read
        // surface yet; other providers (CalDAV VALARM, JMAP alerts) supply
        // them.
        reminders: Vec::new(),
        recurrence: EventRecurrence {
            rrule: projection
                .as_ref()
                .and_then(SeriesProjection::rule)
                .map(str::to_string),
            incomplete: instance_incomplete
                || projection
                    .as_ref()
                    .is_some_and(SeriesProjection::incomplete),
            recurrence_id,
            ..EventRecurrence::default()
        },
        html_link: event.web_link,
        raw_ical: None,
    }
}

fn graph_event_from_create(event: &EventCreate) -> Result<GraphEventPatch, AccountError> {
    let recurrence = create_recurrence(event)
        .map_err(|refusal| refusal.into_account_error(AccountOperation::EventCreate))?;
    Ok(GraphEventPatch {
        subject: event.title.clone().map(Value::String),
        body: event.description.as_ref().map(|description| {
            json!(GraphBody {
                content_type: Some("text".to_string()),
                content: Some(description.clone()),
            })
        }),
        location: event.location.as_ref().map(|name| {
            json!(GraphLocation {
                display_name: Some(name.clone()),
            })
        }),
        start: Some(graph_time(&event.start, event.is_all_day())),
        end: Some(graph_time(&event.end, event.is_all_day())),
        is_all_day: Some(event.is_all_day()),
        show_as: Some(show_as(event.availability).to_string()),
        sensitivity: Some(sensitivity(event.visibility).to_string()),
        attendees: non_empty(event.attendees.iter().map(graph_attendee)),
        recurrence: recurrence.map(Some),
    })
}

impl RecurrenceRefusal {
    pub(crate) fn into_account_error(self, operation: AccountOperation) -> AccountError {
        match self {
            Self::Unsupported(message) => unsupported_error(operation, message),
            Self::Malformed { field, message } => {
                graph_error::invalid_argument_account_error(operation, field, message)
            }
        }
    }
}

fn create_recurrence(event: &EventCreate) -> Result<Option<GraphRecurrence>, RecurrenceRefusal> {
    validate_recurrence(&event.recurrence)?;
    let Some(rrule) = event.recurrence.rrule.as_deref() else {
        return Ok(None);
    };
    let rule = graph_recurrence_rule(rrule)?;
    let anchor = RecurrenceAnchor::from_event_time(&event.start)?;
    rule.anchored(&anchor).map(Some)
}

/// Refuse the recurrence parts Graph has no field for, and an RRULE it
/// cannot take, before any payload is built.
///
/// Graph's `patternedRecurrence` is a pattern plus a range, nothing else.
/// RDATE's extra occurrences have no carrier at all, and EXDATE exists in
/// Graph only as occurrences deleted after the series is written, which a
/// single create or patch cannot do. Dropping either writes a different series
/// than the one asked for.
fn validate_recurrence(recurrence: &EventRecurrence) -> Result<(), RecurrenceRefusal> {
    validate_recurrence_dates(recurrence)?;
    if let Some(rrule) = recurrence.rrule.as_deref() {
        graph_recurrence_rule(rrule)?;
    }
    Ok(())
}

/// The update's pre-fetch check: what `validate_recurrence` refuses, except a
/// rule that is well formed and only unwritable. That one may be an echo of
/// the rule the consumer read for a series Graph holds in a shape this
/// writer does not produce, which the update leaves untouched rather than
/// refuses, and only the fetched event can tell.
fn prevalidate_patch_recurrence(recurrence: &EventRecurrence) -> Result<(), RecurrenceRefusal> {
    validate_recurrence_dates(recurrence)?;
    match recurrence.rrule.as_deref().map(graph_recurrence_rule) {
        Some(Err(refusal @ RecurrenceRefusal::Malformed { .. })) => Err(refusal),
        _ => Ok(()),
    }
}

fn validate_recurrence_dates(recurrence: &EventRecurrence) -> Result<(), RecurrenceRefusal> {
    if !recurrence.rdate.is_empty() {
        return Err(unexpressible(
            "Graph recurrence has no RDATE: extra occurrences cannot be written",
        ));
    }
    if !recurrence.exdate.is_empty() {
        return Err(unexpressible(
            "Graph recurrence has no EXDATE: an occurrence is removed by deleting it once the \
             series exists",
        ));
    }
    Ok(())
}

/// What `update` learned about the event it is patching.
#[derive(Debug, Default, Clone, Copy)]
struct CurrentSeries<'a> {
    /// The event's recurrence as Graph holds it; `None` for a one-off or an
    /// occurrence.
    recurrence: Option<&'a GraphRecurrence>,
    /// The event's `originalStartTimeZone`.
    time_zone: Option<&'a str>,
    /// The event's start as fetched, which a recurrence-only patch reads the
    /// series' time of day from.
    start: Option<&'a GraphDateTime>,
    /// The event's `isAllDay` as fetched.
    is_all_day: Option<bool>,
    /// The fetched bounds a one-bound patch is ordered against, present only
    /// when the write is guarded by the snapshot they were read from.
    stored_bounds: Option<StoredBounds<'a>>,
    /// The event's Graph `type` as fetched (`seriesMaster`, `occurrence`,
    /// ...), `None` when Graph did not say.
    row_type: Option<&'a str>,
    /// The fetched start as the read projection shows it (`shown_bound`): a
    /// patch start equal to it, in the stored mode, is a copied read, not a
    /// move.
    shown_start: Option<&'a EventTime>,
    /// A copied timed start `update` left off the wire (see
    /// `drop_unwritable_echoes`). It decides as a copied start does: an echoed
    /// rule stays an echo, and a replacement with no stored anchor dates from
    /// it. On an event that does not recur yet it is dated in the event's own
    /// zone, which the range then carries, never on the UTC clock the read
    /// spelled it in.
    unsent_copy: Option<&'a EventTime>,
    /// The civil date of an all-day event's first day, as its own clock
    /// shows it (`read_all_day_clock`). An all-day series is dated only from
    /// this, never from `start`, whose UTC projection need not show the
    /// civil date Graph holds.
    civil_start: CivilStart,
}

/// What `update` knows of an all-day event's civil first date.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum CivilStart {
    /// Not established, and not to be asked for: the event is timed, or the
    /// read on its own clock could not establish the date.
    #[default]
    Unavailable,
    /// Not read yet. A plan that needs the date stops with
    /// `PatchPlanError::NeedsCivilStart`, and `update` reads the event on
    /// its own clock and plans again.
    Unread,
    /// The date the event's own clock shows.
    Known(jiff::civil::Date),
}

/// Why planning a patch stopped.
#[derive(Debug)]
enum PatchPlanError {
    /// The patch is refused.
    Refused(AccountError),
    /// The plan needs an all-day series' civil first date, which is
    /// `CivilStart::Unread`. Provisional by construction: it is raised only
    /// at the point the date is consumed, so planning again with the date
    /// (or with it `Unavailable`) settles it.
    NeedsCivilStart,
}

impl From<AccountError> for PatchPlanError {
    fn from(error: AccountError) -> Self {
        Self::Refused(error)
    }
}

impl From<RecurrenceRefusal> for PatchPlanError {
    fn from(refusal: RecurrenceRefusal) -> Self {
        Self::Refused(refusal.into_account_error(AccountOperation::EventUpdate))
    }
}

/// The fetched event's bounds, as Graph projected them in UTC.
#[derive(Debug, Clone, Copy)]
struct StoredBounds<'a> {
    start: Option<&'a GraphDateTime>,
    end: Option<&'a GraphDateTime>,
}

/// The instant a serialized Graph time names, or `None` when this crate
/// cannot establish the one Graph will read: a zone it cannot resolve
/// (an unmapped Windows id, `tzone://Microsoft/Custom`), or a wall clock in a
/// daylight-saving fold or gap, which Graph may resolve differently. A
/// Windows id resolves through its canonical IANA row, the zone Graph reads.
fn wire_instant(time: &GraphDateTime) -> Option<jiff::Timestamp> {
    let value = EventTime::from_observed(time.date_time.clone()?, time.time_zone.clone());
    match value.kind() {
        bifrost_types::EventTimeKind::Offset(at) => Some(at),
        bifrost_types::EventTimeKind::Zoned(local) => {
            crate::calendar::time_zone::resolve_time_zone(value.timezone()?)?
                .to_ambiguous_timestamp(local)
                .unambiguous()
                .ok()
        }
        _ => None,
    }
}

/// A timed patch moving one bound, ordered against the other bound as
/// stored. The sent value is judged as it goes on the wire (mode conversion
/// and Windows zone mapping applied), and only an inversion both sides
/// establish is refused, as `Request(Malformed)` like an inverted pair: an
/// Outlook user cannot drag an end before its start, and Graph would refuse
/// the write anyway. Anything this crate cannot resolve is left to Graph.
fn reject_inverted_one_bound(
    start: Option<&GraphDateTime>,
    end: Option<&GraphDateTime>,
    stored: StoredBounds<'_>,
) -> Result<(), AccountError> {
    let (start, end) = match (start, end) {
        (Some(start), None) => (Some(start), stored.end),
        (None, Some(end)) => (stored.start, Some(end)),
        _ => return Ok(()),
    };
    if let (Some(start), Some(end)) = (start.and_then(wire_instant), end.and_then(wire_instant))
        && end < start
    {
        return Err(graph_error::invalid_argument_account_error(
            AccountOperation::EventUpdate,
            "end",
            "Graph event end must follow start in the same time domain",
        ));
    }
    Ok(())
}

impl CurrentSeries<'_> {
    /// The anchor of a rule replacing this series' rule without moving its
    /// start: the series' first date and the clock it keeps, in the stored
    /// mode (a startless patch cannot change the mode;
    /// `graph_event_from_patch` refuses that). A timed series is dated from
    /// the fetched event start, the rule's DTSTART
    /// (`RecurrenceAnchor::of_stored_start`). An all-day series is dated only
    /// from its civil date read on its own clock (`civil_start`), never from
    /// the UTC-projected start: a calendar in UTC+14 shows a Tuesday series
    /// as Monday, and an Outlook user changing such a series' pattern
    /// expects it judged and anchored on the Tuesday they see. While that
    /// date is unread this asks for it (`NeedsCivilStart`); where it cannot
    /// be read, or where the range is read on a clock other than the one the
    /// date was read on (an explicit `recurrenceTimeZone` that is not the
    /// event's own zone, so the event's date need not be the range's), the
    /// answer is `None` and a date-needing write asks for a restated start.
    /// Also `None` when a timed start cannot be decoded, or the series holds
    /// no range and its date cannot be proved (see below).
    ///
    /// Called only where the date is consumed: an echo, a clear, a `COUNT`
    /// or a later end never needs it, and must not cost a second read.
    fn start_anchor(&self) -> Result<Option<RecurrenceAnchor>, PatchPlanError> {
        let stored_all_day = self.is_all_day.unwrap_or(false);
        let range = self
            .recurrence
            .and_then(|recurrence| recurrence.range.as_ref());
        let zone = self.zone();
        if stored_all_day {
            let own = self
                .time_zone
                .and_then(crate::calendar::time_zone::resolve_time_zone);
            let Some(own) = own else {
                return Ok(None);
            };
            let zone_name = match range {
                // The range's own zone stands, as for a timed series; the
                // date read on the event's clock names the range start only
                // where that is the clock the range is read on.
                Some(range) => {
                    let same_clock = range.recurrence_time_zone.as_deref().is_none_or(|name| {
                        crate::calendar::time_zone::resolve_time_zone(name)
                            .is_some_and(|range_zone| range_zone == own)
                    });
                    if !same_clock {
                        return Ok(None);
                    }
                    range.recurrence_time_zone.clone()
                }
                // A master with no range: its date was read on the zone it
                // was created in, which is written on the new range.
                None => match zone.name.clone() {
                    Some(name) => Some(name),
                    None => return Ok(None),
                },
            };
            return match self.civil_start {
                CivilStart::Known(date) => Ok(Some(RecurrenceAnchor::of_civil_date(
                    &zone, zone_name, date,
                ))),
                CivilStart::Unread => Err(PatchPlanError::NeedsCivilStart),
                CivilStart::Unavailable => Ok(None),
            };
        }
        let zone_name = match range {
            // The event's start is not moving, so Graph's own reading of the
            // range stands: only a range zone it already holds is sent back,
            // never one inferred from `originalStartTimeZone`.
            Some(range) => range.recurrence_time_zone.clone(),
            // A master with no range (or no recurrence object at all) has no
            // reading of Graph's to keep. Its start is dated in the zone it
            // was created in, and that zone is written on the new range so
            // Graph reads `startDate` on the clock it was dated on, rather
            // than refusing a rule an Outlook user re-sets on such a series.
            // A timed start with no resolvable zone has no date to give, and
            // an unreported `isAllDay` proves neither mode: both stay
            // refused, and a restated start anchors.
            None if self.is_all_day != Some(false) || zone.zone.is_none() => return Ok(None),
            None => match zone.name.clone() {
                Some(name) => Some(name),
                None => return Ok(None),
            },
        };
        let Some(start) = self.start else {
            return Ok(None);
        };
        let Some(value) = start.date_time.as_deref() else {
            return Ok(None);
        };
        Ok(RecurrenceAnchor::of_stored_start(
            &zone,
            zone_name,
            (value, start.time_zone.as_deref()),
        ))
    }

    /// The clock a timed `UNTIL` is placed with on this series as it is
    /// kept (an echo, a range edit): midnight in the series zone for an
    /// all-day series, which needs no date and so no read on its own clock,
    /// else the timed start anchor's clock.
    fn stored_clock(&self) -> Option<UntilClock> {
        if self.is_all_day.unwrap_or(false) {
            return Some(UntilClock::all_day(&self.zone()));
        }
        // A timed anchor never asks for the civil date.
        self.start_anchor()
            .ok()
            .flatten()
            .map(|anchor| anchor.clock)
    }

    /// Whether the event is a series master: Graph's `type` when it names
    /// one, else whether a recurrence object came back.
    fn is_master(&self) -> bool {
        graph_row_is_master(self.row_type, self.recurrence.is_some())
    }

    /// The zone the series recurs in: the range's `recurrenceTimeZone`, else
    /// the event's `originalStartTimeZone`.
    fn zone(&self) -> SeriesZone {
        let range_zone = self
            .recurrence
            .and_then(|recurrence| recurrence.range.as_ref())
            .and_then(|range| range.recurrence_time_zone.as_deref());
        SeriesZone::new(range_zone, self.time_zone)
    }
}

/// The recurrence write a patch makes: `None` leaves it alone, `Some(None)`
/// clears it (`"recurrence": null`), `Some(Some(_))` writes a series.
///
/// Graph's `recurrenceRange.startDate` must be the series' local start date.
/// A patch carrying `start` supplies it. Without one, an event that already
/// recurs either gets back the rule it reads (an echo: the recurrence is left
/// out and Graph keeps its own range) or has its rule replaced from the
/// fetched event start, the rule's DTSTART, never from a stored range start
/// that may lie before it. An event that does not recur yet has no
/// such date, and its UTC-normalised `start` can sit on a different calendar
/// day than the local one Graph wants, so that patch is refused as
/// `Unsupported` rather than anchored on a guessed date.
///
/// A patch that moves `start` on a recurring event without restating the
/// recurrence re-sends the event's own recurrence with the range start moved
/// along, so the range never disagrees with the event it belongs to.
///
/// `start` is the patch's start as it is emitted, in the patch's effective
/// all-day mode. On an event that already recurs its date is taken in the
/// series zone and that zone is written on the range (see
/// `RecurrenceAnchor::in_series_zone`); only an event that does not recur yet
/// is anchored on the start's own date.
///
/// `echoed` is a patch start that copies the read (see `CurrentSeries::
/// shown_start`); it is passed instead of `start`, never beside it. A copied
/// start moves nothing: an Outlook user editing a series' title from a full
/// read copy expects its schedule kept, and re-dating the range on the event
/// start would discard a range Graph holds earlier than the first meeting,
/// shifting the interval phase or a `COUNT` origin. So the series is not
/// restarted, a restated rule is matched against the stored one as a startless
/// patch's is, and a replacement anchors on the stored start; the copied start
/// anchors only where a startless patch would be refused for want of one.
fn patch_recurrence(
    patch: &EventPatch,
    start: Option<&EventTime>,
    echoed: Option<&EventTime>,
    series: CurrentSeries<'_>,
) -> Result<Option<Option<GraphRecurrence>>, PatchPlanError> {
    let operation = AccountOperation::EventUpdate;
    // A timed one-off can use its supplied start directly. A copied all-day
    // start needs the event's own civil clock, just like a series master.
    let copied_all_day_start = series.is_all_day == Some(true)
        && (series.unsent_copy.is_some() || (series.stored_bounds.is_some() && echoed.is_some()));
    let (start, echoed) = if series.is_master() || copied_all_day_start {
        (start, echoed)
    } else if start.is_none() && series.unsent_copy.is_some() {
        (None, None)
    } else {
        (start.or(echoed), None)
    };
    // Keeping the series (an echo, a range edit) needs only the clock a
    // timed `UNTIL` is placed with; the series' first date is asked for
    // (`start_anchor`) only where it is consumed.
    let stored_clock = series.stored_clock();
    if let Some(end) = patch.end_edit() {
        // Outlook users changing when a series stops expect its pattern and
        // count origin kept, even when the pattern has no shared projection.
        let stored = series
            .recurrence
            .filter(|stored| stored.pattern.is_some() && stored.range.is_some())
            .ok_or_else(|| {
                unsupported_error(
                    operation,
                    "Graph recurrence end edits need a stored pattern and range".to_string(),
                )
            })?;
        let end = match end.kind() {
            RecurrenceEndKind::Never => RangeEnd::NoEnd,
            RecurrenceEndKind::Count(count) => RangeEnd::Count(count),
            RecurrenceEndKind::Until(until) => {
                RangeEnd::Until(stored_until_end(until, stored, stored_clock.as_ref())?)
            }
            _ => {
                return Err(unsupported_error(
                    operation,
                    "Unsupported Graph recurrence end".to_string(),
                )
                .into());
            }
        };
        return Ok(Some(Some(stored_range_moved(stored, end, || {
            series.start_anchor()
        })?)));
    }
    let rule = if let Some(rule) = patch.rule_edit() {
        // An authored Rule requests replacement even when its text matches
        // the projection of the series Graph holds.
        compile_recurrence_rule(rule)?
    } else {
        let Some(requested) = patch.recurrence_write() else {
            return Ok(restarted_series(start, series)?.map(Some));
        };
        validate_recurrence_dates(requested)?;
        let Some(rrule) = requested.rrule.as_deref() else {
            // `recurrence_write` yields an empty recurrence only for
            // `RecurrenceEdit::Clear`: the event becomes a one-off again.
            return Ok(Some(None));
        };
        // The rule the consumer read, sent back with no start: the series stays
        // as Graph holds it (see `match_stored_rule`). Decided before the rule is
        // compiled, since Graph may hold a series in a shape this writer would
        // refuse to produce. A timed `UNTIL` is judged against the same clock a
        // replacement would be compiled on. The shown rule of a series read
        // inexactly, with only its range changed, keeps the stored pattern rather
        // than compiling the lossy rule over it.
        if start.is_none()
            && let Some(stored) = series.recurrence
        {
            match match_stored_rule(rrule, stored, stored_clock.as_ref())? {
                StoredRuleMatch::Echo => return Ok(None),
                StoredRuleMatch::RangeEdit(end) => {
                    return Ok(Some(Some(stored_range_moved(stored, end, || {
                        series.start_anchor()
                    })?)));
                }
                StoredRuleMatch::Replace => {}
            }
        }
        // A recurrence read `incomplete` (an inexact pattern) is honoured above as
        // the echo or range edit it is against the series Graph holds. Compiled
        // as a replacement it would write the lossy shown rule over whatever
        // series this patch lands on, a later or a different one than the read it
        // was copied from, so it is refused: a caller replacing the pattern sends
        // a recurrence it built, which is not marked incomplete.
        if requested.incomplete {
            return Err(unsupported_error(
                operation,
                "Graph recurrence copied from an incomplete read can only be sent back unchanged or \
                 with a new end; replacing the series needs a complete recurrence"
                    .to_string(),
            )
            .into());
        }
        graph_recurrence_rule(rrule)?
    };
    // A master Graph types as one recurs even when its recurrence object
    // came back missing: it is anchored like any series, never refused as a
    // one-off.
    let anchor = match (start, series.is_master()) {
        (Some(start), true) => RecurrenceAnchor::in_series_zone(start, &series.zone())?,
        (Some(start), false) => RecurrenceAnchor::from_event_time(start)?,
        // A copied start anchors a timed master only. An all-day copy shows
        // the UTC projection's date, which need not be the civil one: the
        // very date `start_anchor` refuses to anchor on. It reaches here
        // whenever `update` could not leave the copy off the wire (a caller
        // version naming an older read), so it is refused here too.
        (None, true) => match (series.start_anchor()?, echoed) {
            (Some(anchor), _) => anchor,
            (None, Some(echoed)) if !series.is_all_day.unwrap_or(false) => {
                RecurrenceAnchor::in_series_zone(echoed, &series.zone())?
            }
            _ => {
                return Err(unsupported_error(
                    operation,
                    "Graph recurrence replacement needs the event's start date in the series' \
                     time zone, which could not be read: restate the start in the same patch"
                        .to_string(),
                )
                .into());
            }
        },
        (None, false) if copied_all_day_start => {
            series.start_anchor()?.ok_or_else(|| {
                unsupported_error(
                    operation,
                    "Graph recurrence on an all-day event needs its civil start date: restate the start in the same patch"
                        .to_string(),
                )
            })?
        }
        // A one-off gaining a rule from a full read copy: its start, spelled
        // on the UTC clock, stays off the wire, and the rule is dated in the
        // zone the event keeps, which the range names. An Outlook user making
        // a 09:00 New York meeting weekly expects 09:00 New York after the
        // clocks change, not a series on the UTC clock. A zone this crate
        // cannot resolve and send back leaves no clock to date it on.
        (None, false) => {
            let Some(copy) = series.unsent_copy else {
                return Err(unsupported_error(
                    operation,
                    "Graph recurrence on an event that does not recur yet needs start in the same \
                     patch: the range start is the event's local start date"
                        .to_string(),
                )
                .into());
            };
            let zone = series.zone();
            if zone.zone.is_none() || zone.name.is_none() {
                return Err(unsupported_error(
                    operation,
                    "Graph recurrence on an event that does not recur yet needs the event's own \
                     time zone, which could not be resolved: restate the start in that zone"
                        .to_string(),
                )
                .into());
            }
            RecurrenceAnchor::in_series_zone(copy, &zone)?
        }
    };
    Ok(Some(Some(rule.anchored(&anchor)?)))
}

/// The stored recurrence with only its range end rewritten to `end`. The
/// pattern, range start and zone go back as Graph holds them. The range
/// kind and both terminal fields are set together, whatever the stored range
/// held, the unused one cleared as a compiled rule leaves it. A `COUNT` is
/// counted by Graph from the kept range start, the origin the shown `COUNT`
/// was read from, so it means what the consumer read; neither it nor `NoEnd`
/// can exclude the first occurrence. An `endDate` is checked against the
/// stored `startDate`, the range being sent; an end before the event start is
/// refused too, since the event start is the series' first occurrence and
/// such an end would leave it none. Only a pattern this crate can read proves
/// the range otherwise empty.
///
/// `anchor` yields the series' first date (`CurrentSeries::start_anchor`).
/// It is asked for only by an `endDate` that does not move a stored end
/// later, the one case that consumes the date, so a `COUNT`, `NoEnd` or later
/// end on an all-day series never costs a read on its own clock.
fn stored_range_moved(
    stored: &GraphRecurrence,
    end: RangeEnd,
    anchor: impl FnOnce() -> Result<Option<RecurrenceAnchor>, PatchPlanError>,
) -> Result<GraphRecurrence, PatchPlanError> {
    let mut recurrence = stored.clone();
    // The whole value is read, not a date prefix: the stored start goes back
    // on the wire as it is.
    let range_start = recurrence
        .range
        .as_ref()
        .and_then(|range| range.start_date.as_deref())
        .and_then(|value| value.parse::<jiff::civil::Date>().ok())
        .ok_or_else(|| {
            unexpressible(
                "Graph recurrence end cannot be changed on a series whose range start could not \
                 be read",
            )
        })?;
    let (kind, end_date, count) = match end {
        RangeEnd::Until(end) => {
            if end < range_start {
                return Err(malformed_rrule(format!(
                    "Graph recurrence UNTIL ends on {end}, before the series starts on \
                     {range_start}"
                ))
                .into());
            }
            // Only an `endDate` range's end is a stored end: Graph fills the
            // field with a placeholder on the other kinds.
            let stored_end = recurrence
                .range
                .as_ref()
                .filter(|range| range.kind.as_deref() == Some("endDate"))
                .and_then(|range| range.end_date.as_deref())
                .and_then(parse_start_date);
            // Without a datable event start the first occurrence is unknown,
            // and a pattern this crate cannot read may put it past the range
            // start, so an end moved earlier, or put on a series that had
            // none, could leave the series empty. Moving a stored end later
            // keeps a range Graph already holds valid.
            // A range already empty from its own start needs no first date
            // to refuse (any first date only narrows it), so the date, which
            // may cost a second read, is not asked for.
            let empty_from_range_start = recurrence
                .pattern
                .as_ref()
                .is_some_and(|pattern| range_provably_empty(pattern, range_start, end));
            let first = if empty_from_range_start
                || stored_end.is_some_and(|stored_end| end >= stored_end)
            {
                range_start
            } else {
                match anchor()? {
                    Some(anchor) => anchor.start.max(range_start),
                    None => {
                        return Err(unexpressible(
                            "Graph recurrence end cannot be moved earlier, or added, on a series \
                             whose start could not be read",
                        )
                        .into());
                    }
                }
            };
            if end < first {
                return Err(malformed_rrule(format!(
                    "Graph recurrence UNTIL ends on {end}, before the series starts on {first}"
                ))
                .into());
            }
            if let Some(pattern) = recurrence.pattern.as_ref()
                && range_provably_empty(pattern, first, end)
            {
                return Err(unexpressible(format!(
                    "Graph recurrence from {first} to {end} holds no date its pattern selects"
                ))
                .into());
            }
            ("endDate", Some(end.to_string()), None)
        }
        RangeEnd::Count(count) => ("numbered", None, Some(count)),
        RangeEnd::NoEnd => ("noEnd", None, None),
    };
    if let Some(range) = recurrence.range.as_mut() {
        range.kind = Some(kind.to_string());
        range.end_date = end_date;
        range.number_of_occurrences = count;
    }
    Ok(recurrence)
}

/// The event's own recurrence with its range start moved to the patch's new
/// `start`, or `None` when the patch moves no start or the event does not
/// recur. The moved start is read by the same rule as an explicit
/// recurrence's anchor, so a value that is not a date is refused here too,
/// and its date is taken in the series zone, which is written on the range so
/// it survives the start being sent in another zone. The pattern is kept as
/// Graph holds it.
fn restarted_series(
    start: Option<&EventTime>,
    series: CurrentSeries<'_>,
) -> Result<Option<GraphRecurrence>, PatchPlanError> {
    let (Some(start), Some(current)) = (start, series.recurrence) else {
        return Ok(None);
    };
    let anchor = RecurrenceAnchor::in_series_zone(start, &series.zone())?;
    let mut recurrence = current.clone();
    let Some(range) = current.range.as_ref() else {
        return Ok(None);
    };
    // A start moved past a series' end date would leave a range ending
    // before it begins. It is refused on `start`, not repaired by moving the
    // end along: the end is a date the user chose, and moving it could add
    // meetings past it, while an Outlook user moving a series start past its
    // "end by" date is asked to change the end. The caller can restate the
    // recurrence with a later end in the same patch. A stored end this crate
    // cannot read is sent back as Graph holds it, since it is no evidence of
    // an inversion.
    let stored_end = (range.kind.as_deref() == Some("endDate"))
        .then(|| range.end_date.as_deref().and_then(parse_start_date))
        .flatten();
    if let Some(end) = stored_end
        && end < anchor.start
    {
        return Err(RecurrenceRefusal::Malformed {
            field: "start",
            message: format!(
                "the moved start falls on {}, past the series end date {end}: restate the \
                 recurrence with a later end",
                anchor.start
            ),
        }
        .into());
    }
    // A start moved inside the range can still leave no date the pattern
    // selects before the end (a Monday-only series moved to a Tuesday with a
    // Wednesday end). Refused on `start` for the same reason as a move past
    // the end; only a pattern this crate can read proves the range empty.
    if let (Some(end), Some(pattern)) = (stored_end, recurrence.pattern.as_ref())
        && range_provably_empty(pattern, anchor.start, end)
    {
        return Err(RecurrenceRefusal::Malformed {
            field: "start",
            message: format!(
                "the moved start falls on {}, leaving no occurrence before the series end date \
                 {end}: choose a start with an occurrence or restate the recurrence",
                anchor.start
            ),
        }
        .into());
    }
    // A start moved onto a date the kept pattern cannot select (a Monday
    // series moved to a Tuesday) would be written with that meeting dropped,
    // Graph beginning at the next pattern date, and the start and the rule
    // would disagree. Refused on `start` as the caller's malformed move, as
    // every provider refuses it: an Outlook user moving one series' start
    // onto another weekday restates the pattern with it. Judged against the
    // series' first meeting (the stored event start, not `range.startDate`,
    // which may lie before it), and only where that meeting was itself on
    // the pattern, so an already unsynchronized series is not refused for a
    // disagreement it held before the move. The stored start is asked for
    // only once the move is off the pattern (on an all-day series it is the
    // civil date read on the event's own clock, never the UTC projection,
    // which could make an on-pattern Tuesday series look unsynchronized and
    // let the move through). Where it cannot be established, whether the
    // disagreement is the caller's is unknown, so the move is `Unsupported`
    // rather than blamed on the caller: restating the recurrence beside the
    // move writes it.
    if let Some(pattern) = recurrence.pattern.as_ref()
        && pattern_may_admit(pattern, anchor.start) == Some(false)
    {
        let Some(stored) = series.start_anchor()? else {
            return Err(unsupported_error(
                AccountOperation::EventUpdate,
                format!(
                    "the moved start falls on {}, which the series' repeat pattern does not \
                     select, and the series' own first date could not be read to tell whether it \
                     already disagreed: restate the recurrence with the move",
                    anchor.start
                ),
            )
            .into());
        };
        if pattern_may_admit(pattern, stored.start) != Some(false) {
            return Err(RecurrenceRefusal::Malformed {
                field: "start",
                message: format!(
                    "the moved start falls on {}, which the series' repeat pattern does not \
                     select: move the start onto the pattern or restate the recurrence",
                    anchor.start
                ),
            }
            .into());
        }
    }
    let Some(range) = recurrence.range.as_mut() else {
        return Ok(None);
    };
    range.start_date = Some(anchor.start.to_string());
    range.recurrence_time_zone = anchor.zone_name;
    Ok(Some(recurrence))
}

/// `plan_event_patch` for a series whose civil start is never `Unread`, as
/// every test-built `CurrentSeries` is.
#[cfg(test)]
fn graph_event_from_patch(
    patch: &EventPatch,
    series: CurrentSeries<'_>,
) -> Result<GraphEventPatch, AccountError> {
    plan_event_patch(patch, series).map_err(|error| match error {
        PatchPlanError::Refused(error) => error,
        PatchPlanError::NeedsCivilStart => panic!("the series leaves its civil start unread"),
    })
}

/// The PATCH body for `patch` against the fetched event `series`. Every
/// refusal decidable from the patch and the fetch alone is made before the
/// recurrence is planned, so a plan stopping for the civil start
/// (`PatchPlanError::NeedsCivilStart`) never hides one behind the read it
/// asks for.
fn plan_event_patch(
    patch: &EventPatch,
    series: CurrentSeries<'_>,
) -> Result<GraphEventPatch, PatchPlanError> {
    // Effective all-day flag for the time emission. With no explicit
    // `is_all_day`, a date-only start/end value infers all-day. The same
    // value must then drive both the `start`/`end` dateTime shape AND the
    // top-level `isAllDay` field: if `graph_time` writes a midnight
    // `dateTime` (the all-day shape) while `isAllDay` stays unset, Graph
    // keeps a previously-timed event timed at midnight instead of
    // converting it to all-day.
    // An empty `end` says "no end" (see `reject_unusable_write_times`): on a
    // patch it leaves the stored end alone, so it is dropped here before it
    // can drive the all-day inference or be sent as `dateTime: ""`.
    let end = patch.end.as_ref().filter(|time| !is_blank_time(time));
    let requested_all_day = patch.is_all_day.or_else(|| {
        patch
            .start
            .as_ref()
            .map(EventTime::is_all_day)
            .or_else(|| end.map(EventTime::is_all_day))
    });
    // The fetched item's own mode, read as timed when Graph omits it, which
    // is how the read projection showed it to the consumer.
    let stored_all_day = series.is_all_day.unwrap_or(false);
    let both_bounds = patch.start.is_some() && end.is_some();
    // A mode change needs both bounds on the wire: Graph wants an all-day
    // event's start and end at midnight in one zone, and turning one timed
    // leaves its clocks unsaid. Synthesizing the missing bound from the
    // fetched event would choose a zone, a span and (on a series) a range
    // anchor nobody chose, and the UTC-projected read of a stored all-day
    // bound does not establish its civil date. So a partial conversion is
    // `Unsupported`, as on Google: the patch is valid shared input another
    // provider applies, and an Outlook editor holds both bounds while the
    // user toggles "All day" and can restate them.
    if !both_bounds
        && let Some(requested) = requested_all_day
        && requested != stored_all_day
    {
        return Err(unsupported_error(
            AccountOperation::EventUpdate,
            "Graph event all-day/timed change needs both start and end in the same patch"
                .to_string(),
        )
        .into());
    }
    let effective_all_day = requested_all_day.unwrap_or(stored_all_day);
    // One all-day bound in the stored all-day mode is refused for the same
    // reason: Graph wants both at midnight in one zone, and neither the
    // untouched bound's zone nor (from the UTC-projected read) its civil date
    // is known here, so the sent date could name another zone or an empty
    // range. Under a guarded write `update` first completes such a patch
    // into a pair read on the event's own clock (`complete_one_all_day_bound`),
    // so this refuses only what that cannot establish; the caller then
    // restates both bounds, as for a mode change.
    if effective_all_day && (patch.start.is_some() != end.is_some()) {
        return Err(unsupported_error(
            AccountOperation::EventUpdate,
            "Graph all-day event bounds must be changed together: send both start and end"
                .to_string(),
        )
        .into());
    }
    // The recurrence is anchored on the start as it is sent, after the
    // all-day conversion: a date sent as a timed midnight, or a timed value
    // sent as a date, sits on the date it is emitted with.
    let emitted_start = patch
        .start
        .as_ref()
        .map(|time| time.converted(effective_all_day));
    // A start equal to the one the read shows, written in the stored mode, is
    // a copied read (see `patch_recurrence`). Equality is on the shown value,
    // zone and attached instant included, so a start restated in another zone
    // or mode is a move even where it names the same instant.
    let start_echoed = effective_all_day == stored_all_day
        && patch.start.is_some()
        && patch.start.as_ref() == series.shown_start;
    let (moved_start, echoed_start) = if start_echoed {
        (None, emitted_start.as_ref())
    } else if patch.start.is_none() {
        (None, series.unsent_copy)
    } else {
        (emitted_start.as_ref(), None)
    };
    // `isAllDay` goes out only beside both bounds. A partial patch has been
    // checked to keep the stored mode, so restating the flag would only let a
    // conversion made between the fetch and this write be undone by a flag
    // alone; a metadata-only patch never flips the mode as a side effect.
    let is_all_day_out = both_bounds.then_some(effective_all_day);
    let start_out = patch
        .start
        .as_ref()
        .map(|time| graph_time(time, effective_all_day));
    let end_out = end.map(|time| graph_time(time, effective_all_day));
    if let Some(stored) = series.stored_bounds {
        reject_inverted_one_bound(start_out.as_ref(), end_out.as_ref(), stored)?;
    }
    let recurrence = patch_recurrence(patch, moved_start, echoed_start, series)?;
    Ok(GraphEventPatch {
        subject: patch.title.clone().map(|value| match value {
            Some(value) => Value::String(value),
            None => Value::Null,
        }),
        body: patch
            .description
            .as_ref()
            .map(|description| match description {
                Some(description) => json!(GraphBody {
                    content_type: Some("text".to_string()),
                    content: Some(description.clone()),
                }),
                None => Value::Null,
            }),
        location: patch.location.as_ref().map(|location| match location {
            Some(location) => json!(GraphLocation {
                display_name: Some(location.clone()),
            }),
            None => Value::Null,
        }),
        start: start_out,
        end: end_out,
        is_all_day: is_all_day_out,
        show_as: patch
            .availability
            .map(|availability| show_as(availability).to_string()),
        sensitivity: patch
            .visibility
            .map(|visibility| sensitivity(visibility).to_string()),
        // An empty list is sent as `[]`: it is how a patch clears every
        // attendee, and omitting it left the old attendees in place.
        attendees: patch
            .attendees
            .as_ref()
            .map(|attendees| attendees.iter().map(graph_attendee).collect()),
        recurrence,
    })
}

fn event_url(account: &GraphAccount, calendar_id: &str, event_id: &str) -> String {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let event = bifrost_net::url::encode_path_component(event_id);
    if calendar_id == MAILBOX_SCOPE {
        // Graph event ids are mailbox-unique; the mailbox-scoped path
        // resolves the hit without knowing its hosting calendar.
        format!("{prefix}/events/{event}")
    } else {
        format!(
            "{prefix}/calendars/{}/events/{event}",
            bifrost_net::url::encode_path_component(calendar_id),
        )
    }
}

fn event_search_path(prefix: &str, calendar_id: Option<&CalendarId>) -> String {
    if let Some(calendar_id) = calendar_id {
        let calendar = bifrost_net::url::encode_path_component(&calendar_id.0);
        format!("{prefix}/calendars/{calendar}/events")
    } else {
        format!("{prefix}/events")
    }
}

pub(super) fn join_event_id(calendar_id: &str, event_id: &str) -> String {
    super::foreign::GraphId::Event {
        calendar: calendar_id,
        event: event_id,
    }
    .encode()
}

fn split_event_id(
    value: &str,
    operation: AccountOperation,
) -> Result<(String, String), AccountError> {
    super::foreign::GraphId::parse_event(value)
        .and_then(|id| match id {
            super::foreign::GraphId::Event { calendar, event } => {
                Some((calendar.to_string(), event.to_string()))
            }
            _ => None,
        })
        // Every id this crate hands out carries the separator, so one without
        // it is caller input this crate never minted: `Request(Malformed)`,
        // not a capability Graph lacks.
        .ok_or_else(|| {
            graph_error::invalid_argument_account_error(
                operation,
                "event",
                "Graph event id is missing calendar id",
            )
        })
}

/// The clock the read projection shows a row's bounds on: a timed series
/// master's series clock, so the rule expands where Exchange expands it (on
/// the UTC clock the read's `Prefer` spells it in, a Monday 09:00 Oslo weekly
/// would sit an hour off every summer slot and a Monday 00:30 one would recur
/// on Sundays). A master whose recurrence object is missing is on that clock
/// too, by the zone it was created in. `None` for every other row, which is
/// shown as read.
fn shown_series_zone(event: &GraphEvent) -> Option<(String, jiff::tz::TimeZone)> {
    let is_master = graph_row_is_master(event.row_type.as_deref(), event.recurrence.is_some());
    if !is_master || event.is_all_day.unwrap_or(false) {
        return None;
    }
    series_projection_zone(
        event
            .recurrence
            .as_ref()
            .and_then(|recurrence| recurrence.range.as_ref())
            .and_then(|range| range.recurrence_time_zone.as_deref()),
        event.original_start_time_zone.as_deref(),
    )
}

/// A fetched bound as the read projection shows it (see `shown_series_zone`).
/// `update` compares a patch start against this to recognise a copied read.
fn shown_bound(
    time: GraphDateTime,
    is_all_day: bool,
    series_zone: Option<&(String, jiff::tz::TimeZone)>,
) -> EventTime {
    let time = event_time(time, is_all_day);
    match series_zone {
        Some((name, zone)) => on_series_clock(time, name, zone),
        None => time,
    }
}

fn event_time(time: GraphDateTime, is_all_day: bool) -> EventTime {
    let time = EventTime::from_observed(time.date_time.unwrap_or_default(), time.time_zone);
    if is_all_day {
        time.converted(true)
    } else {
        time
    }
}

/// The zone a timed series master is projected in, as its IANA name and
/// rules: the range's `recurrenceTimeZone`, else `originalStartTimeZone`
/// (the order the write side's `SeriesZone` dates the range in), the first
/// that resolves. An unresolvable range zone falls through to the creation
/// zone rather than to UTC because the master's occurrences carry only
/// `originalStartTimeZone` and are keyed on it: a fallback the occurrences
/// cannot see would put the master and its exceptions' keys on different
/// clocks. `None` when neither resolves; the master then stays on the clock
/// it was read on.
///
/// The IANA spelling is what a consumer expanding the rule can resolve; the
/// write side maps it back to the Windows id Graph takes.
fn series_projection_zone(
    range_zone: Option<&str>,
    original_zone: Option<&str>,
) -> Option<(String, jiff::tz::TimeZone)> {
    [range_zone, original_zone]
        .into_iter()
        .flatten()
        .find_map(series_zone_named)
}

fn series_zone_named(name: &str) -> Option<(String, jiff::tz::TimeZone)> {
    use crate::calendar::time_zone::{iana_zone_name, resolve_time_zone};
    let zone = resolve_time_zone(name)?;
    let name = if matches!(name, "UTC" | "Etc/UTC") {
        name
    } else {
        iana_zone_name(name)?
    };
    Some((name.to_string(), zone))
}

/// `time` as the wall clock on `zone` (named `name`) naming the same instant,
/// with that instant attached. The instant is taken from the bound as read:
/// an explicit offset's, or its wall clock resolved in the zone Graph reported
/// it in (UTC under the read's `Prefer`). A bound with no instant to move
/// (all-day, floating, a zone that does not resolve) is returned as read.
fn on_series_clock(time: EventTime, name: &str, zone: &jiff::tz::TimeZone) -> EventTime {
    if time.is_all_day() || time.timezone() == Some(name) {
        return time;
    }
    let at = time.resolved_instant().or_else(|| match time.kind() {
        bifrost_types::EventTimeKind::Zoned(local) => time
            .timezone()
            .and_then(crate::calendar::time_zone::resolve_time_zone)
            .and_then(|own| own.to_timestamp(local).ok()),
        _ => None,
    });
    match at {
        Some(at) => EventTime::zoned_at(zone.to_datetime(at), name, at),
        None => time,
    }
}

/// The shared recurrence key of an occurrence whose Graph `originalStart`
/// (an instant) is `original`, on its series' clock. A timed master is
/// projected in its series zone (`series_projection_zone`); an occurrence row
/// carries no range, so its key is on `originalStartTimeZone`, the series
/// zone it inherits, which is the clock the master projects to whenever the
/// master has no range zone of its own or names the same one. When that zone
/// does not resolve, the row's own projected start clock is the best evidence
/// left (UTC under the read's `Prefer`, the zone Graph sent on the Search
/// path), and a master whose zones all fail to resolve stays on that same UTC
/// clock.
///
/// Accepted limit: a master whose `recurrenceTimeZone` resolves and differs
/// from `originalStartTimeZone` expands on the range zone while its
/// occurrences key on the creation zone. Reading the range zone would take a
/// fetch of the master per occurrence, and which of the two clocks Exchange
/// expands such a series on is unverified, so the lookup would buy agreement
/// with a guess.
///
/// An all-day occurrence is the date its original start falls on in
/// `originalStartTimeZone`, the zone the series' midnight is in; read in UTC
/// instead, a midnight east of UTC would name the day before. `None` (with a
/// warning) when the instant has no key: an unparseable value, a clock that
/// does not resolve, the second pass of a fall-back hour.
fn occurrence_key(
    original: &str,
    start: &EventTime,
    original_zone: Option<&str>,
    is_all_day: bool,
) -> Option<OccurrenceKey> {
    let clock = original_zone
        .and_then(series_zone_named)
        .map(|(name, zone)| SeriesClock::named(name, Some(zone)))
        .unwrap_or_else(|| {
            SeriesClock::of_start(start, crate::calendar::time_zone::resolve_time_zone)
        });
    let at = original.parse::<jiff::Timestamp>().ok();
    let key = at.and_then(|at| {
        if is_all_day {
            let zone = original_zone
                .and_then(crate::calendar::time_zone::resolve_time_zone)
                .or_else(|| clock.zone().cloned())?;
            Some(OccurrenceKey::Date(zone.to_datetime(at).date()))
        } else {
            clock.key_of_instant(at).map(OccurrenceKey::DateTime)
        }
    });
    if key.is_none() {
        tracing::warn!(
            original_start = original,
            original_start_time_zone = original_zone,
            "Graph originalStart cannot be put on the series clock; recurrence_id left absent"
        );
    }
    key
}

fn graph_time(time: &EventTime, is_all_day: bool) -> GraphDateTime {
    let converted = time.converted(is_all_day);
    GraphDateTime {
        date_time: Some(if is_all_day {
            format!("{}T00:00:00.0000000", converted.value())
        } else {
            converted.value().to_owned()
        }),
        time_zone: Some(graph_time_zone(time.timezone())),
    }
}

fn graph_time_zone(timezone: Option<&str>) -> String {
    graph_time_zone_name(timezone).unwrap_or("UTC").to_string()
}

/// Refuse a timezone Graph cannot be sent, by what the refusal is about.
///
/// An IANA-shaped id (it has a `/`) missing from the outbound mapping may be a
/// perfectly real zone this crate simply has no Windows name for: the gap is
/// the client's, so it is `Unsupported`, not the caller's fault. A value that
/// is neither IANA-shaped nor a multi-word Windows id (`"foo"`, `""`) is not a
/// timezone name in any form this operation accepts: `Request(Malformed)`,
/// naming the field.
fn validate_graph_time_zone(
    timezone: Option<&str>,
    field: &'static str,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    match timezone {
        _ if graph_time_zone_name(timezone).is_some() => Ok(()),
        Some(value) if value.contains('/') => Err(unsupported_error(
            operation,
            "Graph event timezone is not in the outbound IANA-to-Windows mapping".to_string(),
        )),
        _ => Err(graph_error::invalid_argument_account_error(
            operation,
            field,
            "Graph event timezone is neither an IANA nor a Windows timezone id",
        )),
    }
}

fn empty_time() -> EventTime {
    EventTime::from_observed(String::new(), None)
}

fn attendee_from_graph(attendee: GraphAttendee) -> Option<EventAttendee> {
    let email = attendee.email_address?;
    Some(EventAttendee {
        address: CalendarAddress::Email(email.address?),
        name: email.name,
        role: if attendee.kind.as_deref() == Some("optional") {
            AttendeeRole::Optional
        } else if attendee.kind.as_deref() == Some("resource") {
            AttendeeRole::Resource
        } else {
            AttendeeRole::Required
        },
        status: rsvp_status(
            attendee
                .status
                .and_then(|status| status.response)
                .as_deref(),
        ),
    })
}

fn graph_attendee(attendee: &EventAttendee) -> GraphAttendee {
    GraphAttendee {
        email_address: Some(CalendarEmailAddress {
            // `reject_uri_attendees` runs before every caller builds a body.
            address: attendee.address.email().map(ToString::to_string),
            name: attendee.name.clone(),
        }),
        kind: Some(
            match attendee.role {
                // Graph has no information-only recipient. A create (a copied
                // meeting) keeps them on the invitation as optional; an edit
                // carrying the role is refused before this encoder runs.
                AttendeeRole::Optional | AttendeeRole::Informational => "optional",
                AttendeeRole::Resource => "resource",
                AttendeeRole::Required | AttendeeRole::Chair | AttendeeRole::Unknown => "required",
                _ => "required",
            }
            .to_string(),
        ),
        status: Some(GraphResponseStatus {
            response: Some(rsvp_value(attendee.status).to_string()),
        }),
    }
}

fn event_matches(event: &CalendarEvent, needle: &str) -> bool {
    needle.is_empty()
        || event
            .title
            .as_deref()
            .is_some_and(|value| contains(value, needle))
        || event
            .description
            .as_deref()
            .is_some_and(|value| contains(value, needle))
        || event
            .location
            .as_deref()
            .is_some_and(|value| contains(value, needle))
}

fn contains(value: &str, needle: &str) -> bool {
    value.to_ascii_lowercase().contains(needle)
}

fn availability(value: Option<&str>) -> EventAvailability {
    match value.unwrap_or_default() {
        "free" => EventAvailability::Free,
        "tentative" => EventAvailability::Tentative,
        "oof" => EventAvailability::OutOfOffice,
        "busy" | "workingElsewhere" => EventAvailability::Busy,
        _ => EventAvailability::Unknown,
    }
}

fn show_as(value: EventAvailability) -> &'static str {
    match value {
        EventAvailability::Free => "free",
        EventAvailability::Tentative => "tentative",
        EventAvailability::OutOfOffice => "oof",
        EventAvailability::Busy | EventAvailability::Unknown => "busy",
        _ => "busy",
    }
}

fn visibility(value: Option<&str>) -> EventVisibility {
    match value.unwrap_or_default() {
        "private" => EventVisibility::Private,
        "confidential" => EventVisibility::Confidential,
        "normal" => EventVisibility::Default,
        _ => EventVisibility::Default,
    }
}

fn sensitivity(value: EventVisibility) -> &'static str {
    match value {
        EventVisibility::Private => "private",
        EventVisibility::Confidential => "confidential",
        EventVisibility::Public | EventVisibility::Default => "normal",
        _ => "normal",
    }
}

fn rsvp_status(value: Option<&str>) -> RsvpStatus {
    match value.unwrap_or_default() {
        "accepted" => RsvpStatus::Accepted,
        "declined" => RsvpStatus::Declined,
        "tentativelyAccepted" => RsvpStatus::Tentative,
        "notResponded" => RsvpStatus::NeedsAction,
        _ => RsvpStatus::Unknown,
    }
}

fn rsvp_value(value: RsvpStatus) -> &'static str {
    match value {
        RsvpStatus::Accepted => "accepted",
        RsvpStatus::Declined => "declined",
        RsvpStatus::Tentative => "tentativelyAccepted",
        RsvpStatus::NeedsAction | RsvpStatus::Unknown | RsvpStatus::Delegated => "notResponded",
        _ => "notResponded",
    }
}

fn rsvp_action(value: RsvpStatus) -> Result<&'static str, AccountError> {
    match value {
        RsvpStatus::Accepted => Ok("accept"),
        RsvpStatus::Declined => Ok("decline"),
        RsvpStatus::Tentative => Ok("tentativelyAccept"),
        RsvpStatus::NeedsAction | RsvpStatus::Delegated | RsvpStatus::Unknown => {
            Err(unsupported_error(
                AccountOperation::EventRsvp,
                "Graph RSVP only supports accepted, declined, or tentative".to_string(),
            ))
        }
        _ => Err(unsupported_error(
            AccountOperation::EventRsvp,
            "Graph RSVP status is unsupported".to_string(),
        )),
    }
}

fn non_empty<T>(iter: impl Iterator<Item = T>) -> Option<Vec<T>> {
    let values = iter.collect::<Vec<_>>();
    (!values.is_empty()).then_some(values)
}

fn into_error(error: crate::error::GraphError, operation: AccountOperation) -> AccountError {
    graph_error::into_account_error(error, GraphErrorContext::graph(operation))
}

/// A request Graph cannot express at all (a server-derived field, a status or
/// RSVP value with no Graph equivalent, a timezone outside the outbound
/// mapping): `Unsupported`. Malformed caller input is `Request(Malformed)`
/// instead, through `graph_error::invalid_argument_account_error`.
fn unsupported_error(operation: AccountOperation, message: String) -> AccountError {
    graph_error::unsupported_account_error(operation)
        .into_builder()
        .text(bifrost_types::DiagnosticText::support_only(message))
        .try_build()
        .expect("valid account error classification")
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::RecurrenceEdit;
    use bifrost_types::calendar::RecurrenceEnd;

    fn graph_time(value: &str) -> GraphDateTime {
        GraphDateTime {
            date_time: Some(value.to_string()),
            time_zone: Some("UTC".to_string()),
        }
    }

    fn january(page_cursor: Option<bifrost_types::PageCursor>) -> EventRange {
        EventRange {
            calendar_id: bifrost_types::CalendarId("calendar".to_string()),
            start: EventTime::from_observed("2026-01-01".to_string(), None),
            end: EventTime::from_observed("2026-02-01".to_string(), None),
            viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
            page_cursor,
            limit: None,
        }
    }

    #[tokio::test]
    async fn graph_range_instances_share_their_master_uid() {
        let client = crate::client::GraphClient::new("token");
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        client.script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({"value": [
                {"id": "master", "type": "seriesMaster"},
                {"id": "occ", "type": "occurrence", "seriesMasterId": "master",
                 "originalStart": "2026-01-05T12:00:00Z", "originalStartTimeZone": "UTC"},
                {"id": "exc", "type": "exception", "seriesMasterId": "master",
                 "originalStart": "2026-01-12T12:00:00Z", "originalStartTimeZone": "UTC"},
                {"id": "single", "type": "singleInstance"},
                {"id": "unlinked", "type": "exception",
                 "originalStart": "2026-01-19T12:00:00Z", "originalStartTimeZone": "UTC"}
            ]}),
        )]);
        let page = events_in_range(account, january(None))
            .await
            .expect("range");
        let [master, occurrence, exception, single, unlinked] = page.items.as_slice() else {
            panic!("expected all five rows");
        };
        assert_eq!(master.uid.as_deref(), Some("master"));
        for (instance, native) in [(occurrence, "calendar::occ"), (exception, "calendar::exc")] {
            assert_eq!(instance.uid, master.uid);
            assert_eq!(instance.native_id, native);
            assert!(instance.recurrence.recurrence_id.is_some());
            assert!(!instance.recurrence.incomplete);
        }
        assert_ne!(
            occurrence.recurrence.recurrence_id,
            exception.recurrence.recurrence_id
        );
        assert_eq!(single.uid.as_deref(), Some("single"));
        assert_eq!(unlinked.uid, None);
        assert!(unlinked.recurrence.incomplete);
        assert!(
            client.take_rest_requests()[0]
                .url
                .contains("seriesMasterId")
        );
    }

    /// The nextLink carries the first request's calendar and interval, so a
    /// cursor reused under another viewer zone, other bounds or another
    /// calendar used to keep fetching the old walk. It is now the
    /// restart-paging signal, refused before any request, while the same
    /// range continues on the link as served.
    #[tokio::test]
    async fn a_range_cursor_reused_under_another_walk_restarts_paging() {
        let client = crate::client::GraphClient::new("token");
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        let link =
            "https://graph.microsoft.com/v1.0/me/calendars/calendar/calendarView?$skiptoken=two";
        client.script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"value": [], "@odata.nextLink": link}),
        )]);
        let cursor = events_in_range(account.clone(), january(None))
            .await
            .expect("first page")
            .next_cursor
            .expect("continuation");
        assert_eq!(client.take_rest_requests().len(), 1);

        let mut other_zone = january(Some(cursor.clone()));
        other_zone.viewer_zone = bifrost_types::calendar::ViewerZone::new("Europe/Oslo").unwrap();
        let mut other_end = january(Some(cursor.clone()));
        other_end.end = EventTime::from_observed("2026-03-01".to_string(), None);
        let mut other_calendar = january(Some(cursor.clone()));
        other_calendar.calendar_id = bifrost_types::CalendarId("other".to_string());
        for reused in [other_zone, other_end, other_calendar] {
            let error = events_in_range(account.clone(), reused)
                .await
                .expect_err("another walk restarts paging");
            assert!(
                error.chain().iter().any(|cause| matches!(
                    cause,
                    bifrost_types::Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                        field: Some("page_cursor"),
                        ..
                    })
                )),
                "{error:?}"
            );
            assert!(
                client.take_rest_requests().is_empty(),
                "refused before any request"
            );
        }

        client.script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"value": []}),
        )]);
        let mut same = january(Some(cursor));
        same.limit = Some(7);
        let last = events_in_range(account, same)
            .await
            .expect("the same walk continues whatever the page size");
        assert!(last.next_cursor.is_none());
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].url.contains("skiptoken=two"),
            "{}",
            requests[0].url
        );
    }

    #[tokio::test]
    async fn malformed_public_item_reads_are_refused_before_io() {
        for tail in ["folder", "folder\u{1e}", "\u{1e}item"] {
            let client = crate::client::GraphClient::new("token");
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            let error = get(account, EventId(format!("public-calendar\u{1e}{tail}")))
                .await
                .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed,
                )
            );
            assert!(client.take_rest_requests().is_empty());
        }
    }

    #[tokio::test]
    async fn caller_event_update_version_requires_advertised_guard() {
        for concurrency in [
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::NONE,
            ),
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::CONTACT_UPDATE,
            ),
        ] {
            let client = crate::client::GraphClient::new("token");
            let mut account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            account.capabilities.mutation.concurrency = concurrency;
            client.script_rest([
                crate::client::ScriptedRestResponse::json(
                    reqwest::StatusCode::OK,
                    serde_json::json!({"id": "one", "changeKey": "fresh"}),
                ),
                crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
            ]);
            let error = update(
                account,
                EventId("calendar::one".into()),
                EventPatch {
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::CalendarEvent,
                        "W/\"stale\"",
                    )),
                    title: Some(Some("changed".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert!(client.take_rest_requests().is_empty());
        }
    }

    #[tokio::test]
    async fn caller_event_delete_version_requires_advertised_guard() {
        let client = crate::client::GraphClient::new("token");
        let mut account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        account.capabilities.mutation.concurrency =
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::NONE,
            );
        client.script_rest([crate::client::ScriptedRestResponse::empty(
            reqwest::StatusCode::NO_CONTENT,
        )]);
        let error = delete_if_version(
            account,
            EventId("calendar::one".into()),
            Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::CalendarEvent,
                "W/\"stale\"",
            )),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventDelete)
        );
        assert!(client.take_rest_requests().is_empty());
    }

    #[tokio::test]
    async fn caller_event_delete_version_reaches_the_wire_without_a_read() {
        use bifrost_types::Account;

        for expected in [Some("W/\"stale\""), None] {
            let client = crate::client::GraphClient::new("token");
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            if expected.is_none() {
                client.script_rest([
                    crate::client::ScriptedRestResponse::json(
                        reqwest::StatusCode::OK,
                        serde_json::json!({"id": "one", "@odata.etag": "W/\"fresh\"", "changeKey": "fresh"}),
                    ),
                    crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
                ]);
            } else {
                client.script_rest([crate::client::ScriptedRestResponse::empty(
                    reqwest::StatusCode::PRECONDITION_FAILED,
                )]);
            }
            let result = account
                .event_delete_if_version(
                    EventId("calendar::one".into()),
                    expected.map(|value| {
                        bifrost_types::ServerVersion::etag(
                            bifrost_types::Protocol::Graph,
                            bifrost_types::ObjectType::CalendarEvent,
                            value,
                        )
                    }),
                )
                .await;
            if expected.is_some() {
                assert_eq!(
                    *result.unwrap_err().kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                );
            } else {
                result.expect("absent version preserves the immediate-read delete");
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), if expected.is_some() { 1 } else { 2 });
            let write = requests.last().unwrap();
            assert_eq!(write.method, "DELETE");
            assert_eq!(write.if_match.as_deref(), expected.or(Some("W/\"fresh\"")));
        }
    }

    #[tokio::test]
    async fn caller_event_version_is_not_replaced_by_the_content_read() {
        for expected in [Some("W/\"stale\""), None] {
            let client = crate::client::GraphClient::new("token");
            client.script_rest([
                crate::client::ScriptedRestResponse::json(
                    reqwest::StatusCode::OK,
                    serde_json::json!({"id": "event-1", "changeKey": "fresh"}),
                ),
                crate::client::ScriptedRestResponse::empty(if expected.is_some() {
                    reqwest::StatusCode::PRECONDITION_FAILED
                } else {
                    reqwest::StatusCode::NO_CONTENT
                }),
            ]);
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            let result = update(
                account,
                EventId("cal::event-1".into()),
                EventPatch {
                    expected_version: expected.map(|etag| {
                        bifrost_types::ServerVersion::etag(
                            bifrost_types::Protocol::Graph,
                            bifrost_types::ObjectType::CalendarEvent,
                            etag,
                        )
                    }),
                    title: Some(Some("changed".into())),
                    ..Default::default()
                },
            )
            .await;
            if expected.is_some() {
                assert_eq!(
                    *result.unwrap_err().kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                );
            } else {
                result.expect("an absent version keeps ordinary writes working");
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].method, "PATCH");
            assert_eq!(
                requests[1].if_match.as_deref(),
                expected.or(Some("W/\"fresh\""))
            );
        }
    }

    #[tokio::test]
    async fn event_update_preflight_failure_names_the_update_operation() {
        let client = crate::client::GraphClient::new("token");
        client.script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::NOT_FOUND,
            serde_json::json!({
                "error": { "code": "ErrorItemNotFound", "message": "missing" }
            }),
        )]);
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);

        let error = update(
            account,
            EventId("cal::event-1".into()),
            EventPatch {
                expected_version: Some(bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::Graph,
                    bifrost_types::ObjectType::CalendarEvent,
                    "W/\"caller-version\"",
                )),
                title: Some(Some("changed".into())),
                ..Default::default()
            },
        )
        .await
        .expect_err("a failed update preflight must fail the update");

        assert_eq!(error.operation(), Some(AccountOperation::EventUpdate));
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
    }

    #[test]
    fn graph_calendar_does_not_project_enum_color_as_shared_color() {
        let calendar = calendar_from_graph(GraphCalendar {
            id: "cal".to_string(),
            name: Some("Calendar".to_string()),
            can_edit: Some(true),
            is_default_calendar: Some(true),
            is_shared_with_me: None,
        });

        assert_eq!(calendar.id.0, "cal");
        assert_eq!(calendar.color, None);
        assert!(calendar.is_default);
    }

    #[test]
    fn graph_event_maps_body_cancelled_and_resource_attendee() {
        let event = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                id: "e1".to_string(),
                subject: Some("Planning".to_string()),
                body: Some(GraphBody {
                    content_type: Some("text".to_string()),
                    content: Some("Full description".to_string()),
                }),
                location: None,
                start: Some(graph_time("2026-06-02T12:00:00")),
                end: Some(graph_time("2026-06-02T13:00:00")),
                is_all_day: Some(false),
                show_as: Some("busy".to_string()),
                sensitivity: Some("normal".to_string()),
                organizer: None,
                attendees: Some(vec![GraphAttendee {
                    email_address: Some(CalendarEmailAddress {
                        address: Some("room@example.test".to_string()),
                        name: None,
                    }),
                    kind: Some("resource".to_string()),
                    status: Some(GraphResponseStatus {
                        response: Some("accepted".to_string()),
                    }),
                }]),
                original_start: None,
                series_master_id: None,
                recurrence: None,
                web_link: None,
                response_status: Some(json!({"response": "tentativelyAccepted"})),
                is_cancelled: Some(true),
                change_key: Some("etag".to_string()),
                original_start_time_zone: None,
                row_type: None,
            },
        );

        assert_eq!(event.description.as_deref(), Some("Full description"));
        assert_eq!(event.status, EventStatus::Cancelled);
        assert_eq!(event.self_response, RsvpStatus::Tentative);
        assert_eq!(event.attendees[0].role, AttendeeRole::Resource);
        assert_eq!(event.attendees[0].status, RsvpStatus::Accepted);
    }

    /// The shared model documents `recurrence_id` as RECURRENCE-ID
    /// semantics: the identity of an OVERRIDDEN OCCURRENCE. Graph's
    /// carrier is `originalStart` (present only on occurrence /
    /// exception events), mirroring Google's `originalStartTime` - NOT
    /// `seriesMasterId`, which names the whole series and was the
    /// previous, misleading mapping.
    #[test]
    fn graph_recurrence_id_is_the_original_start_never_the_series_master() {
        let base = || GraphEvent {
            id: "e1".to_string(),
            subject: None,
            body: None,
            location: None,
            start: Some(graph_time("2026-06-02T12:00:00")),
            end: Some(graph_time("2026-06-02T13:00:00")),
            is_all_day: Some(false),
            show_as: None,
            sensitivity: None,
            organizer: None,
            attendees: None,
            original_start: None,
            series_master_id: None,
            recurrence: None,
            web_link: None,
            response_status: None,
            is_cancelled: None,
            change_key: None,
            original_start_time_zone: None,
            row_type: None,
        };

        let exception = GraphEvent {
            original_start: Some("2026-06-09T12:00:00Z".to_string()),
            ..base()
        };
        // On the UTC clock the start is read in under the `Prefer`.
        assert_eq!(
            event_from_graph("calendar".to_string(), exception)
                .recurrence
                .recurrence_id,
            Some(OccurrenceKey::DateTime(
                "2026-06-09T12:00:00".parse().unwrap()
            ))
        );
        // An all-day occurrence is its date in `originalStartTimeZone`: the
        // Kiritimati midnight of June 9 is 10:00 UTC on June 8.
        let all_day = GraphEvent {
            is_all_day: Some(true),
            start: Some(graph_time("2026-06-09T00:00:00")),
            end: Some(graph_time("2026-06-10T00:00:00")),
            original_start: Some("2026-06-08T10:00:00Z".to_string()),
            original_start_time_zone: Some("Pacific/Kiritimati".to_string()),
            ..base()
        };
        assert_eq!(
            event_from_graph("calendar".to_string(), all_day)
                .recurrence
                .recurrence_id,
            Some(OccurrenceKey::Date("2026-06-09".parse().unwrap()))
        );

        // A series master (or plain single event) carries no
        // originalStart and must project no recurrence_id.
        assert_eq!(
            event_from_graph("calendar".to_string(), base())
                .recurrence
                .recurrence_id,
            None
        );
    }

    /// A Monday 09:00 Oslo weekly read under the UTC `Prefer` projects on the
    /// Oslo clock, so its rule keeps 09:00 local across DST, and a summer
    /// exception's key names exactly the slot the master generates.
    #[test]
    fn graph_master_projects_on_its_series_clock_and_exception_keys_match() {
        let weekly = |range_zone: Option<&str>| GraphRecurrence {
            pattern: Some(GraphRecurrencePattern {
                kind: Some("weekly".to_string()),
                interval: Some(1),
                month: None,
                day_of_month: None,
                days_of_week: Some(vec!["monday".to_string()]),
                first_day_of_week: None,
                index: None,
            }),
            range: Some(GraphRecurrenceRange {
                kind: Some("noEnd".to_string()),
                start_date: Some("2026-03-23".to_string()),
                end_date: None,
                recurrence_time_zone: range_zone.map(str::to_string),
                number_of_occurrences: None,
            }),
        };
        let row = |start: &str, end: &str| GraphEvent {
            id: "e1".to_string(),
            subject: None,
            body: None,
            location: None,
            start: Some(graph_time(start)),
            end: Some(graph_time(end)),
            is_all_day: Some(false),
            show_as: None,
            sensitivity: None,
            organizer: None,
            attendees: None,
            original_start: None,
            series_master_id: None,
            recurrence: None,
            web_link: None,
            response_status: None,
            is_cancelled: None,
            change_key: None,
            original_start_time_zone: Some("W. Europe Standard Time".to_string()),
            row_type: None,
        };
        let oslo = jiff::tz::TimeZone::get("Europe/Oslo").unwrap();

        // Winter start: 08:00Z is 09:00 in Oslo.
        let master = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                recurrence: Some(weekly(None)),
                ..row("2026-03-23T08:00:00.0000000", "2026-03-23T09:00:00.0000000")
            },
        );
        let start: jiff::civil::DateTime = "2026-03-23T09:00:00".parse().unwrap();
        assert_eq!(master.start.local_datetime(), Some(start));
        assert_eq!(master.start.timezone(), Some("Europe/Berlin"));
        assert_eq!(
            master.start.resolved_instant(),
            Some("2026-03-23T08:00:00Z".parse().unwrap())
        );
        assert_eq!(
            master.end.as_ref().and_then(EventTime::local_datetime),
            Some("2026-03-23T10:00:00".parse().unwrap())
        );
        // The rule expands on that clock: the slot after DST is 09:00 Oslo,
        // 07:00Z.
        let clock = SeriesClock::of_start(&master.start, resolve_time_zone);
        let summer_slot = clock
            .instant_of("2026-03-30T09:00:00".parse().unwrap())
            .unwrap();
        assert_eq!(summer_slot, "2026-03-30T07:00:00Z".parse().unwrap());

        // The exception moved off that slot keys on the series clock, the
        // wall clock the master generates for it.
        let exception = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                original_start: Some("2026-03-30T07:00:00Z".to_string()),
                ..row("2026-03-30T12:00:00.0000000", "2026-03-30T13:00:00.0000000")
            },
        );
        assert_eq!(
            exception.recurrence.recurrence_id,
            Some(OccurrenceKey::DateTime(
                "2026-03-30T09:00:00".parse().unwrap()
            ))
        );
        // The exception's own bounds stay as read.
        assert_eq!(exception.start.timezone(), Some("UTC"));
        assert_eq!(oslo.to_datetime(summer_slot).hour(), 9);

        // An explicit range zone governs; one that does not resolve falls
        // through to the creation zone the occurrences key on, not to UTC.
        let ranged = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                recurrence: Some(weekly(Some("Pacific Standard Time"))),
                ..row("2026-03-23T08:00:00.0000000", "2026-03-23T09:00:00.0000000")
            },
        );
        assert_eq!(ranged.start.timezone(), Some("America/Los_Angeles"));
        let custom = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                recurrence: Some(weekly(Some("tzone://Microsoft/Custom"))),
                ..row("2026-03-23T08:00:00.0000000", "2026-03-23T09:00:00.0000000")
            },
        );
        assert_eq!(custom.start.timezone(), Some("Europe/Berlin"));
        assert_eq!(custom.start.local_datetime(), Some(start));
    }

    /// A series whose pattern kind is unknown, or absent, is still a series:
    /// no rule, recurrence `incomplete`, never a plain one-off.
    #[test]
    fn unreadable_pattern_kind_reads_as_an_incomplete_series() {
        for pattern in [
            serde_json::json!({ "type": "fortnightlyLunar", "interval": 1 }),
            serde_json::json!({ "interval": 1 }),
        ] {
            let event: GraphEvent = serde_json::from_value(serde_json::json!({
                "id": "series",
                "start": { "dateTime": "2026-03-23T08:00:00.0000000", "timeZone": "UTC" },
                "recurrence": {
                    "pattern": pattern,
                    "range": { "type": "noEnd", "startDate": "2026-03-23" }
                }
            }))
            .unwrap();
            let event = event_from_graph("calendar".to_string(), event);
            assert_eq!(event.recurrence.rrule, None);
            assert!(event.recurrence.incomplete);
        }
        // A one-off stays complete.
        let single: GraphEvent =
            serde_json::from_value(serde_json::json!({ "id": "single" })).unwrap();
        assert!(
            !event_from_graph("calendar".to_string(), single)
                .recurrence
                .incomplete
        );
    }

    #[test]
    fn graph_event_create_writes_body_and_resource_attendee() {
        let patch = graph_event_from_create(&EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: Some("Planning".to_string()),
            description: Some("Full description".to_string()),
            location: None,
            start: EventTime::from_observed(
                "2026-06-02T12:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-02T13:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: vec![EventAttendee {
                address: CalendarAddress::Email("room@example.test".to_string()),
                name: None,
                role: AttendeeRole::Resource,
                status: RsvpStatus::Accepted,
            }],
            recurrence: EventRecurrence::default(),
        })
        .expect("create payload");

        assert_eq!(
            patch
                .body
                .as_ref()
                .and_then(|body| body.get("content"))
                .and_then(Value::as_str),
            Some("Full description")
        );
        assert_eq!(
            patch
                .attendees
                .as_ref()
                .and_then(|attendees| attendees.first())
                .and_then(|attendee| attendee.kind.as_deref()),
            Some("resource")
        );
    }

    #[test]
    fn graph_event_create_organizer_is_rejected() {
        let error = reject_create_organizer(&EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed(
                "2026-06-02T12:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-02T13:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: Some(EventOrganizer {
                address: CalendarAddress::Email("owner@example.test".to_string()),
                name: None,
            }),
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        })
        .expect_err("organizer should be unsupported");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        ));
    }

    #[tokio::test]
    async fn graph_uri_attendee_is_refused_before_any_write() {
        use bifrost_types::{Account, AccountErrorKind};

        let client = crate::client::GraphClient::new("token");
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        client.script_rest([]);
        let attendee = EventAttendee {
            address: CalendarAddress::Uri("urn:uuid:room".into()),
            name: Some("Room".into()),
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        };
        let mut event = recurring_create("FREQ=DAILY;COUNT=3");
        event.recurrence = EventRecurrence::default();
        event.attendees.push(attendee.clone());
        let created = account.event_create(event).await;
        assert_eq!(client.wire_attempts(), 0, "create reached the transport");
        assert_eq!(
            created
                .expect_err("create must refuse a URI attendee")
                .kind(),
            &AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        );

        let updated = account
            .event_update(
                EventId("calendar::one".into()),
                EventPatch {
                    attendees: Some(vec![attendee]),
                    ..EventPatch::default()
                },
            )
            .await;
        assert_eq!(client.wire_attempts(), 0, "update reached the transport");
        assert_eq!(
            updated
                .expect_err("update must refuse a URI attendee")
                .kind(),
            &AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }

    #[test]
    fn informational_attendee_is_optional_on_create_and_refused_on_edit() {
        let fyi = EventAttendee {
            address: CalendarAddress::Email("fyi@example.test".into()),
            name: None,
            role: AttendeeRole::Informational,
            status: RsvpStatus::NeedsAction,
        };
        assert_eq!(graph_attendee(&fyi).kind.as_deref(), Some("optional"));
        assert_eq!(
            reject_informational_attendees(&[fyi], AccountOperation::EventUpdate)
                .expect_err("edit must refuse an information-only attendee")
                .kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }

    #[test]
    fn graph_event_status_rejects_unwritable_values() {
        assert!(
            reject_unwritable_status(EventStatus::Confirmed, AccountOperation::EventCreate).is_ok()
        );
        for status in [
            EventStatus::Cancelled,
            EventStatus::Tentative,
            EventStatus::Unknown,
        ] {
            let error = reject_unwritable_status(status, AccountOperation::EventCreate)
                .expect_err("status should be unsupported");
            assert!(matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
            ));
        }
    }

    #[test]
    fn graph_time_zone_maps_common_iana_names_to_windows() {
        assert_eq!(
            graph_time_zone(Some("Europe/Oslo")),
            "W. Europe Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("Europe/Paris")),
            "Romance Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("Europe/Warsaw")),
            "Central Europe Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("America/New_York")),
            "Eastern Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("America/Mexico_City")),
            "Central Standard Time (Mexico)"
        );
        assert_eq!(
            graph_time_zone(Some("Asia/Singapore")),
            "Singapore Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("Australia/Perth")),
            "W. Australia Standard Time"
        );
        assert_eq!(
            graph_time_zone(Some("Eastern Standard Time")),
            "Eastern Standard Time"
        );
        assert_eq!(graph_time_zone(Some("America/Unknown")), "UTC");
        assert_eq!(graph_time_zone(None), "UTC");
    }

    #[test]
    fn a_second_pass_wall_clock_is_refused_and_mixed_shapes_order_by_instant() {
        let op = AccountOperation::EventUpdate;
        let start = EventTime::from_observed("2026-10-25T02:45:00", Some("Europe/Oslo".into()));
        let second_pass = EventTime::zoned_at(
            "2026-10-25T02:15:00".parse().unwrap(),
            "Europe/Oslo",
            "2026-10-25T01:15:00Z".parse().unwrap(),
        );
        assert!(reject_unusable_write_times(op, Some(&start), Some(&second_pass)).is_ok());
        let error = reject_lost_pass(op, Some(&start), Some(&second_pass), false)
            .expect_err("a Graph dateTime cannot carry the second pass");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(_)
        ));
        let offset = EventTime::from_observed("2026-06-02T10:00:00Z", Some("Europe/Oslo".into()));
        let end = EventTime::from_observed("2026-06-02T13:00:00", Some("Europe/Oslo".into()));
        assert!(reject_inverted_pair(op, Some(&offset), Some(&end)).is_ok());
        let early = EventTime::from_observed("2026-06-02T11:30:00", Some("Europe/Oslo".into()));
        assert!(reject_inverted_pair(op, Some(&offset), Some(&early)).is_err());
        // A floating end goes out in UTC, so 12:00 is before 15:00 Oslo (13:00Z).
        let afternoon = EventTime::from_observed("2026-06-02T15:00:00", Some("Europe/Oslo".into()));
        let floating = EventTime::from_observed("2026-06-02T12:00:00", None);
        assert!(reject_inverted_pair(op, Some(&afternoon), Some(&floating)).is_err());
    }

    #[test]
    fn graph_time_zone_validation_rejects_unknown_iana_names() {
        let error = validate_graph_time_zone(
            Some("America/Unknown"),
            "start.timezone",
            AccountOperation::EventCreate,
        )
        .expect_err("unknown IANA timezone should be unsupported");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        ));
        assert!(
            validate_graph_time_zone(
                Some("Eastern Standard Time"),
                "start.timezone",
                AccountOperation::EventCreate,
            )
            .is_ok()
        );
    }

    /// A value that is no timezone id in any form is the caller's malformed
    /// input, not a capability Graph lacks: it was `Unsupported` alongside
    /// the unmapped-IANA case, which told the operator the provider could
    /// not do something the caller never validly asked for.
    #[test]
    fn a_timezone_that_is_no_timezone_id_is_malformed_input() {
        for junk in ["foo", ""] {
            let error =
                validate_graph_time_zone(Some(junk), "end.timezone", AccountOperation::EventUpdate)
                    .expect_err("junk timezone must be refused");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                ),
                "{junk:?}"
            );
            assert_eq!(error.recovery(), &bifrost_types::RecoveryClass::ClientBug);
        }
    }

    /// An event id this crate never minted (no calendar separator) is
    /// malformed caller input, `ClientBug`, not `Unsupported`.
    #[test]
    fn an_event_id_without_its_calendar_is_malformed_input() {
        for operation in [
            AccountOperation::EventGet,
            AccountOperation::EventUpdate,
            AccountOperation::EventDelete,
            AccountOperation::EventRsvp,
        ] {
            let error = split_event_id("no-separator", operation)
                .expect_err("an unminted id must be refused");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            );
            assert_eq!(error.recovery(), &bifrost_types::RecoveryClass::ClientBug);
        }
    }

    #[test]
    fn graph_event_patch_preserves_scalar_clear_semantics() {
        let patch = graph_event_from_patch(
            &EventPatch {
                title: Some(None),
                description: Some(None),
                location: Some(Some("Room 1".to_string())),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert!(value.get("subject").is_some_and(Value::is_null));
        assert!(value.get("body").is_some_and(Value::is_null));
        assert_eq!(
            value
                .get("location")
                .and_then(|location| location.get("displayName"))
                .and_then(Value::as_str),
            Some("Room 1")
        );
    }

    #[test]
    fn date_only_bounds_patch_infers_all_day_flag() {
        // Date-only bounds with no explicit is_all_day must emit
        // isAllDay:true alongside the midnight dateTimes, else Graph keeps
        // the event timed at midnight.
        let date = |value: &str| EventTime::from_observed(value.to_string(), Some("UTC".into()));
        let patch = graph_event_from_patch(
            &EventPatch {
                start: Some(date("2026-06-02")),
                end: Some(date("2026-06-03")),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");
        assert_eq!(value.get("isAllDay"), Some(&json!(true)));
        assert_eq!(
            value
                .get("start")
                .and_then(|start| start.get("dateTime"))
                .and_then(Value::as_str),
            Some("2026-06-02T00:00:00.0000000")
        );
    }

    #[test]
    fn timed_start_patch_keeps_the_stored_mode_without_restating_it() {
        let patch = graph_event_from_patch(
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-06-02T09:30:00".to_string(),
                    Some("UTC".to_string()),
                )),
                ..EventPatch::default()
            },
            CurrentSeries {
                is_all_day: Some(false),
                ..CurrentSeries::default()
            },
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");
        assert!(value.get("start").is_some());
        assert_eq!(value.get("isAllDay"), None);
    }

    /// A mode change without both bounds would send `isAllDay` beside at most
    /// one bound, which Graph refuses or fills with times nobody chose. A
    /// partial edit in the stored mode and a flag restating it stay writable.
    #[test]
    fn a_partial_all_day_or_timed_conversion_is_refused() {
        let date = |value: &str| EventTime::from_observed(value.to_string(), Some("UTC".into()));
        let timed = CurrentSeries {
            is_all_day: Some(false),
            ..CurrentSeries::default()
        };
        let all_day = CurrentSeries {
            is_all_day: Some(true),
            ..CurrentSeries::default()
        };
        let refusals = [
            (
                EventPatch {
                    is_all_day: Some(true),
                    ..EventPatch::default()
                },
                timed,
            ),
            (
                EventPatch {
                    is_all_day: Some(false),
                    ..EventPatch::default()
                },
                all_day,
            ),
            (
                EventPatch {
                    end: Some(date("2026-06-03")),
                    ..EventPatch::default()
                },
                timed,
            ),
            (
                EventPatch {
                    start: Some(date("2026-06-02")),
                    ..EventPatch::default()
                },
                CurrentSeries::default(),
            ),
            (
                EventPatch {
                    end: Some(date("2026-06-03T10:00:00")),
                    ..EventPatch::default()
                },
                all_day,
            ),
            // One all-day bound in the stored all-day mode: the untouched
            // bound's zone and civil date are unknown, so it is refused too.
            (
                EventPatch {
                    is_all_day: Some(true),
                    end: Some(date("2026-06-04")),
                    ..EventPatch::default()
                },
                all_day,
            ),
            (
                EventPatch {
                    start: Some(date("2026-06-02")),
                    ..EventPatch::default()
                },
                all_day,
            ),
        ];
        for (patch, series) in refusals {
            let error = graph_event_from_patch(&patch, series).expect_err("partial all-day patch");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
        }
    }

    #[test]
    fn a_one_bound_timed_patch_is_ordered_against_the_stored_bound() {
        let stored_start = graph_time("2026-07-01T14:00:00.0000000");
        let stored_end = graph_time("2026-07-01T15:00:00.0000000");
        let series = CurrentSeries {
            is_all_day: Some(false),
            stored_bounds: Some(StoredBounds {
                start: Some(&stored_start),
                end: Some(&stored_end),
            }),
            ..CurrentSeries::default()
        };
        let oslo =
            |value: &str| EventTime::from_observed(value.to_string(), Some("Europe/Oslo".into()));
        let malformed = |patch: EventPatch, series| {
            let error = graph_event_from_patch(&patch, series).expect_err("inverted bound");
            assert!(
                matches!(error.kind(), bifrost_types::AccountErrorKind::Request(_)),
                "{error:?}"
            );
        };
        // 15:30 Oslo is 13:30 UTC, before the stored 14:00 UTC start.
        malformed(
            EventPatch {
                end: Some(oslo("2026-07-01T15:30:00")),
                ..EventPatch::default()
            },
            series,
        );
        // 17:30 Oslo is 15:30 UTC, past the stored 15:00 UTC end.
        malformed(
            EventPatch {
                start: Some(oslo("2026-07-01T17:30:00")),
                ..EventPatch::default()
            },
            series,
        );
        // Ordered by instant, not by wall clock: 16:30 Oslo is 14:30 UTC.
        graph_event_from_patch(
            &EventPatch {
                end: Some(oslo("2026-07-01T16:30:00")),
                ..EventPatch::default()
            },
            series,
        )
        .expect("end after the stored start");
        // A write not guarded by the fetched snapshot is left to Graph.
        graph_event_from_patch(
            &EventPatch {
                end: Some(oslo("2026-07-01T15:30:00")),
                ..EventPatch::default()
            },
            CurrentSeries {
                stored_bounds: None,
                ..series
            },
        )
        .expect("unchecked without a guarded snapshot");
        // A wall clock in a fall-back fold may be read either way by Graph:
        // 02:30 Oslo on 2026-10-25 is 00:30 or 01:30 UTC.
        let folded_start = graph_time("2026-10-25T01:00:00.0000000");
        graph_event_from_patch(
            &EventPatch {
                end: Some(oslo("2026-10-25T02:30:00")),
                ..EventPatch::default()
            },
            CurrentSeries {
                stored_bounds: Some(StoredBounds {
                    start: Some(&folded_start),
                    end: None,
                }),
                ..series
            },
        )
        .expect("a folded wall clock is left to Graph");
    }

    #[test]
    fn metadata_only_patch_omits_all_day() {
        // A patch touching no time field must not flip the event's
        // all-day state.
        let patch = graph_event_from_patch(
            &EventPatch {
                title: Some(Some("Renamed".to_string())),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");
        assert!(value.get("isAllDay").is_none());
    }

    /// FREQ=MONTHLY;BYDAY=MO (every Monday) has no Graph relative-pattern
    /// index, and Graph would silently default a missing one to "first".
    /// Every Monday of every month is every Monday, so it is written as a
    /// weekly pattern instead. Every Monday of June has no Graph shape.
    #[test]
    fn relative_monthly_without_index_is_weekly_or_refused() {
        let every_monday = graph_recurrence_from_rrule("FREQ=MONTHLY;BYDAY=MO", "2026-06-01")
            .expect("every Monday maps");
        let pattern = every_monday.pattern.expect("pattern");
        assert_eq!(pattern.kind.as_deref(), Some("weekly"));
        assert_eq!(pattern.days_of_week, Some(vec!["monday".to_string()]));
        assert_eq!(pattern.index, None);

        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=MONTHLY;INTERVAL=2;BYDAY=MO", "2026-06-01"),
            Err(RecurrenceRefusal::Unsupported(_))
        ));
        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=YEARLY;BYMONTH=6;BYDAY=MO", "2026-06-01"),
            Err(RecurrenceRefusal::Unsupported(_))
        ));
    }

    #[test]
    fn slash_free_junk_timezone_is_rejected() {
        // A multi-word slash-free value round-trips as a Windows tz id; a
        // single-token junk value is rejected rather than forwarded.
        assert_eq!(
            graph_time_zone_name(Some("Eastern Standard Time")),
            Some("Eastern Standard Time")
        );
        assert_eq!(graph_time_zone_name(Some("foo")), None);
        assert_eq!(graph_time_zone_name(Some("UTC")), Some("UTC"));
    }

    #[test]
    fn search_cursor_round_trips_only_under_its_owner_and_walk() {
        let owner = super::super::TEST_PAGE_OWNER;
        let walk = SearchWalk::of(&EventSearchRequest::new("planning"));
        let cursor = encode_search_cursor(owner, &walk, SearchPosition::SearchApi { from: 50 });
        assert!(matches!(
            decode_search_cursor(owner, &cursor, &walk),
            Ok(SearchPosition::SearchApi { from: 50 })
        ));
        // Another account's cursor, another walk's cursor and a raw URL are
        // refusals, never reread as the other lane's position.
        assert!(decode_search_cursor("other", &cursor, &walk).is_err());
        let mut edited = EventSearchRequest::new("planning");
        edited.include_cancelled = true;
        assert!(decode_search_cursor(owner, &cursor, &SearchWalk::of(&edited)).is_err());
        assert!(decode_search_cursor(owner, b"https://graph.microsoft.com/next", &walk).is_err());
        // A cursor that lost its calendar field is malformed, not unscoped.
        let lost = crate::paging::encode_cursor(
            owner,
            AccountOperation::EventSearch,
            &json!({
                "walk": {"query": "planning", "include_cancelled": false},
                "position": {"search_api": {"from": 50}}
            }),
        );
        assert!(decode_search_cursor(owner, &lost, &walk).is_err());
    }

    #[test]
    fn graph_event_maps_all_day_values_to_dates() {
        let event = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                id: "e1".to_string(),
                subject: None,
                body: None,
                location: None,
                start: Some(GraphDateTime {
                    date_time: Some("2026-06-02T00:00:00.0000000".to_string()),
                    time_zone: Some("UTC".to_string()),
                }),
                end: Some(GraphDateTime {
                    date_time: Some("2026-06-03T00:00:00.0000000".to_string()),
                    time_zone: Some("UTC".to_string()),
                }),
                is_all_day: Some(true),
                show_as: None,
                sensitivity: None,
                organizer: None,
                attendees: None,
                original_start: None,
                series_master_id: None,
                recurrence: None,
                web_link: None,
                response_status: None,
                is_cancelled: None,
                change_key: None,
                original_start_time_zone: None,
                row_type: None,
            },
        );

        assert!(event.is_all_day());
        assert_eq!(event.start.value(), "2026-06-02");
        assert_eq!(event.end.as_ref().map(EventTime::value), Some("2026-06-03"));
    }

    /// A delta tombstone carries no `end`, and a null `dateTime` is no end
    /// either: both project as `None`, never as an empty time a consumer
    /// would have to recognize. Fails if the empty-value filter on the `end`
    /// projection is removed.
    #[test]
    fn a_missing_or_valueless_end_projects_as_no_end() {
        for end in [
            None,
            Some(GraphDateTime {
                date_time: None,
                time_zone: Some("UTC".to_string()),
            }),
        ] {
            let event = event_from_graph(
                "calendar".to_string(),
                serde_json::from_value::<GraphEvent>(json!({"id": "e1"}))
                    .map(|event| GraphEvent { end, ..event })
                    .expect("fixture deserializes"),
            );
            assert_eq!(event.end, None);
        }
    }

    #[test]
    fn graph_event_create_writes_all_day_midnight_values() {
        let patch = graph_event_from_create(&EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed("2026-06-02".to_string(), Some("UTC".to_string())),
            end: EventTime::from_observed("2026-06-03".to_string(), Some("UTC".to_string())),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        })
        .expect("create payload");

        assert_eq!(patch.is_all_day, Some(true));
        assert_eq!(
            patch.start.and_then(|time| time.date_time),
            Some("2026-06-02T00:00:00.0000000".to_string())
        );
        assert_eq!(
            patch.end.and_then(|time| time.date_time),
            Some("2026-06-03T00:00:00.0000000".to_string())
        );
    }

    #[test]
    fn graph_event_maps_weekly_recurrence_to_rrule() {
        let event = event_from_graph(
            "calendar".to_string(),
            GraphEvent {
                id: "e1".to_string(),
                subject: None,
                body: None,
                location: None,
                start: Some(graph_time("2026-06-02T12:00:00")),
                end: Some(graph_time("2026-06-02T13:00:00")),
                is_all_day: Some(false),
                show_as: None,
                sensitivity: None,
                organizer: None,
                attendees: None,
                original_start: None,
                series_master_id: None,
                recurrence: Some(GraphRecurrence {
                    pattern: Some(GraphRecurrencePattern {
                        kind: Some("weekly".to_string()),
                        interval: Some(2),
                        month: None,
                        day_of_month: None,
                        days_of_week: Some(vec!["monday".to_string(), "wednesday".to_string()]),
                        first_day_of_week: Some("monday".to_string()),
                        index: None,
                    }),
                    range: Some(GraphRecurrenceRange {
                        kind: Some("numbered".to_string()),
                        start_date: Some("2026-06-02".to_string()),
                        end_date: None,
                        recurrence_time_zone: None,
                        number_of_occurrences: Some(4),
                    }),
                }),
                web_link: None,
                response_status: None,
                is_cancelled: None,
                change_key: None,
                original_start_time_zone: None,
                row_type: None,
            },
        );

        assert_eq!(
            event.recurrence.rrule.as_deref(),
            Some("FREQ=WEEKLY;BYDAY=MO,WE;INTERVAL=2;COUNT=4")
        );
    }

    #[test]
    fn graph_event_create_writes_recurrence() {
        let patch = graph_event_from_create(&EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed(
                "2026-06-08T12:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-08T13:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence {
                rrule: Some("FREQ=MONTHLY;BYDAY=MO;BYSETPOS=2;COUNT=3".to_string()),
                ..EventRecurrence::default()
            },
        })
        .expect("create payload");
        let recurrence = patch
            .recurrence
            .expect("recurrence write")
            .expect("a series, not a clear");
        let pattern = recurrence.pattern.expect("pattern");
        let range = recurrence.range.expect("range");

        assert_eq!(pattern.kind.as_deref(), Some("relativeMonthly"));
        assert_eq!(pattern.days_of_week, Some(vec!["monday".to_string()]));
        assert_eq!(pattern.index.as_deref(), Some("second"));
        assert_eq!(range.kind.as_deref(), Some("numbered"));
        assert_eq!(range.start_date.as_deref(), Some("2026-06-08"));
        assert_eq!(range.number_of_occurrences, Some(3));
    }

    fn recurring_create(rrule: &str) -> EventCreate {
        EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed(
                "2026-06-02T12:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-02T13:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            },
        }
    }

    /// An RRULE Graph cannot express used to be dropped from the payload,
    /// creating a one-off event where a series was asked for.
    #[test]
    fn graph_event_create_rejects_unsupported_rrule_parts() {
        let error = graph_event_from_create(&recurring_create("FREQ=MONTHLY;BYDAY=MO;BYHOUR=9"))
            .expect_err("an unexpressible RRULE must refuse the create");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        );
    }

    #[test]
    fn graph_event_create_rejects_malformed_rrule_as_caller_input() {
        let error = graph_event_from_create(&recurring_create("FREQ=WEEKLY;INTERVAL=abc"))
            .expect_err("a malformed RRULE must refuse the create");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert_eq!(error.recovery(), &bifrost_types::RecoveryClass::ClientBug);
    }

    fn recurrence_patch(rrule: &str, start: Option<&str>) -> EventPatch {
        EventPatch {
            start: start
                .map(|value| EventTime::from_observed(value.to_string(), Some("UTC".to_string()))),
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        }
    }

    /// The patch path dropped an unexpressible RRULE too, leaving the
    /// series unchanged while the update reported success.
    #[test]
    fn graph_event_patch_rejects_unsupported_rrule_parts() {
        let error = graph_event_from_patch(
            &recurrence_patch("FREQ=DAILY;BYHOUR=9", Some("2026-06-02T12:00:00")),
            CurrentSeries::default(),
        )
        .expect_err("an unexpressible RRULE must refuse the patch");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }

    fn range_start(patch: &GraphEventPatch) -> Option<&str> {
        patch
            .recurrence
            .as_ref()
            .and_then(Option::as_ref)
            .and_then(|recurrence| recurrence.range.as_ref())
            .and_then(|range| range.start_date.as_deref())
    }

    /// A startless rule replacement on a master whose stored recurrence has
    /// no range, or which Graph types `seriesMaster` with no recurrence object
    /// at all, is anchored on the fetched start dated in
    /// `originalStartTimeZone`, and that zone is written on the new range.
    /// Monday 23:30 UTC is Tuesday in Oslo, so a UTC-dated anchor would be a
    /// day early. An all-day master, an unreported `isAllDay` and an
    /// unresolvable zone stay refused; a row typed as an occurrence is no
    /// master.
    #[test]
    fn a_startless_replacement_anchors_without_a_stored_range() {
        let patch = recurrence_patch("FREQ=WEEKLY;BYDAY=TU", None);
        let fetched = graph_time("2026-05-04T23:30:00.0000000");
        let mut rangeless = existing_series("2026-05-01");
        rangeless.range = None;
        let base = CurrentSeries {
            time_zone: Some("W. Europe Standard Time"),
            start: Some(&fetched),
            is_all_day: Some(false),
            ..CurrentSeries::default()
        };
        for series in [
            CurrentSeries {
                recurrence: Some(&rangeless),
                ..base
            },
            CurrentSeries {
                row_type: Some("seriesMaster"),
                ..base
            },
        ] {
            let written = graph_event_from_patch(&patch, series).expect("anchored");
            assert_eq!(range_start(&written), Some("2026-05-05"), "{series:?}");
            let range = written
                .recurrence
                .as_ref()
                .and_then(Option::as_ref)
                .and_then(|recurrence| recurrence.range.as_ref())
                .expect("range");
            assert_eq!(
                range.recurrence_time_zone.as_deref(),
                Some("W. Europe Standard Time")
            );
        }
        let unsupported = |series| {
            let error = graph_event_from_patch(&patch, series).expect_err("refused");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate),
                "{series:?}"
            );
        };
        let master = CurrentSeries {
            row_type: Some("seriesMaster"),
            ..base
        };
        unsupported(CurrentSeries {
            is_all_day: Some(true),
            ..master
        });
        unsupported(CurrentSeries {
            is_all_day: None,
            ..master
        });
        unsupported(CurrentSeries {
            time_zone: Some("tzone://Microsoft/Custom"),
            ..master
        });
        unsupported(CurrentSeries {
            row_type: Some("occurrence"),
            ..base
        });
    }

    /// A row Graph types `seriesMaster` whose recurrence object is missing or
    /// null reads as a series whose pattern could not be read, not a one-off;
    /// a row typed as an occurrence with no `originalStart` has lost its link
    /// to the series. Without `type` the old evidence still decides.
    #[test]
    fn graph_row_type_marks_a_ruleless_master_and_a_keyless_instance() {
        let read = |value: Value| {
            let event: GraphEvent = serde_json::from_value(value).expect("event");
            event_from_graph("calendar".to_string(), event).recurrence
        };
        for master in [
            json!({"id": "m", "type": "seriesMaster"}),
            json!({"id": "m", "type": "seriesMaster", "recurrence": null}),
        ] {
            let recurrence = read(master);
            assert_eq!(recurrence.rrule, None);
            assert!(recurrence.incomplete);
        }
        assert!(read(json!({"id": "o", "type": "occurrence"})).incomplete);
        assert!(read(json!({"id": "x", "type": "exception"})).incomplete);
        assert!(!read(json!({"id": "s", "type": "singleInstance"})).incomplete);
        assert!(!read(json!({"id": "s"})).incomplete);
    }

    /// A recurrence as Graph reports it for a series that began on
    /// `start_date`, the only part of it the anchoring reads.
    fn existing_series(start_date: &str) -> GraphRecurrence {
        GraphRecurrence {
            pattern: Some(GraphRecurrencePattern {
                kind: Some("daily".to_string()),
                interval: Some(1),
                month: None,
                day_of_month: None,
                days_of_week: None,
                first_day_of_week: None,
                index: None,
            }),
            range: Some(GraphRecurrenceRange {
                kind: Some("noEnd".to_string()),
                start_date: Some(start_date.to_string()),
                end_date: None,
                recurrence_time_zone: None,
                number_of_occurrences: None,
            }),
        }
    }

    /// A recurrence patch without `start` built its range from an empty
    /// time, sending `startDate: ""`. An event that already recurs is
    /// anchored on its fetched start, the rule's DTSTART, even where Graph's
    /// range start is earlier; one whose start cannot be read, or that does
    /// not recur, is refused. The rule it reads, sent back, is an echo that
    /// leaves the recurrence out of the PATCH.
    #[test]
    fn graph_event_patch_recurrence_without_start_is_anchored_or_refused() {
        let patch = recurrence_patch("FREQ=DAILY;COUNT=3", None);

        let existing = existing_series("2026-05-01");
        let fetched = GraphDateTime {
            date_time: Some("2026-05-04T09:00:00".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let series = CurrentSeries {
            recurrence: Some(&existing),
            time_zone: Some("UTC"),
            start: Some(&fetched),
            is_all_day: Some(false),
            stored_bounds: None,
            row_type: None,
            shown_start: None,
            unsent_copy: None,
            civil_start: CivilStart::Unavailable,
        };

        let anchored = graph_event_from_patch(&patch, series).expect("series start anchors");
        assert_eq!(range_start(&anchored), Some("2026-05-04"));

        let unreadable = CurrentSeries {
            start: None,
            ..series
        };
        let error = graph_event_from_patch(&patch, unreadable)
            .expect_err("a replacement with no readable DTSTART must be refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );

        let echo = graph_event_from_patch(
            &recurrence_patch(
                &rrule_from_graph(&existing).expect("stored rule projects"),
                None,
            ),
            unreadable,
        )
        .expect("an echo needs no anchor");
        let value = serde_json::to_value(&echo).expect("patch json");
        assert!(value.get("recurrence").is_none());

        // An index the projection cannot read leaves the rule as every
        // Monday of November, which this writer refuses to produce; sent
        // back unchanged it is still an echo, before and after the fetch, so
        // the stored series is kept rather than replaced by the lossy rule.
        let mut november = existing_series("2026-11-02");
        if let Some(pattern) = november.pattern.as_mut() {
            pattern.kind = Some("relativeYearly".to_string());
            pattern.month = Some(11);
            pattern.days_of_week = Some(vec!["monday".to_string()]);
            pattern.index = Some("fifth".to_string());
        }
        let read_back = rrule_from_graph(&november).expect("stored rule projects");
        assert_eq!(read_back, "FREQ=YEARLY;BYMONTH=11;BYDAY=MO");
        let echo_patch = recurrence_patch(&read_back, None);
        assert!(
            prevalidate_patch_recurrence(echo_patch.recurrence_write().expect("recurrence"))
                .is_ok()
        );
        let echo = graph_event_from_patch(
            &echo_patch,
            CurrentSeries {
                recurrence: Some(&november),
                ..unreadable
            },
        )
        .expect("an echo the writer could not produce");
        let value = serde_json::to_value(&echo).expect("patch json");
        assert!(value.get("recurrence").is_none());

        let error = graph_event_from_patch(&patch, CurrentSeries::default())
            .expect_err("no start and no series start must be refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );

        // A start in the same patch wins over the old series start.
        let restarted = graph_event_from_patch(
            &recurrence_patch("FREQ=DAILY;COUNT=3", Some("2026-06-02T12:00:00")),
            series,
        )
        .expect("patch start anchors");
        assert_eq!(range_start(&restarted), Some("2026-06-02"));
    }

    /// A weekly series whose weekdays could not be read is shown as weekly on
    /// the start's weekday. Re-sent with only its end moved, DATE or timed,
    /// it keeps the stored pattern and range start and moves `endDate`; an
    /// end before the first occurrence is refused, and a timed end with no
    /// readable start is refused rather than compiled into the lossy rule.
    #[test]
    fn graph_event_patch_inexact_series_end_edit_keeps_the_stored_pattern() {
        let mut stored = existing_series("2026-05-04");
        if let Some(pattern) = stored.pattern.as_mut() {
            pattern.kind = Some("weekly".to_string());
            pattern.days_of_week = Some(vec!["funday".to_string()]);
        }
        if let Some(range) = stored.range.as_mut() {
            range.kind = Some("endDate".to_string());
            range.end_date = Some("2026-06-01".to_string());
        }
        assert_eq!(
            rrule_from_graph(&stored).as_deref(),
            Some("FREQ=WEEKLY;UNTIL=20260601")
        );
        // The first meeting is on the 18th, after the range start.
        let fetched = GraphDateTime {
            date_time: Some("2026-05-18T09:00:00".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let series = CurrentSeries {
            recurrence: Some(&stored),
            time_zone: Some("UTC"),
            start: Some(&fetched),
            is_all_day: Some(false),
            stored_bounds: None,
            row_type: None,
            shown_start: None,
            unsent_copy: None,
            civil_start: CivilStart::Unavailable,
        };
        for (rule, end) in [
            ("FREQ=WEEKLY;UNTIL=20260615", "2026-06-15"),
            // 08:00 UTC on the 15th is before that day's 09:00 meeting.
            ("FREQ=WEEKLY;UNTIL=20260615T080000Z", "2026-06-14"),
        ] {
            let patch =
                graph_event_from_patch(&recurrence_patch(rule, None), series).expect("end edit");
            let recurrence = patch
                .recurrence
                .as_ref()
                .and_then(Option::as_ref)
                .expect("recurrence sent");
            let mut expected = stored.clone();
            if let Some(range) = expected.range.as_mut() {
                range.end_date = Some(end.to_string());
            }
            assert_eq!(
                serde_json::to_value(recurrence).expect("json"),
                serde_json::to_value(&expected).expect("json"),
                "{rule}"
            );
        }
        let echo = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260601T090000Z", None),
            series,
        )
        .expect("timed echo");
        assert!(echo.recurrence.is_none());

        for rule in ["FREQ=WEEKLY;UNTIL=20260503", "FREQ=WEEKLY;UNTIL=20260511"] {
            let error = graph_event_from_patch(&recurrence_patch(rule, None), series)
                .expect_err("an end before the first occurrence");
            assert!(
                matches!(error.kind(), bifrost_types::AccountErrorKind::Request(_)),
                "{rule}"
            );
        }
        // A week start that decides nothing on a weekly series is still the
        // end edit; a weekday the shown rule left out is a replacement.
        let restated = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;WKST=MO;UNTIL=20260615", None),
            series,
        )
        .expect("end edit");
        let value = serde_json::to_value(&restated).expect("json");
        assert_eq!(value["recurrence"]["pattern"]["daysOfWeek"][0], "funday");
        let replaced = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260615", None),
            series,
        )
        .expect("replacement");
        let value = serde_json::to_value(&replaced).expect("json");
        assert_eq!(value["recurrence"]["pattern"]["daysOfWeek"][0], "monday");
        let unreadable = CurrentSeries {
            start: None,
            ..series
        };
        // With no datable start, an end moved later keeps a valid range; one
        // moved earlier may empty the series and is refused.
        graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260615", None),
            unreadable,
        )
        .expect("a later end needs no first occurrence");
        let error = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260525", None),
            unreadable,
        )
        .expect_err("an earlier end needs the first occurrence");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        let error = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260615T080000Z", None),
            unreadable,
        )
        .expect_err("a timed end with no anchor cannot be placed");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }

    /// Any other range change on an inexactly read series rewrites only the
    /// range: a COUNT keeps the stored range start Graph counts from, and an
    /// end added to a numbered series whose start cannot be dated is refused
    /// rather than trusted to Graph's placeholder `endDate`.
    #[test]
    fn graph_event_patch_inexact_series_range_edit_keeps_the_stored_pattern() {
        let mut stored = existing_series("2026-05-04");
        if let Some(pattern) = stored.pattern.as_mut() {
            pattern.kind = Some("weekly".to_string());
            pattern.days_of_week = Some(vec!["funday".to_string()]);
        }
        if let Some(range) = stored.range.as_mut() {
            range.kind = Some("numbered".to_string());
            range.end_date = Some("0001-01-01".to_string());
            range.number_of_occurrences = Some(10);
        }
        assert_eq!(
            rrule_from_graph(&stored).as_deref(),
            Some("FREQ=WEEKLY;COUNT=10")
        );
        // The first meeting is on the 18th, after the range start.
        let fetched = GraphDateTime {
            date_time: Some("2026-05-18T09:00:00".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let series = CurrentSeries {
            recurrence: Some(&stored),
            time_zone: Some("UTC"),
            start: Some(&fetched),
            is_all_day: Some(false),
            stored_bounds: None,
            row_type: None,
            shown_start: None,
            unsent_copy: None,
            civil_start: CivilStart::Unavailable,
        };
        let sent = |rule: &str, series: CurrentSeries<'_>| {
            let patch =
                graph_event_from_patch(&recurrence_patch(rule, None), series).expect("range edit");
            serde_json::to_value(
                patch
                    .recurrence
                    .as_ref()
                    .and_then(Option::as_ref)
                    .expect("recurrence sent"),
            )
            .expect("json")
        };
        let range = |kind: &str, end: Option<&str>, count: Option<u32>| {
            let mut expected = stored.clone();
            if let Some(range) = expected.range.as_mut() {
                range.kind = Some(kind.to_string());
                range.end_date = end.map(str::to_string);
                range.number_of_occurrences = count;
            }
            serde_json::to_value(&expected).expect("json")
        };
        assert_eq!(
            sent("FREQ=WEEKLY;COUNT=12", series),
            range("numbered", None, Some(12))
        );
        assert_eq!(
            sent("FREQ=WEEKLY;UNTIL=20260615", series),
            range("endDate", Some("2026-06-15"), None)
        );
        assert_eq!(sent("FREQ=WEEKLY", series), range("noEnd", None, None));
        for rule in [
            "FREQ=WEEKLY;COUNT=12,12",
            "FREQ=WEEKLY;COUNT=10,10",
            "FREQ=WEEKLY;COUNT=+12",
            "FREQ=WEEKLY;COUNT=12;count=12",
            "FREQ=WEEKLY;UNTIL=20260631",
            "FREQ=WEEKLY;UNTIL=20260615 ",
            "FREQ=WEEKLY;UNTIL=20260615;until=20260615",
            "FREQ=WEEKLY;COUNT=12;UNTIL=20260615",
        ] {
            let error =
                graph_event_from_patch(&recurrence_patch(rule, None), series).expect_err(rule);
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                ),
                "{rule}"
            );
        }
        let unreadable = CurrentSeries {
            start: None,
            ..series
        };
        assert_eq!(
            sent("FREQ=WEEKLY;COUNT=12", unreadable),
            range("numbered", None, Some(12))
        );
        let error = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260615", None),
            unreadable,
        )
        .expect_err("an added end needs the first occurrence");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        // An end before the range start is malformed whatever the anchor.
        let error = graph_event_from_patch(
            &recurrence_patch("FREQ=WEEKLY;UNTIL=20260401", None),
            unreadable,
        )
        .expect_err("an end before the range start");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(_)
        ));
    }

    /// Moving `start` on a recurring event without restating the recurrence
    /// re-sends the event's own recurrence with the range start moved along.
    #[test]
    fn graph_event_patch_start_move_carries_the_series_range_along() {
        let existing = existing_series("2026-05-04");
        let series = CurrentSeries {
            recurrence: Some(&existing),
            time_zone: None,
            ..CurrentSeries::default()
        };
        let moved = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-06-09T12:00:00".to_string(),
                Some("UTC".to_string()),
            )),
            ..EventPatch::default()
        };

        let patch = graph_event_from_patch(&moved, series).expect("patch payload");
        assert_eq!(range_start(&patch), Some("2026-06-09"));

        // A one-off has no recurrence to carry.
        let one_off =
            graph_event_from_patch(&moved, CurrentSeries::default()).expect("patch payload");
        assert!(one_off.recurrence.is_none());
    }

    fn range_zone(patch: &GraphEventPatch) -> Option<&str> {
        patch
            .recurrence
            .as_ref()
            .and_then(Option::as_ref)
            .and_then(|recurrence| recurrence.range.as_ref())
            .and_then(|range| range.recurrence_time_zone.as_deref())
    }

    fn utc_start(value: &str) -> EventPatch {
        EventPatch {
            start: Some(EventTime::from_observed(
                value.to_string(),
                Some("UTC".to_string()),
            )),
            ..EventPatch::default()
        }
    }

    /// A series start read back under the UTC `Prefer` is spelled in UTC,
    /// and the range start was its UTC date: Monday 00:30 in Oslo went out as
    /// `startDate` Sunday under an Oslo range zone. The date is the series'
    /// local one, in the range zone or, without one, the event's
    /// `originalStartTimeZone`, which is then written on the range.
    #[test]
    fn graph_event_patch_start_move_dates_the_range_in_the_series_zone() {
        let mut oslo = existing_series("2026-03-02");
        if let Some(range) = oslo.range.as_mut() {
            range.recurrence_time_zone = Some("W. Europe Standard Time".to_string());
        }
        let unzoned = existing_series("2026-03-02");
        let moved = utc_start("2026-03-08T23:30:00");
        for series in [
            CurrentSeries {
                recurrence: Some(&oslo),
                time_zone: Some("UTC"),
                ..CurrentSeries::default()
            },
            CurrentSeries {
                recurrence: Some(&unzoned),
                time_zone: Some("W. Europe Standard Time"),
                ..CurrentSeries::default()
            },
        ] {
            let patch = graph_event_from_patch(&moved, series).expect("patch payload");
            assert_eq!(range_start(&patch), Some("2026-03-09"));
            assert_eq!(range_zone(&patch), Some("W. Europe Standard Time"));
        }

        // A restated weekly rule without BYDAY takes Monday, not Sunday.
        let restated = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY".to_string()),
                ..EventRecurrence::default()
            })),
            ..moved
        };
        let patch = graph_event_from_patch(
            &restated,
            CurrentSeries {
                recurrence: Some(&oslo),
                time_zone: None,
                ..CurrentSeries::default()
            },
        )
        .expect("patch payload");
        let recurrence = patch.recurrence.flatten().expect("series written");
        let days = recurrence.pattern.and_then(|pattern| pattern.days_of_week);
        assert_eq!(days, Some(vec!["monday".to_string()]));
        let range = recurrence.range.expect("range written");
        assert_eq!(range.start_date.as_deref(), Some("2026-03-09"));
        assert_eq!(
            range.recurrence_time_zone.as_deref(),
            Some("W. Europe Standard Time")
        );
    }

    /// An all-day start is a civil date: it keeps its own date whatever the
    /// series zone. A date sent as a timed midnight is anchored on the
    /// instant it is sent as.
    #[test]
    fn graph_event_patch_anchors_on_the_start_in_its_emitted_mode() {
        let existing = existing_series("2026-03-02");
        let series = CurrentSeries {
            recurrence: Some(&existing),
            time_zone: Some("Pacific Standard Time"),
            ..CurrentSeries::default()
        };
        // Each case runs against a series already in the mode it emits; an
        // all-day move restates both bounds, which Graph needs together.
        let all_day = EventPatch {
            end: Some(EventTime::from_observed(
                "2026-03-10".to_string(),
                Some("UTC".to_string()),
            )),
            ..utc_start("2026-03-09")
        };
        let stored_all_day = CurrentSeries {
            is_all_day: Some(true),
            ..series
        };
        let patch = graph_event_from_patch(&all_day, stored_all_day).expect("patch payload");
        assert_eq!(range_start(&patch), Some("2026-03-09"));

        let timed = EventPatch {
            is_all_day: Some(false),
            end: None,
            ..all_day
        };
        let patch = graph_event_from_patch(&timed, series).expect("patch payload");
        assert_eq!(range_start(&patch), Some("2026-03-08"));
    }

    /// Where the moved start's local date in the series zone cannot be
    /// determined, the patch is refused rather than written on a guess.
    #[test]
    fn graph_event_patch_refuses_an_undeterminable_series_date() {
        let custom = existing_series("2026-03-02");
        let unresolved = CurrentSeries {
            recurrence: Some(&custom),
            time_zone: Some("tzone://Microsoft/Custom"),
            ..CurrentSeries::default()
        };
        let error = graph_event_from_patch(&utc_start("2026-03-08T23:30:00"), unresolved)
            .expect_err("an unresolvable series zone cannot place a UTC start");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );

        // Oslo's 2026-10-25 02:30 happens twice, at 00:30Z and 01:30Z, which
        // in Cape Verde (UTC-1, no DST) are the 24th and the 25th.
        let mut cape_verde = existing_series("2026-10-01");
        if let Some(range) = cape_verde.range.as_mut() {
            range.recurrence_time_zone = Some("Atlantic/Cape_Verde".to_string());
        }
        let series = CurrentSeries {
            recurrence: Some(&cape_verde),
            time_zone: None,
            ..CurrentSeries::default()
        };
        let oslo_start = |value: &str| EventPatch {
            start: Some(EventTime::from_observed(
                value.to_string(),
                Some("Europe/Oslo".to_string()),
            )),
            ..EventPatch::default()
        };
        let error = graph_event_from_patch(&oslo_start("2026-10-25T02:30:00"), series)
            .expect_err("a fold straddling the series midnight has no single date");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        let anchored = graph_event_from_patch(&oslo_start("2026-10-25T00:30:00"), series)
            .expect("an unambiguous start anchors");
        assert_eq!(range_start(&anchored), Some("2026-10-24"));
        assert_eq!(range_zone(&anchored), Some("Atlantic/Cape_Verde"));

        // The same fold in a UTC series puts both instants on the 25th.
        let mut utc = existing_series("2026-10-01");
        if let Some(range) = utc.range.as_mut() {
            range.recurrence_time_zone = Some("UTC".to_string());
        }
        let series = CurrentSeries {
            recurrence: Some(&utc),
            time_zone: None,
            ..CurrentSeries::default()
        };
        let anchored = graph_event_from_patch(&oslo_start("2026-10-25T02:30:00"), series)
            .expect("a fold on one series date anchors");
        assert_eq!(range_start(&anchored), Some("2026-10-25"));

        // A series with no zone at all recurs in the event's own zone, the
        // one the start is sent in.
        let unzoned = existing_series("2026-10-01");
        let series = CurrentSeries {
            recurrence: Some(&unzoned),
            time_zone: None,
            ..CurrentSeries::default()
        };
        let anchored = graph_event_from_patch(&oslo_start("2026-10-26T00:30:00"), series)
            .expect("an unzoned series anchors on the start's own date");
        assert_eq!(range_start(&anchored), Some("2026-10-26"));
        assert_eq!(range_zone(&anchored), None);
    }

    /// The carried range start was cut from the moved `start` by byte
    /// offset, so a value that is not a date was written as `startDate`, and
    /// one with a multi-byte character straddling byte ten panicked. It is
    /// now read by the anchor's own rule and refused as the caller's input.
    #[test]
    fn graph_event_patch_start_move_refuses_a_start_that_is_not_a_date() {
        let existing = existing_series("2026-05-04");
        let series = CurrentSeries {
            recurrence: Some(&existing),
            time_zone: None,
            ..CurrentSeries::default()
        };
        for value in ["2026-06-2\u{e9}", "not a date at all"] {
            let moved = EventPatch {
                start: Some(EventTime::from_observed(
                    value.to_string(),
                    Some("UTC".to_string()),
                )),
                ..EventPatch::default()
            };
            let error = graph_event_from_patch(&moved, series)
                .expect_err("a start that is not a date cannot anchor the series");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                ),
                "{value:?}"
            );
        }
    }

    /// A start moved past a bounded series' end date would write a range
    /// ending before it begins; it is refused on `start`. The comparison is
    /// on the series-local date: 23:30Z on the 8th is the 9th in Oslo, past
    /// an end on the 8th. An end equal to the new start, a numbered range and
    /// a stored end this crate cannot read are written as before.
    #[test]
    fn graph_event_patch_start_move_past_the_series_end_is_refused() {
        let bounded = |end: Option<&str>| {
            let mut series = existing_series("2026-03-02");
            if let Some(range) = series.range.as_mut() {
                range.kind = Some("endDate".to_string());
                range.end_date = end.map(str::to_string);
                range.recurrence_time_zone = Some("W. Europe Standard Time".to_string());
            }
            series
        };
        let ends_8th = bounded(Some("2026-03-08"));
        let series = |recurrence| CurrentSeries {
            recurrence: Some(recurrence),
            time_zone: None,
            ..CurrentSeries::default()
        };
        let error = graph_event_from_patch(&utc_start("2026-03-08T23:30:00"), series(&ends_8th))
            .expect_err("a start past the series end is refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );

        let patch = graph_event_from_patch(&utc_start("2026-03-08T12:00:00"), series(&ends_8th))
            .expect("a start on the end date is a valid range");
        assert_eq!(range_start(&patch), Some("2026-03-08"));

        let unreadable = bounded(Some("soon"));
        let patch = graph_event_from_patch(&utc_start("2026-03-20T12:00:00"), series(&unreadable))
            .expect("an unreadable stored end is no evidence of an inversion");
        assert_eq!(range_start(&patch), Some("2026-03-20"));

        let mut numbered = bounded(Some("2026-03-08"));
        if let Some(range) = numbered.range.as_mut() {
            range.kind = Some("numbered".to_string());
            range.number_of_occurrences = Some(3);
        }
        let patch = graph_event_from_patch(&utc_start("2026-03-20T12:00:00"), series(&numbered))
            .expect("a numbered range has no end date to cross");
        assert_eq!(range_start(&patch), Some("2026-03-20"));
    }

    /// A restated rule whose UNTIL falls before the series start is the
    /// caller's contradiction, `Request(Malformed)`; one that only looks
    /// inverted because a UTC UNTIL cannot be read in an unresolvable series
    /// zone is `Unsupported`. An UNTIL on the start date itself is written.
    #[test]
    fn a_restated_until_before_the_start_is_refused() {
        let restated = |rrule: &str, start: &str| EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            })),
            ..utc_start(start)
        };
        let oslo = existing_series("2026-03-02");
        let series = CurrentSeries {
            recurrence: Some(&oslo),
            time_zone: Some("W. Europe Standard Time"),
            ..CurrentSeries::default()
        };
        let error = graph_event_from_patch(
            &restated("FREQ=DAILY;UNTIL=20260308T120000Z", "2026-03-08T23:30:00"),
            series,
        )
        .expect_err("UNTIL on the 8th ends before a series starting on the 9th");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        graph_event_from_patch(
            &restated("FREQ=DAILY;UNTIL=20260309T120000Z", "2026-03-08T23:30:00"),
            series,
        )
        .expect("UNTIL on the start date is a valid range");

        let mut custom_zone = existing_series("2026-03-02");
        if let Some(range) = custom_zone.range.as_mut() {
            range.recurrence_time_zone = Some("tzone://Microsoft/Custom".to_string());
        }
        let unresolved_zone = CurrentSeries {
            recurrence: Some(&custom_zone),
            time_zone: None,
            ..CurrentSeries::default()
        };
        // An all-day start keeps its own date even in an unresolvable zone,
        // so the UNTIL is the only thing read on a guessed date.
        let all_day = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY;UNTIL=20260308T230000Z".to_string()),
                ..EventRecurrence::default()
            })),
            ..utc_start("2026-03-09")
        };
        let error = graph_event_from_patch(&all_day, unresolved_zone)
            .expect_err("a UTC UNTIL read on its UTC date cannot prove the range valid");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }

    fn range_end(patch: &GraphEventPatch) -> Option<&str> {
        patch
            .recurrence
            .as_ref()
            .and_then(Option::as_ref)
            .and_then(|recurrence| recurrence.range.as_ref())
            .and_then(|range| range.end_date.as_deref())
    }

    /// Graph's `endDate` admits its whole day, so a timed UNTIL the
    /// occurrence on its date starts after ends the range the day before: a
    /// 10:00 Oslo series cut at 09:59:59 local stops on the 14th. A patch
    /// that moves no start reads the series' time of day from the fetched
    /// start; without it, the replacement has no DTSTART and is refused.
    #[test]
    fn a_restated_timed_until_ends_on_the_last_date_it_admits() {
        let oslo = {
            let mut series = existing_series("2026-03-02");
            if let Some(range) = series.range.as_mut() {
                range.recurrence_time_zone = Some("Europe/Oslo".to_string());
            }
            series
        };
        let stored_start = GraphDateTime {
            date_time: Some("2026-03-02T09:00:00.0000000".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let restated = |rrule: &str| EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let read = CurrentSeries {
            recurrence: Some(&oslo),
            time_zone: None,
            start: Some(&stored_start),
            is_all_day: Some(false),
            stored_bounds: None,
            row_type: None,
            shown_start: None,
            unsent_copy: None,
            civil_start: CivilStart::Unavailable,
        };
        let end = |rrule: &str, series| {
            let patch = graph_event_from_patch(&restated(rrule), series).expect("patch payload");
            range_end(&patch).map(str::to_string)
        };
        assert_eq!(
            end("FREQ=DAILY;UNTIL=20260315T085959Z", read).as_deref(),
            Some("2026-03-14")
        );
        assert_eq!(
            end("FREQ=DAILY;UNTIL=20260315T090000Z", read).as_deref(),
            Some("2026-03-15")
        );

        let unread = CurrentSeries {
            start: None,
            ..read
        };
        let error = graph_event_from_patch(&restated("FREQ=DAILY;UNTIL=20260315T085959Z"), unread)
            .expect_err("an unknown start cannot anchor the replacement");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        // 2026-03-15 is a Sunday; a Monday-only series has nothing to cut.
        assert_eq!(
            end("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260315T050000Z", read).as_deref(),
            Some("2026-03-15")
        );
        // An all-day series starts at midnight, so any cutoff on a date
        // keeps it. Its replacement is dated on the civil date its own clock
        // shows.
        let all_day_start = GraphDateTime {
            date_time: Some("2026-03-02T00:00:00.0000000".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let all_day = CurrentSeries {
            is_all_day: Some(true),
            start: Some(&all_day_start),
            time_zone: Some("Europe/Oslo"),
            civil_start: CivilStart::Known(jiff::civil::date(2026, 3, 2)),
            ..read
        };
        assert_eq!(
            end("FREQ=DAILY;UNTIL=20260315T000000", all_day).as_deref(),
            Some("2026-03-15")
        );

        // A cutoff before the first occurrence's time of day on the start
        // date leaves no occurrence: the caller's contradiction.
        let moved = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-03-09T10:00:00".to_string(),
                Some("Europe/Oslo".to_string()),
            )),
            ..restated("FREQ=DAILY;UNTIL=20260309T085959Z")
        };
        let error = graph_event_from_patch(&moved, read).expect_err("cutoff before the start");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
    }

    /// An ordered range can still hold no date the pattern selects. A new
    /// rule like that is `Unsupported`; a start move that empties the stored
    /// range is refused on `start`. A range holding one selected date is
    /// written.
    #[test]
    fn a_range_with_no_selected_date_is_refused() {
        let weekly = |start: &str, rrule: &str| EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            })),
            ..utc_start(start)
        };
        // Graph holds this Monday series from a Tuesday range start, its
        // event starting on the first Monday.
        let mut tuesday = existing_series("2026-03-03");
        if let Some(pattern) = tuesday.pattern.as_mut() {
            pattern.kind = Some("weekly".to_string());
            pattern.days_of_week = Some(vec!["monday".to_string()]);
        }
        let first_monday = GraphDateTime {
            date_time: Some("2026-03-09T12:00:00".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let stored = CurrentSeries {
            recurrence: Some(&tuesday),
            start: Some(&first_monday),
            time_zone: Some("UTC"),
            ..CurrentSeries::default()
        };
        let restate = |rrule: &str| EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        // Ending before the event's own Monday start drops that meeting even
        // where the range holds a selected date: the caller's contradiction.
        for rrule in [
            "FREQ=WEEKLY;BYDAY=MO;UNTIL=20260304",
            "FREQ=WEEKLY;BYDAY=MO,WE;UNTIL=20260304",
        ] {
            let error = graph_event_from_patch(&restate(rrule), stored)
                .expect_err("an end before the event start");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                ),
                "{rrule}"
            );
        }
        // A replacement is anchored on the event's own Monday, never on the
        // earlier stored Tuesday, from which Graph could count meetings the
        // rule does not have.
        let patch = graph_event_from_patch(&restate("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260309"), stored)
            .expect("the range reaches a Monday");
        assert_eq!(range_start(&patch), Some("2026-03-09"));
        let patch = graph_event_from_patch(&restate("FREQ=WEEKLY;BYDAY=MO;COUNT=2"), stored)
            .expect("a counted replacement");
        assert_eq!(range_start(&patch), Some("2026-03-09"));
        // Restated to Wednesdays without a start, the series would lose its
        // Monday meeting: refused as the malformed pair, though the patch
        // moved no start.
        let error = graph_event_from_patch(&restate("FREQ=WEEKLY;BYDAY=WE"), stored)
            .expect_err("the stored Monday start is not a Wednesday");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        // Graph may hold the event start itself off its pattern; the rule
        // the consumer reads, sent back, is an echo the PATCH leaves out.
        let tuesday_start = GraphDateTime {
            date_time: Some("2026-03-03T12:00:00".to_string()),
            time_zone: Some("UTC".to_string()),
        };
        let off_pattern = CurrentSeries {
            start: Some(&tuesday_start),
            ..stored
        };
        let echo = graph_event_from_patch(&restate("FREQ=WEEKLY;BYDAY=MO"), off_pattern)
            .expect("an echo over a start Graph never held as a meeting");
        let value = serde_json::to_value(&echo).expect("patch json");
        assert!(value.get("recurrence").is_none());
        // A replacement over that Tuesday start would drop it.
        let error =
            graph_event_from_patch(&restate("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260309"), off_pattern)
                .expect_err("the Tuesday start is no Monday");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        // The same rule from a caller's Tuesday start would drop that
        // meeting, and is refused whatever its range holds.
        let error = graph_event_from_patch(
            &weekly("2026-03-03T12:00:00", "FREQ=WEEKLY;BYDAY=MO;UNTIL=20260309"),
            CurrentSeries::default(),
        )
        .expect_err("an off-pattern caller start");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );

        let mut mondays = existing_series("2026-03-02");
        if let Some(pattern) = mondays.pattern.as_mut() {
            pattern.kind = Some("weekly".to_string());
            pattern.days_of_week = Some(vec!["monday".to_string()]);
        }
        if let Some(range) = mondays.range.as_mut() {
            range.kind = Some("endDate".to_string());
            range.end_date = Some("2026-03-11".to_string());
        }
        let series = CurrentSeries {
            recurrence: Some(&mondays),
            ..CurrentSeries::default()
        };
        let error = graph_event_from_patch(&utc_start("2026-03-10T12:00:00"), series)
            .expect_err("a Tuesday start leaves no Monday before the end");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        let patch = graph_event_from_patch(&utc_start("2026-03-09T12:00:00"), series)
            .expect("a Monday start holds an occurrence");
        assert_eq!(range_start(&patch), Some("2026-03-09"));
    }

    /// RFC 5545 skips a date the month lacks; Graph's absolute patterns move
    /// it to the month's last day. A series on a day some recurring month
    /// lacks is refused rather than written with occurrences never asked for,
    /// whether the day is explicit or taken from the start.
    #[test]
    fn an_absolute_day_some_month_lacks_is_refused() {
        let refused = [
            ("FREQ=MONTHLY;COUNT=3", "2026-01-31"),
            ("FREQ=MONTHLY", "2026-01-29"),
            ("FREQ=MONTHLY;BYMONTHDAY=30", "2026-01-30"),
            ("FREQ=YEARLY", "2028-02-29"),
            ("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29", "2028-02-29"),
            ("FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=31", "2026-04-30"),
            // Every sixth month from August reaches February.
            ("FREQ=MONTHLY;INTERVAL=6", "2026-08-31"),
            // A leap-year start still reaches a February without a 29th.
            ("FREQ=MONTHLY", "2028-01-29"),
            ("FREQ=MONTHLY;BYMONTHDAY=30", "2026-02-28"),
            // Graph would write February 28th, inside UNTIL; RFC 5545 skips it.
            ("FREQ=MONTHLY;UNTIL=20260228", "2026-01-31"),
            // The second candidate, 2037, is not a leap year: a horizon that
            // stopped before it accepted this series.
            ("FREQ=YEARLY;INTERVAL=9;COUNT=2", "2028-02-29"),
            // 2100 is not a leap year, the nineteenth candidate from 2028.
            ("FREQ=YEARLY;INTERVAL=4", "2028-02-29"),
            ("FREQ=YEARLY;INTERVAL=4;COUNT=19", "2028-02-29"),
            // A huge interval must not overflow its way to acceptance.
            ("FREQ=MONTHLY;INTERVAL=2147483647", "2026-01-31"),
        ];
        // A start the day does not select is refused before the month walk,
        // as the caller's malformed pair: Graph would drop the instance the
        // caller placed there.
        for (rrule, start) in [
            ("FREQ=MONTHLY;BYMONTHDAY=15;COUNT=1", "2026-01-20"),
            ("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29;COUNT=1", "2027-03-01"),
            ("FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29;COUNT=1", "2028-03-29"),
        ] {
            assert!(
                matches!(
                    graph_recurrence_from_rrule(rrule, start),
                    Err(RecurrenceRefusal::Malformed {
                        field: "recurrence.rrule",
                        ..
                    })
                ),
                "{rrule:?} from {start}"
            );
        }
        // The shared RRULE parser bounds INTERVAL at i32::MAX, so a larger one
        // is refused as a malformed rule before it reaches the series check.
        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=MONTHLY;INTERVAL=4000000000", "2026-01-31"),
            Err(RecurrenceRefusal::Malformed { .. })
        ));
        for (rrule, start) in refused {
            assert!(
                matches!(
                    graph_recurrence_from_rrule(rrule, start),
                    Err(RecurrenceRefusal::Unsupported(_))
                ),
                "{rrule:?} from {start}"
            );
        }
        let accepted = [
            ("FREQ=MONTHLY", "2026-01-28"),
            ("FREQ=MONTHLY;BYMONTHDAY=28", "2026-01-28"),
            ("FREQ=YEARLY", "2026-01-31"),
            ("FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=30", "2026-04-30"),
            // Only the months the series visits count: July and January.
            ("FREQ=MONTHLY;INTERVAL=6;COUNT=3", "2026-07-31"),
            ("FREQ=MONTHLY;INTERVAL=12", "2026-01-31"),
            // The series ends before it reaches a short month.
            ("FREQ=MONTHLY;COUNT=1", "2026-01-31"),
            // Graph would put February's occurrence on the 28th, past UNTIL.
            ("FREQ=MONTHLY;UNTIL=20260227", "2026-01-31"),
            // Every fourth February from a leap year is a leap one until the
            // century rule, so only a series ending before 2100 is exact.
            ("FREQ=YEARLY;INTERVAL=4;UNTIL=20960301", "2028-02-29"),
            ("FREQ=YEARLY;INTERVAL=4;COUNT=18", "2028-02-29"),
        ];
        for (rrule, start) in accepted {
            assert!(
                graph_recurrence_from_rrule(rrule, start).is_ok(),
                "{rrule:?} from {start}"
            );
        }

        // Through create, the refusal is the operation's Unsupported.
        let mut event = recurring_create("FREQ=MONTHLY;COUNT=3");
        event.start = EventTime::from_observed(
            "2026-01-31T12:00:00".to_string(),
            event.start.timezone().map(str::to_owned),
        );
        event.end = EventTime::from_observed(
            "2026-01-31T13:00:00".to_string(),
            event.end.timezone().map(str::to_owned),
        );
        let error = graph_event_from_create(&event).expect_err("the 31st every month is refused");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        );
    }

    /// `RecurrenceEdit::Clear` is how a patch makes a series a one-off: it
    /// goes out as `"recurrence": null`, distinct from a patch that omits it.
    /// A `Set` of a recurrence with no rule and no dates is a copied read (a
    /// series whose pattern could not be read, a one-off, an occurrence) and
    /// leaves the series alone, so a title edit never clears a meeting series.
    #[test]
    fn graph_event_patch_clears_only_on_an_explicit_clear() {
        let patch = graph_event_from_patch(
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Clear),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");
        assert!(value.get("recurrence").is_some_and(Value::is_null));

        let untouched = graph_event_from_patch(&EventPatch::default(), CurrentSeries::default())
            .expect("patch payload");
        let value = serde_json::to_value(&untouched).expect("patch json");
        assert!(value.get("recurrence").is_none());

        let stored = GraphRecurrence {
            pattern: Some(GraphRecurrencePattern {
                kind: Some("fortnightlyLunar".to_string()),
                interval: Some(1),
                month: None,
                day_of_month: None,
                days_of_week: None,
                first_day_of_week: None,
                index: None,
            }),
            range: None,
        };
        let read: GraphEvent = serde_json::from_value(serde_json::json!({
            "id": "e1",
            "subject": "Standup",
            "recurrence": serde_json::to_value(&stored).expect("recurrence json"),
        }))
        .expect("event");
        let read = event_from_graph("calendar".to_string(), read);
        for copied in [read.recurrence, EventRecurrence::default()] {
            let patch = graph_event_from_patch(
                &EventPatch {
                    title: Some(Some("Renamed".to_string())),
                    recurrence: Some(RecurrenceEdit::Set(copied.clone())),
                    ..EventPatch::default()
                },
                CurrentSeries {
                    recurrence: Some(&stored),
                    ..CurrentSeries::default()
                },
            )
            .expect("patch payload");
            let value = serde_json::to_value(&patch).expect("patch json");
            assert!(value.get("recurrence").is_none(), "{copied:?}");
        }
    }

    /// Through `update` itself: a replacement rule is anchored on the
    /// fetched event's start, its DTSTART, which reaches the PATCH body on
    /// the wire. The stored range start (a Friday here) is earlier, and
    /// anchoring there would let Graph add meetings before the event start.
    #[tokio::test]
    async fn update_anchors_a_startless_recurrence_patch_on_the_series_start() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "originalStartTimeZone": "UTC",
            "start": {"dateTime": "2026-05-04T09:00:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "daily", "interval": 1},
                "range": {"type": "noEnd", "startDate": "2026-05-01"}
            }
        });
        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);

        update(
            account,
            EventId("calendar::e1".to_string()),
            recurrence_patch("FREQ=WEEKLY;BYDAY=MO", None),
        )
        .await
        .expect("update succeeds");

        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert_eq!(
            requests[1]
                .headers
                .get("if-match")
                .and_then(|value| value.to_str().ok()),
            Some("W/\"ck1\""),
            "Graph changeKey must be sent as its weak HTTP entity-tag"
        );
        let body: Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("patch carries a body"))
                .expect("patch body is json");
        assert_eq!(body["recurrence"]["range"]["startDate"], "2026-05-04");
        assert_eq!(body["recurrence"]["pattern"]["type"], "weekly");
        // RFC 5545's default week start, written explicitly because Graph's
        // own default is Sunday.
        assert_eq!(body["recurrence"]["pattern"]["firstDayOfWeek"], "monday");
    }

    /// A Monday series whose range Graph holds from the Friday before.
    fn series_with_an_earlier_range() -> Value {
        json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "seriesMaster",
            "isAllDay": false,
            "originalStartTimeZone": "UTC",
            "start": {"dateTime": "2026-05-04T09:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-05-04T10:00:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "weekly", "interval": 2, "daysOfWeek": ["monday"],
                    "firstDayOfWeek": "monday"},
                "range": {"type": "numbered", "startDate": "2026-05-01",
                    "numberOfOccurrences": 5}
            }
        })
    }

    #[tokio::test]
    async fn update_partial_recurrence_writes_guarded_replacement_and_native_range() {
        let exact = series_with_an_earlier_range();
        let mut inexact = exact.clone();
        inexact["recurrence"]["pattern"]["firstDayOfWeek"] = json!("unknown");
        inexact["recurrence"]["range"]["recurrenceTimeZone"] = json!("UTC");
        for (current, edit, expected) in [
            (
                &exact,
                RecurrenceEdit::Rule(
                    "FREQ=WEEKLY;INTERVAL=2;BYDAY=MO;COUNT=5"
                        .parse()
                        .expect("rule"),
                ),
                json!({
                    "type": "numbered", "startDate": "2026-05-04", "numberOfOccurrences": 5
                }),
            ),
            (
                &inexact,
                RecurrenceEdit::End(RecurrenceEnd::count(3).expect("count")),
                json!({
                    "type": "numbered", "startDate": "2026-05-01",
                    "recurrenceTimeZone": "UTC", "numberOfOccurrences": 3
                }),
            ),
            (
                &inexact,
                RecurrenceEdit::End(RecurrenceEnd::never()),
                json!({
                    "type": "noEnd", "startDate": "2026-05-01", "recurrenceTimeZone": "UTC"
                }),
            ),
            (
                &inexact,
                RecurrenceEdit::End(
                    RecurrenceEnd::until("20260518T080000Z".parse().expect("cutoff")).expect("end"),
                ),
                json!({
                    "type": "endDate", "startDate": "2026-05-01",
                    "recurrenceTimeZone": "UTC", "endDate": "2026-05-17"
                }),
            ),
            (
                &inexact,
                RecurrenceEdit::End(
                    RecurrenceEnd::until("20260518".parse().expect("cutoff")).expect("end"),
                ),
                json!({
                    "type": "endDate", "startDate": "2026-05-01",
                    "recurrenceTimeZone": "UTC", "endDate": "2026-05-18"
                }),
            ),
        ] {
            let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
            let patch = EventPatch {
                recurrence: Some(edit),
                ..EventPatch::default()
            };
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("recurrence edit succeeds");
            let requests = script.requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].method, reqwest::Method::PATCH);
            assert_eq!(requests[1].headers["if-match"], "W/\"ck1\"");
            let body: Value =
                serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
            assert_eq!(body["recurrence"]["range"], expected);
            assert_eq!(
                body["recurrence"]["pattern"],
                current["recurrence"]["pattern"]
            );
            assert!(body.get("start").is_none(), "{body}");
        }
    }

    #[tokio::test]
    async fn update_partial_recurrence_refuses_missing_state_and_end_clock_fields() {
        let current = series_with_an_earlier_range();
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        let end_patch = || EventPatch {
            recurrence: Some(RecurrenceEdit::End(RecurrenceEnd::never())),
            ..EventPatch::default()
        };
        for patch in [
            EventPatch {
                start: Some(read.start),
                ..end_patch()
            },
            EventPatch {
                is_all_day: Some(false),
                ..end_patch()
            },
        ] {
            let (account, script) = scripted_search_account_pages(vec![current.clone()]);
            let error = update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect_err("end edits refuse clock fields even when copied");
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert!(script.requests().is_empty());
        }

        for missing in ["recurrence", "pattern", "range"] {
            let mut row = current.clone();
            if missing == "recurrence" {
                row["type"] = json!("singleInstance");
                row.as_object_mut().expect("event").remove(missing);
            } else {
                row["recurrence"]
                    .as_object_mut()
                    .expect("series")
                    .remove(missing);
            }
            let (account, script) = scripted_search_account_pages(vec![row]);
            let error = update(account, EventId("calendar::e1".to_string()), end_patch())
                .await
                .expect_err("end edits require a stored pattern and range");
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert_eq!(script.requests().len(), 1);
        }
        let mut unresolved_zone = current;
        unresolved_zone["recurrence"]["range"]["recurrenceTimeZone"] = json!("Unknown Zone");
        let (account, script) = scripted_search_account_pages(vec![unresolved_zone]);
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::End(
                RecurrenceEnd::until("20260518T080000Z".parse().expect("cutoff")).expect("end"),
            )),
            ..EventPatch::default()
        };
        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("a timed cutoff needs the series clock");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(script.requests().len(), 1);

        let (account, script) = scripted_search_account_pages(vec![json!({
            "id": "e1", "changeKey": "ck1", "type": "singleInstance",
            "start": {"dateTime": "2026-05-04T09:00:00", "timeZone": "UTC"}
        })]);
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Rule("FREQ=DAILY".parse().expect("rule"))),
            ..EventPatch::default()
        };
        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("a new series needs a supplied start");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(script.requests().len(), 1);
    }

    /// A title edit from a full read copy, its start and its rule echoed,
    /// leaves the series as Graph holds it: no recurrence goes out, so the
    /// earlier range start, the interval phase and the `COUNT` origin stay.
    /// A start moved off the read still re-dates the range.
    #[tokio::test]
    async fn update_with_a_copied_start_keeps_the_stored_range() {
        let current = series_with_an_earlier_range();
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        for recurrence in [None, Some(RecurrenceEdit::Set(read.recurrence.clone()))] {
            let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
            let patch = EventPatch {
                title: Some(Some("Renamed".to_string())),
                start: Some(read.start.clone()),
                recurrence,
                ..EventPatch::default()
            };
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("update succeeds");
            let requests = script.requests();
            let body: Value =
                serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
            assert!(body.get("recurrence").is_none(), "{body}");
        }
        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);
        let patch = EventPatch {
            start: Some(timed("2026-05-11T09:00:00")),
            end: Some(timed("2026-05-11T10:00:00")),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("update succeeds");
        let requests = script.requests();
        let body: Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
        assert_eq!(body["recurrence"]["range"]["startDate"], "2026-05-11");
    }

    /// A rule or a clear on an occurrence row is refused after the fetch that
    /// classifies it, before any write.
    #[tokio::test]
    async fn update_refuses_a_recurrence_write_on_an_occurrence() {
        let occurrence = json!({
            "id": "o1",
            "changeKey": "ck1",
            "type": "occurrence",
            "originalStart": "2026-05-04T09:00:00Z",
            "start": {"dateTime": "2026-05-04T09:00:00.0000000", "timeZone": "UTC"},
        });
        for patch in [
            recurrence_patch("FREQ=DAILY", None),
            EventPatch {
                recurrence: Some(RecurrenceEdit::Rule("FREQ=DAILY".parse().expect("rule"))),
                ..EventPatch::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::End(RecurrenceEnd::never())),
                ..EventPatch::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::Clear),
                ..EventPatch::default()
            },
        ] {
            let (account, script) = scripted_search_account_pages(vec![occurrence.clone()]);
            let error = update(account, EventId("calendar::o1".to_string()), patch)
                .await
                .expect_err("an occurrence's schedule is the series'");
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert_eq!(script.requests().len(), 1, "only the fetch");
        }
    }

    /// A rule copied from an incomplete read that would replace the series is
    /// refused; the same rule built whole is written.
    #[tokio::test]
    async fn update_refuses_an_incomplete_recurrence_replacement() {
        let current = series_with_an_earlier_range();
        for (incomplete, requests) in [(true, 1), (false, 2)] {
            let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
            let mut patch = recurrence_patch("FREQ=WEEKLY;BYDAY=MO", None);
            if let Some(RecurrenceEdit::Set(recurrence)) = patch.recurrence.as_mut() {
                recurrence.incomplete = incomplete;
            }
            let result = update(account, EventId("calendar::e1".to_string()), patch).await;
            assert_eq!(result.is_err(), incomplete, "{result:?}");
            assert_eq!(script.requests().len(), requests);
        }
    }

    /// With no caller version and a read carrying no usable change key, a
    /// patch touching the schedule is refused before the write (it would send
    /// the stored recurrence back unguarded); a metadata-only patch still goes
    /// out unconditionally.
    #[tokio::test]
    async fn update_refuses_an_unguarded_schedule_edit() {
        let mut current = series_with_an_earlier_range();
        for key in [None, Some(""), Some("a\"b")] {
            match key {
                Some(key) => current["changeKey"] = json!(key),
                None => {
                    current.as_object_mut().unwrap().remove("changeKey");
                }
            }
            let moved = EventPatch {
                start: Some(timed("2026-05-11T09:00:00")),
                ..EventPatch::default()
            };
            for patch in [
                moved,
                recurrence_patch("FREQ=WEEKLY;BYDAY=TU", None),
                EventPatch {
                    recurrence: Some(RecurrenceEdit::Rule("FREQ=DAILY".parse().expect("rule"))),
                    ..EventPatch::default()
                },
                EventPatch {
                    recurrence: Some(RecurrenceEdit::End(RecurrenceEnd::never())),
                    ..EventPatch::default()
                },
            ] {
                let (account, script) =
                    scripted_search_account_pages(vec![current.clone(), json!({})]);
                let error = update(account, EventId("calendar::e1".to_string()), patch)
                    .await
                    .expect_err("an unguarded schedule edit");
                assert!(
                    matches!(
                        error.kind(),
                        bifrost_types::AccountErrorKind::Protocol(
                            bifrost_types::ProtocolErrorKind::MissingField
                        )
                    ),
                    "{error:?}"
                );
                assert_eq!(script.requests().len(), 1, "only the fetch");
            }
            let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
            let patch = EventPatch {
                title: Some(Some("Renamed".to_string())),
                ..EventPatch::default()
            };
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("a metadata edit needs no guard");
            let requests = script.requests();
            assert_eq!(requests.len(), 2);
            assert!(requests[1].headers.get("if-match").is_none());
        }
    }

    /// A series shown on its Oslo clock whose start is in the second pass of
    /// the October fall-back hour. A full read copy with a new title leaves
    /// the start off the wire (Graph holds it; its wall clock would name the
    /// first pass), while an edited start in that pass is still refused.
    #[tokio::test]
    async fn update_leaves_a_copied_second_pass_start_off_the_wire() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "seriesMaster",
            "isAllDay": false,
            "originalStartTimeZone": "W. Europe Standard Time",
            "start": {"dateTime": "2026-10-25T01:15:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-10-25T02:15:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["sunday"],
                    "firstDayOfWeek": "monday"},
                "range": {"type": "noEnd", "startDate": "2026-10-25",
                    "recurrenceTimeZone": "W. Europe Standard Time"}
            }
        });
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
        let patch = EventPatch {
            title: Some(Some("Renamed".to_string())),
            start: Some(read.start.clone()),
            end: read.end.clone(),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("a copied start is kept, not refused");
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        let body: Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
        assert!(body.get("start").is_none(), "{body}");
        assert!(body.get("recurrence").is_none(), "{body}");
        assert!(body.get("isAllDay").is_none(), "{body}");
        assert_eq!(body["subject"], "Renamed");

        let edited = EventTime::zoned_at(
            "2026-10-25T02:20:00".parse().unwrap(),
            read.start.timezone().expect("zoned"),
            "2026-10-25T01:20:00Z".parse().unwrap(),
        );
        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);
        let patch = EventPatch {
            start: Some(edited),
            ..EventPatch::default()
        };
        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("an edited second-pass start cannot be written");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(script.requests().len(), 1);
    }

    /// A title edit from an all-day read copy (start only, or both bounds)
    /// rewrites no dates: the UTC-projected dates need not be the civil ones
    /// Graph holds. A copy with nothing else to say sends no PATCH at all.
    /// An edited end beside a copied start still sends both.
    #[tokio::test]
    async fn update_leaves_copied_all_day_bounds_off_the_wire() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "start": {"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-03T00:00:00.0000000", "timeZone": "UTC"},
        });
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        for end in [None, read.end.clone()] {
            let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
            let patch = EventPatch {
                title: Some(Some("Renamed".to_string())),
                start: Some(read.start.clone()),
                end,
                ..EventPatch::default()
            };
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("a copied all-day start is kept");
            let requests = script.requests();
            assert_eq!(requests.len(), 2);
            let body: Value =
                serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
            assert_eq!(body, json!({"subject": "Renamed"}));
        }

        let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
        let patch = EventPatch {
            start: Some(read.start.clone()),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("nothing to change");
        assert_eq!(script.requests().len(), 1, "no PATCH");

        let mut on_own_clock = current.clone();
        on_own_clock["originalStartTimeZone"] = json!("UTC");
        let mut current = current;
        current["originalStartTimeZone"] = json!("UTC");
        let (account, script) =
            scripted_search_account_pages(vec![current, on_own_clock, json!({})]);
        let patch = EventPatch {
            start: Some(read.start.clone()),
            end: Some(EventTime::from_observed("2026-06-05", None)),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("an edited end");
        let requests = script.requests();
        let body: Value =
            serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
        assert_eq!(body["start"]["dateTime"], "2026-06-02T00:00:00.0000000");
        assert_eq!(body["end"]["dateTime"], "2026-06-05T00:00:00.0000000");
    }

    /// An all-day event kept on the Line Islands clock (UTC+14) whose UTC
    /// read shows it a day early. A copied start beside an extended end is
    /// written as the civil date Graph holds, read again on the event's own
    /// clock, both bounds at midnight in its zone; a pair empty in the
    /// projection but valid on the civil dates goes through. A key changed
    /// between the reads is a conflict and sends no PATCH.
    #[tokio::test]
    async fn a_mixed_all_day_pair_writes_the_copied_bound_as_its_civil_date() {
        const ZONE: &str = "Line Islands Standard Time";
        let projected = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "start": {"dateTime": "2026-06-01T10:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-03T10:00:00.0000000", "timeZone": "UTC"},
        });
        let own_clock = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "originalEndTimeZone": ZONE,
            "start": {"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": ZONE},
            "end": {"dateTime": "2026-06-04T00:00:00.0000000", "timeZone": ZONE},
        });
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(projected.clone()).expect("graph event"),
        );
        assert_eq!(read.start.value(), "2026-06-01");

        let extended = EventPatch {
            start: Some(read.start.clone()),
            end: Some(EventTime::from_observed("2026-06-06", None)),
            ..EventPatch::default()
        };
        let (account, script) =
            scripted_search_account_pages(vec![projected.clone(), own_clock.clone(), json!({})]);
        update(
            account,
            EventId("calendar::e1".to_string()),
            extended.clone(),
        )
        .await
        .expect("an extended end");
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[1]
                .headers
                .get("prefer")
                .and_then(|value| value.to_str().ok()),
            Some(format!("outlook.timezone=\"{ZONE}\"").as_str())
        );
        let body: Value =
            serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
        assert_eq!(
            body["start"],
            json!({"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": ZONE})
        );
        assert_eq!(
            body["end"],
            json!({"dateTime": "2026-06-06T00:00:00.0000000", "timeZone": ZONE})
        );
        assert_eq!(body["isAllDay"], true);

        // The end copied, the start moved onto the shown end's date: empty
        // as projected (June 3 to June 3), June 3 to June 4 as Graph holds it.
        let (account, script) =
            scripted_search_account_pages(vec![projected.clone(), own_clock.clone(), json!({})]);
        let patch = EventPatch {
            start: Some(EventTime::from_observed("2026-06-03", None)),
            end: read.end.clone(),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("valid on the civil dates");
        let body: Value = serde_json::from_slice(script.requests()[2].body.as_ref().expect("body"))
            .expect("json");
        assert_eq!(body["start"]["dateTime"], "2026-06-03T00:00:00.0000000");
        assert_eq!(body["end"]["dateTime"], "2026-06-04T00:00:00.0000000");

        let mut changed = own_clock.clone();
        changed["changeKey"] = json!("ck2");
        let (account, script) = scripted_search_account_pages(vec![projected.clone(), changed]);
        let error = update(
            account,
            EventId("calendar::e1".to_string()),
            extended.clone(),
        )
        .await
        .expect_err("changed between reads");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(script.requests().len(), 2);

        let timed_start = EventTime::from_observed("2026-06-03T15:30:00", Some(ZONE.into()));
        let (account, script) =
            scripted_search_account_pages(vec![projected, own_clock, json!({})]);
        let patch = EventPatch {
            start: Some(timed_start),
            end: read.end,
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("timed conversion");
        let body: Value = serde_json::from_slice(script.requests()[2].body.as_ref().expect("body"))
            .expect("json");
        assert_eq!(body["isAllDay"], false);
        assert_eq!(body["start"]["dateTime"], "2026-06-03T15:30:00");
        assert_eq!(body["end"]["dateTime"], "2026-06-04T00:00:00");
        assert_eq!(body["end"]["timeZone"], ZONE);
    }

    /// A one-bound all-day edit is completed into a pair: the kept bound is
    /// the civil date read on the event's own clock, the edited one as
    /// given. A lone bound named on another zone keeps the refusal.
    #[tokio::test]
    async fn a_one_bound_all_day_edit_keeps_the_other_bound_as_its_civil_date() {
        const ZONE: &str = "Line Islands Standard Time";
        let projected = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "start": {"dateTime": "2026-06-01T10:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-03T10:00:00.0000000", "timeZone": "UTC"},
        });
        let own_clock = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "originalEndTimeZone": ZONE,
            "start": {"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": ZONE},
            "end": {"dateTime": "2026-06-04T00:00:00.0000000", "timeZone": ZONE},
        });
        for (patch, start, end) in [
            (
                EventPatch {
                    end: Some(EventTime::from_observed("2026-06-06", None)),
                    ..EventPatch::default()
                },
                "2026-06-02",
                "2026-06-06",
            ),
            (
                EventPatch {
                    start: Some(EventTime::from_observed("2026-06-03", None)),
                    ..EventPatch::default()
                },
                "2026-06-03",
                "2026-06-04",
            ),
        ] {
            let (account, script) = scripted_search_account_pages(vec![
                projected.clone(),
                own_clock.clone(),
                json!({}),
            ]);
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("a one-bound all-day edit");
            let requests = script.requests();
            assert_eq!(requests.len(), 3);
            let body: Value =
                serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
            assert_eq!(
                body["start"],
                json!({"dateTime": format!("{start}T00:00:00.0000000"), "timeZone": ZONE})
            );
            assert_eq!(
                body["end"],
                json!({"dateTime": format!("{end}T00:00:00.0000000"), "timeZone": ZONE})
            );
        }

        let (account, script) = scripted_search_account_pages(vec![projected]);
        let patch = EventPatch {
            end: Some(EventTime::from_observed(
                "2026-06-06",
                Some("UTC".to_string()),
            )),
            ..EventPatch::default()
        };
        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("a lone bound on another zone");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(_)
            ),
            "{error:?}"
        );
        assert_eq!(script.requests().len(), 1);
    }

    /// The full read of an all-day series sent back with a new title and its
    /// shown rule (a recurrence echo) rewrites no dates: the copied bounds
    /// stay off the wire and the rule resolves as the echo it is.
    #[tokio::test]
    async fn an_all_day_series_copy_beside_its_rule_echo_rewrites_no_dates() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "seriesMaster",
            "isAllDay": true,
            "originalStartTimeZone": "UTC",
            "start": {"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-03T00:00:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "daily", "interval": 1},
                "range": {"type": "noEnd", "startDate": "2026-06-02", "recurrenceTimeZone": "UTC"},
            },
        });
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        assert!(read.recurrence.rrule.is_some());
        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);
        let patch = EventPatch {
            title: Some(Some("Renamed".to_string())),
            start: Some(read.start.clone()),
            end: read.end.clone(),
            recurrence: Some(RecurrenceEdit::Set(read.recurrence.clone())),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("a title edit");
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        let body: Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
        assert_eq!(body, json!({"subject": "Renamed"}));
    }

    /// A Tuesday-only all-day series kept on the New Zealand clock (UTC+12
    /// in June), whose UTC read shows its first day as Monday June 1.
    fn auckland_tuesday_series() -> (Value, Value) {
        const ZONE: &str = "New Zealand Standard Time";
        let projected = json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "seriesMaster",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "start": {"dateTime": "2026-06-01T12:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-02T12:00:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["tuesday"],
                    "firstDayOfWeek": "monday"},
                "range": {"type": "endDate", "startDate": "2026-06-02",
                    "endDate": "2026-06-30", "recurrenceTimeZone": ZONE},
            },
        });
        let own_clock = json!({
            "id": "e1",
            "changeKey": "ck1",
            "isAllDay": true,
            "originalStartTimeZone": ZONE,
            "originalEndTimeZone": ZONE,
            "start": {"dateTime": "2026-06-02T00:00:00.0000000", "timeZone": ZONE},
            "end": {"dateTime": "2026-06-03T00:00:00.0000000", "timeZone": ZONE},
        });
        (projected, own_clock)
    }

    #[tokio::test]
    async fn an_all_day_rule_and_copied_bounds_share_the_civil_start() {
        let (master, own_clock) = auckland_tuesday_series();
        let mut one_off = master.clone();
        one_off["type"] = json!("singleInstance");
        one_off["recurrence"] = Value::Null;

        for (projected, edit_end) in [(one_off.clone(), false), (one_off, true), (master, true)] {
            let read = event_from_graph(
                "calendar".to_string(),
                serde_json::from_value(projected.clone()).expect("graph event"),
            );
            let patch = EventPatch {
                start: Some(read.start),
                end: if edit_end {
                    Some(EventTime::from_observed("2026-06-05", None))
                } else {
                    read.end
                },
                recurrence: Some(RecurrenceEdit::Rule(
                    "FREQ=WEEKLY;BYDAY=TU,TH".parse().expect("rule"),
                )),
                ..EventPatch::default()
            };
            let (account, script) =
                scripted_search_account_pages(vec![projected, own_clock.clone(), json!({})]);
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("rule anchored on Tuesday");
            let requests = script.requests();
            assert_eq!(requests.len(), 3);
            assert_eq!(requests[2].headers["if-match"], "W/\"ck1\"");
            let body: Value =
                serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
            assert_eq!(body["recurrence"]["range"]["startDate"], "2026-06-02");
            assert_eq!(
                body["recurrence"]["range"]["recurrenceTimeZone"],
                "New Zealand Standard Time"
            );
            if edit_end {
                assert_eq!(body["start"]["dateTime"], "2026-06-02T00:00:00.0000000");
                assert_eq!(body["end"]["dateTime"], "2026-06-05T00:00:00.0000000");
            } else {
                assert!(body.get("start").is_none());
                assert!(body.get("end").is_none());
            }
        }
    }

    /// A startless rule replacing an all-day series is judged against, and
    /// anchored on, the civil date its own clock shows (Tuesday June 2), a
    /// day the UTC+12 calendar's UTC read shows as Monday:
    /// never the UTC projection's Monday, which would refuse a Tuesday rule
    /// as off its start. Keeping the series (an echo, a new `COUNT`, a later
    /// end) needs no date and sends no second read.
    #[tokio::test]
    async fn an_all_day_replacement_anchors_on_the_civil_date() {
        let (projected, own_clock) = auckland_tuesday_series();
        let (account, script) =
            scripted_search_account_pages(vec![projected.clone(), own_clock.clone(), json!({})]);
        update(
            account,
            EventId("calendar::e1".to_string()),
            recurrence_patch("FREQ=WEEKLY;BYDAY=TU,TH", None),
        )
        .await
        .expect("a Tuesday replacement");
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[1]
                .headers
                .get("prefer")
                .and_then(|value| value.to_str().ok()),
            Some("outlook.timezone=\"New Zealand Standard Time\"")
        );
        let body: Value =
            serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
        assert_eq!(body["recurrence"]["range"]["startDate"], "2026-06-02");
        assert!(body.get("start").is_none(), "{body}");

        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(projected.clone()).expect("graph event"),
        );
        for patch in [
            EventPatch {
                title: Some(Some("Renamed".to_string())),
                start: Some(read.start.clone()),
                end: read.end.clone(),
                recurrence: Some(RecurrenceEdit::Set(read.recurrence.clone())),
                ..EventPatch::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::End(RecurrenceEnd::count(3).expect("count"))),
                ..EventPatch::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::End(
                    RecurrenceEnd::until("20260714".parse().expect("cutoff")).expect("end"),
                )),
                ..EventPatch::default()
            },
        ] {
            let (account, script) =
                scripted_search_account_pages(vec![projected.clone(), json!({})]);
            update(account, EventId("calendar::e1".to_string()), patch)
                .await
                .expect("the series kept");
            let requests = script.requests();
            assert_eq!(requests.len(), 2, "no read on the event's own clock");
            assert!(requests[1].headers.get("prefer").is_none());
        }

        // A range read on another clock than the event's: the event's civil
        // date need not be the range's, so a replacement asks for a start,
        // before any second read.
        let mut other_clock = projected.clone();
        other_clock["recurrence"]["range"]["recurrenceTimeZone"] = json!("UTC");
        let (account, script) = scripted_search_account_pages(vec![other_clock]);
        let error = update(
            account,
            EventId("calendar::e1".to_string()),
            recurrence_patch("FREQ=WEEKLY;BYDAY=TU,TH", None),
        )
        .await
        .expect_err("no date on the range's clock");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(script.requests().len(), 1);

        // The event changed between the reads: a conflict, no PATCH.
        let mut changed = own_clock;
        changed["changeKey"] = json!("ck2");
        let (account, script) = scripted_search_account_pages(vec![projected, changed]);
        let error = update(
            account,
            EventId("calendar::e1".to_string()),
            recurrence_patch("FREQ=WEEKLY;BYDAY=TU,TH", None),
        )
        .await
        .expect_err("changed between reads");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(script.requests().len(), 2);
    }

    /// An all-day master with no stored range is anchored on its civil date
    /// once its own clock is read, and that zone is written on the range.
    #[tokio::test]
    async fn a_rangeless_all_day_master_anchors_on_its_civil_date() {
        let (mut projected, own_clock) = auckland_tuesday_series();
        projected
            .as_object_mut()
            .expect("event")
            .remove("recurrence");
        let (account, script) =
            scripted_search_account_pages(vec![projected, own_clock, json!({})]);
        update(
            account,
            EventId("calendar::e1".to_string()),
            recurrence_patch("FREQ=WEEKLY;BYDAY=TU", None),
        )
        .await
        .expect("anchored on the civil Tuesday");
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        let body: Value =
            serde_json::from_slice(requests[2].body.as_ref().expect("body")).expect("json");
        assert_eq!(body["recurrence"]["range"]["startDate"], "2026-06-02");
        assert_eq!(
            body["recurrence"]["range"]["recurrenceTimeZone"],
            "New Zealand Standard Time"
        );
    }

    /// An all-day series' start moved off its pattern is judged against the
    /// civil first date: the Tuesday series moved to a Wednesday is the
    /// caller's malformed move. The projected Monday would have made the
    /// series look already off its pattern and let the move through.
    #[tokio::test]
    async fn an_all_day_start_move_is_judged_against_the_civil_date() {
        let (projected, own_clock) = auckland_tuesday_series();
        let (account, script) =
            scripted_search_account_pages(vec![projected.clone(), own_clock, json!({})]);
        let patch = EventPatch {
            start: Some(EventTime::from_observed("2026-06-03", None)),
            end: Some(EventTime::from_observed("2026-06-04", None)),
            ..EventPatch::default()
        };
        let error = update(account, EventId("calendar::e1".to_string()), patch.clone())
            .await
            .expect_err("a Wednesday start under a Tuesday pattern");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ),
            "{error:?}"
        );
        assert_eq!(script.requests().len(), 2, "no PATCH");

        // A clock that cannot establish the date: whether the series already
        // disagreed is unknown, so the move is Unsupported, not blamed.
        let mut not_midnight = auckland_tuesday_series().1;
        not_midnight["start"]["dateTime"] = json!("2026-06-02T09:00:00.0000000");
        let (account, script) = scripted_search_account_pages(vec![projected, not_midnight]);
        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("undeterminable");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(script.requests().len(), 2);
    }

    /// A start moved off the kept weekly pattern is refused on `start`; one
    /// moved along it is written with the range moved too.
    #[tokio::test]
    async fn a_start_moved_off_the_kept_pattern_is_refused() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "seriesMaster",
            "originalStartTimeZone": "UTC",
            "start": {"dateTime": "2026-06-01T09:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-01T10:00:00.0000000", "timeZone": "UTC"},
            "recurrence": {
                "pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"], "firstDayOfWeek": "sunday"},
                "range": {"type": "noEnd", "startDate": "2026-06-01", "recurrenceTimeZone": "UTC"},
            },
        });
        let moved = |day: &str| EventPatch {
            start: Some(timed(&format!("{day}T09:00:00Z"))),
            end: Some(timed(&format!("{day}T10:00:00Z"))),
            ..EventPatch::default()
        };
        let (account, script) = scripted_search_account_pages(vec![current.clone()]);
        let error = update(
            account,
            EventId("calendar::e1".to_string()),
            moved("2026-06-02"),
        )
        .await
        .expect_err("a Tuesday start under a Monday pattern");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ),
            "{error:?}"
        );
        assert_eq!(script.requests().len(), 1);

        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);
        update(
            account,
            EventId("calendar::e1".to_string()),
            moved("2026-06-08"),
        )
        .await
        .expect("the next Monday");
        assert_eq!(script.requests().len(), 2);
    }

    /// A timed one-off read on the UTC clock and written back whole with a
    /// new title rewrites no time field (sending `timeZone: UTC` would rezone
    /// the event). An edited end beside the copied start goes alone. A copy
    /// gaining a weekly rule leaves the start off and dates the range on the
    /// event's own zone.
    #[tokio::test]
    async fn a_timed_copy_restates_no_zone() {
        let current = json!({
            "id": "e1",
            "changeKey": "ck1",
            "type": "singleInstance",
            "isAllDay": false,
            "originalStartTimeZone": "Eastern Standard Time",
            "start": {"dateTime": "2026-06-02T03:30:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-06-02T04:30:00.0000000", "timeZone": "UTC"},
        });
        let read = event_from_graph(
            "calendar".to_string(),
            serde_json::from_value(current.clone()).expect("graph event"),
        );
        let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
        let patch = EventPatch {
            title: Some(Some("Renamed".to_string())),
            start: Some(read.start.clone()),
            end: read.end.clone(),
            is_all_day: Some(false),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("a title edit");
        let body: Value = serde_json::from_slice(script.requests()[1].body.as_ref().expect("body"))
            .expect("json");
        assert_eq!(body, json!({"subject": "Renamed"}));

        let (account, script) = scripted_search_account_pages(vec![current.clone(), json!({})]);
        let patch = EventPatch {
            start: Some(read.start.clone()),
            end: Some(timed("2026-06-02T05:00:00")),
            ..EventPatch::default()
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("an extended end");
        let body: Value = serde_json::from_slice(script.requests()[1].body.as_ref().expect("body"))
            .expect("json");
        assert!(body.get("start").is_none(), "{body}");
        assert!(body.get("isAllDay").is_none(), "{body}");
        assert_eq!(body["end"]["dateTime"], "2026-06-02T05:00:00");

        // 03:30 UTC on June 2 is 23:30 on June 1 in New York: the series
        // starts on the event's own date, not the UTC one.
        let (account, script) = scripted_search_account_pages(vec![current, json!({})]);
        let patch = EventPatch {
            start: Some(read.start.clone()),
            ..recurrence_patch("FREQ=WEEKLY", None)
        };
        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("a one-off made weekly");
        let body: Value = serde_json::from_slice(script.requests()[1].body.as_ref().expect("body"))
            .expect("json");
        assert!(body.get("start").is_none(), "{body}");
        assert_eq!(body["recurrence"]["range"]["startDate"], "2026-06-01");
        assert_eq!(
            body["recurrence"]["range"]["recurrenceTimeZone"],
            "Eastern Standard Time"
        );
        assert_eq!(
            body["recurrence"]["pattern"]["daysOfWeek"],
            json!(["monday"])
        );
    }

    /// A delete whose read carried no change key goes out unguarded (the
    /// user asked for the event gone); one whose change key cannot be sent as
    /// an entity tag is refused before the DELETE.
    #[tokio::test]
    async fn a_delete_without_a_change_key_proceeds_and_a_broken_one_is_refused() {
        for read in [json!({"id": "e1"}), json!({"id": "e1", "changeKey": ""})] {
            let (account, script) = scripted_search_account_pages(vec![read, json!({})]);
            delete(account, EventId("calendar::e1".to_string()))
                .await
                .expect("an unguarded delete");
            let requests = script.requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].method, reqwest::Method::DELETE);
            assert!(requests[1].headers.get("if-match").is_none());
        }
        for key in ["a\"b", "ck 1"] {
            let (account, script) =
                scripted_search_account_pages(vec![json!({"id": "e1", "changeKey": key})]);
            let error = delete(account, EventId("calendar::e1".to_string()))
                .await
                .expect_err("a broken change key");
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Protocol(
                        bifrost_types::ProtocolErrorKind::MissingField
                    )
                ),
                "{error:?}"
            );
            assert_eq!(script.requests().len(), 1);
        }
    }

    /// A meeting removed elsewhere answers a delete as NotFound scoped to the
    /// event, at the change-key read and at the DELETE alike, so the consumer
    /// may infer it gone.
    #[tokio::test]
    async fn event_delete_of_a_gone_event_is_scoped_not_found_at_either_leg() {
        let gone = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::NOT_FOUND,
                json!({"error": {"code": "ErrorItemNotFound"}}),
            )
        };
        let read = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "e1", "changeKey": "ck1"}),
            )
        };
        for script in [vec![gone()], vec![read(), gone()]] {
            let legs = script.len();
            let client = crate::client::GraphClient::new("token");
            client.script_rest(script);
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            let id = EventId("calendar::e1".into());
            let error = delete(account, id.clone())
                .await
                .expect_err("a gone event is not reported deleted");
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Event)
                ),
                "{legs} legs: {:?}",
                error.kind()
            );
            assert_eq!(
                error.scope(),
                Some(&bifrost_types::ErrorScope::Event { id })
            );
            assert!(error.permits_absence_inference(bifrost_types::ResourceKind::Event));
            assert_eq!(client.take_rest_requests().len(), legs);
        }
    }

    #[tokio::test]
    async fn delete_uses_the_change_key_as_an_http_entity_tag() {
        let (account, script) =
            scripted_search_account_pages(vec![json!({"id":"e1", "changeKey":"ck1"}), json!({})]);

        delete(account, EventId("calendar::e1".to_string()))
            .await
            .expect("delete succeeds");

        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, reqwest::Method::GET);
        assert_eq!(requests[1].method, reqwest::Method::DELETE);
        assert_eq!(
            requests[1]
                .headers
                .get("if-match")
                .and_then(|value| value.to_str().ok()),
            Some("W/\"ck1\"")
        );
    }

    fn timed(value: &str) -> EventTime {
        EventTime::from_observed(value.to_string(), Some("UTC".to_string()))
    }

    fn create_with_times(start: &str, end: &str) -> EventCreate {
        let mut event = recurring_create("FREQ=DAILY");
        event.recurrence = EventRecurrence::default();
        event.start = timed(start);
        event.end = timed(end);
        event
    }

    /// An empty `start` has nothing to write: refused as the caller's
    /// malformed input before any request. Fails if the start arm of
    /// `reject_unusable_write_times` is removed from `create` (the empty
    /// script would then panic on the POST).
    #[tokio::test]
    async fn create_with_an_empty_start_is_refused_before_any_request() {
        let (account, script) = scripted_search_account_pages(Vec::new());

        let error = create(account, create_with_times("", "2026-06-02T13:00:00"))
            .await
            .expect_err("an empty start is malformed");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(script.requests().is_empty());
    }

    /// Graph's create needs an explicit end and none is invented: an empty
    /// end is `Unsupported` before any request. Fails if the end arm of
    /// `reject_unusable_write_times` is removed.
    #[tokio::test]
    async fn create_with_an_empty_end_is_refused_before_any_request() {
        let (account, script) = scripted_search_account_pages(Vec::new());

        let error = create(account, create_with_times("2026-06-02T12:00:00", " "))
            .await
            .expect_err("an empty end cannot be created");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        ));
        assert!(script.requests().is_empty());
    }

    /// A create copied from a read marked `incomplete` is refused before any
    /// request, with a rule or with nothing at all (Graph delivers an
    /// unreadable pattern as an empty marked series).
    #[tokio::test]
    async fn create_copied_from_an_incomplete_read_is_refused_before_any_request() {
        for rrule in [Some("FREQ=DAILY".to_string()), None] {
            let (account, script) = scripted_search_account_pages(Vec::new());
            let mut event = create_with_times("2026-06-02T12:00:00", "2026-06-02T13:00:00");
            event.recurrence = bifrost_types::EventRecurrence {
                rrule,
                incomplete: true,
                ..bifrost_types::EventRecurrence::default()
            };

            let error = create(account, event)
                .await
                .expect_err("a marked create is refused");

            assert!(matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
            ));
            assert!(script.requests().is_empty());
        }
    }

    /// The empty-start refusal runs before the fetch and before the
    /// calendar-move refusal (which would otherwise answer `Unsupported`).
    /// Fails if the guard is removed from `update` or moved after
    /// `reject_calendar_move`.
    #[tokio::test]
    async fn update_with_an_empty_start_is_refused_before_anything_else() {
        let (account, script) = scripted_search_account_pages(Vec::new());
        let patch = EventPatch {
            calendar_id: Some(CalendarId("elsewhere".to_string())),
            start: Some(timed("")),
            ..EventPatch::default()
        };

        let error = update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect_err("an empty start is malformed");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(script.requests().is_empty());
    }

    /// A patch carrying an empty end alongside its start. The start goes out, the end is omitted so the stored one is untouched, and no
    /// `dateTime: ""` reaches the wire. Fails if the blank-end filter in
    /// `graph_event_from_patch` is removed.
    #[tokio::test]
    async fn update_echoing_an_empty_end_omits_it_and_keeps_the_start() {
        let (account, script) =
            scripted_search_account_pages(vec![json!({"id": "e1", "changeKey": "ck1"}), json!({})]);
        let patch = EventPatch {
            start: Some(timed("2026-06-02T12:00:00")),
            end: Some(timed("")),
            ..EventPatch::default()
        };

        update(account, EventId("calendar::e1".to_string()), patch)
            .await
            .expect("an echoed empty end is accepted");

        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        let body: Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("patch carries a body"))
                .expect("patch body is json");
        assert_eq!(body["start"]["dateTime"], "2026-06-02T12:00:00");
        assert!(body.get("end").is_none());
    }

    /// An end-only patch is ordered against the fetched start only when the
    /// write is guarded by that fetch: with no caller version it is refused
    /// before the write, while a caller version from an older read is sent
    /// so `If-Match` reports the conflict rather than a range error.
    #[tokio::test]
    async fn update_orders_one_bound_only_against_the_snapshot_it_writes_over() {
        let fetched = json!({
            "id": "e1",
            "changeKey": "ck2",
            "isAllDay": false,
            "start": {"dateTime": "2026-07-01T14:00:00.0000000", "timeZone": "UTC"},
            "end": {"dateTime": "2026-07-01T15:00:00.0000000", "timeZone": "UTC"},
        });
        let inverted = |expected_version| EventPatch {
            end: Some(timed("2026-07-01T13:30:00")),
            expected_version,
            ..EventPatch::default()
        };

        let (account, script) = scripted_search_account_pages(vec![fetched.clone(), json!({})]);
        let error = update(account, EventId("calendar::e1".to_string()), inverted(None))
            .await
            .expect_err("an end before the stored start");
        assert!(
            matches!(error.kind(), bifrost_types::AccountErrorKind::Request(_)),
            "{error:?}"
        );
        assert_eq!(script.requests().len(), 1);

        let (mut account, script) = scripted_search_account_pages(vec![fetched, json!({})]);
        account.capabilities.mutation.concurrency =
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::EVENT_UPDATE,
            );
        let stale = bifrost_types::ServerVersion::etag(
            bifrost_types::Protocol::Graph,
            bifrost_types::ObjectType::CalendarEvent,
            "W/\"ck1\"",
        );
        update(
            account,
            EventId("calendar::e1".to_string()),
            inverted(Some(stale)),
        )
        .await
        .expect("a stale caller version is left to If-Match");
        assert_eq!(script.requests().len(), 2);
    }

    /// An empty end alone is not a time change: it must neither be sent nor
    /// drive the all-day inference. Fails if the blank-end filter is applied
    /// to the payload but not to `effective_all_day` / `isAllDay`.
    #[test]
    fn an_empty_end_alone_touches_no_time_field() {
        let patch = graph_event_from_patch(
            &EventPatch {
                title: Some(Some("Renamed".to_string())),
                end: Some(timed("")),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert!(value.get("end").is_none());
        assert!(value.get("isAllDay").is_none());
    }

    /// An empty attendee list is how a patch clears attendees; it was
    /// omitted from the body, so the old attendees stayed.
    #[test]
    fn graph_event_patch_with_no_attendees_clears_them() {
        let patch = graph_event_from_patch(
            &EventPatch {
                attendees: Some(Vec::new()),
                ..EventPatch::default()
            },
            CurrentSeries::default(),
        )
        .expect("patch payload");
        let value = serde_json::to_value(&patch).expect("patch json");
        assert_eq!(value.get("attendees"), Some(&json!([])));

        // A patch not touching attendees still leaves them alone.
        let untouched = graph_event_from_patch(&EventPatch::default(), CurrentSeries::default())
            .expect("patch");
        let value = serde_json::to_value(&untouched).expect("patch json");
        assert!(value.get("attendees").is_none());
    }

    /// RFC 5545 takes whatever a rule leaves out from DTSTART, so a bare
    /// MONTHLY or a YEARLY with only BYMONTH is the start's day of the month
    /// (and day of the year), not something Graph cannot express.
    #[test]
    fn graph_recurrence_takes_missing_values_from_the_start() {
        let monthly = graph_recurrence_from_rrule("FREQ=MONTHLY", "2026-06-02")
            .expect("bare MONTHLY maps")
            .pattern
            .expect("pattern");
        assert_eq!(monthly.kind.as_deref(), Some("absoluteMonthly"));
        assert_eq!(monthly.day_of_month, Some(2));

        let yearly = graph_recurrence_from_rrule("FREQ=YEARLY;BYMONTH=6", "2026-06-02")
            .expect("YEARLY with BYMONTH maps")
            .pattern
            .expect("pattern");
        assert_eq!(yearly.kind.as_deref(), Some("absoluteYearly"));
        assert_eq!(yearly.month, Some(6));
        assert_eq!(yearly.day_of_month, Some(2));

        let bare_yearly = graph_recurrence_from_rrule("FREQ=YEARLY", "2026-06-02")
            .expect("bare YEARLY maps")
            .pattern
            .expect("pattern");
        assert_eq!(bare_yearly.month, Some(6));
        assert_eq!(bare_yearly.day_of_month, Some(2));

        // 2026-06-02 is a Tuesday.
        let weekly = graph_recurrence_from_rrule("FREQ=WEEKLY", "2026-06-02")
            .expect("bare WEEKLY maps")
            .pattern
            .expect("pattern");
        assert_eq!(weekly.days_of_week, Some(vec!["tuesday".to_string()]));
    }

    /// WKST changes which weeks an every-other-week rule lands on, so it is
    /// carried as `firstDayOfWeek` on weekly patterns (RFC 5545's default
    /// Monday when absent) and read back only where it differs from Monday
    /// and matters.
    #[test]
    fn wkst_is_carried_as_first_day_of_week_and_round_trips() {
        let first_day = |rrule: &str| {
            graph_recurrence_from_rrule(rrule, "2026-06-01")
                .expect("rule maps")
                .pattern
                .expect("pattern")
                .first_day_of_week
        };
        assert_eq!(
            first_day("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO;WKST=SU").as_deref(),
            Some("sunday")
        );
        assert_eq!(
            first_day("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO").as_deref(),
            Some("monday")
        );
        // A pattern that is not weekly has no week start to carry.
        assert_eq!(first_day("FREQ=DAILY;WKST=SU"), None);

        let round_trip = |rrule: &str| {
            let recurrence = graph_recurrence_from_rrule(rrule, "2026-06-01").expect("rule maps");
            rrule_from_graph(&recurrence).expect("rrule")
        };
        assert_eq!(
            round_trip("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO;WKST=SU"),
            "FREQ=WEEKLY;BYDAY=MO;INTERVAL=2;WKST=SU"
        );
        assert_eq!(
            round_trip("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO"),
            "FREQ=WEEKLY;BYDAY=MO;INTERVAL=2"
        );

        // A Graph weekly pattern with no `firstDayOfWeek` is read at Graph's
        // documented default, Sunday.
        let mut recurrence =
            graph_recurrence_from_rrule("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO", "2026-06-01")
                .expect("rule maps");
        recurrence
            .pattern
            .as_mut()
            .expect("pattern")
            .first_day_of_week = None;
        assert_eq!(
            rrule_from_graph(&recurrence).as_deref(),
            Some("FREQ=WEEKLY;BYDAY=MO;INTERVAL=2;WKST=SU")
        );
    }

    fn rrule_verdict(rrule: &str) -> &'static str {
        match graph_recurrence_rule(rrule) {
            Ok(_) => "ok",
            Err(RecurrenceRefusal::Unsupported(_)) => "unsupported",
            Err(RecurrenceRefusal::Malformed { .. }) => "malformed",
        }
    }

    /// Each rule here was once turned into something other than what it
    /// says: dropped whole (a one-off event), or written with a part Graph
    /// ignores for that pattern type, or with an unparseable value quietly
    /// defaulted. Every one is now refused, and the refusal says whether the
    /// rule is valid but beyond Graph (`unsupported`) or not an RRULE at all
    /// (`malformed`).
    #[test]
    fn rrules_graph_cannot_take_are_refused_by_kind() {
        let cases = [
            // Valid RFC 5545 that Graph's patternedRecurrence cannot hold.
            ("FREQ=DAILY;BYHOUR=9", "unsupported"),
            ("FREQ=WEEKLY;BYDAY=MO;X-NAME=1", "unsupported"),
            ("FREQ=HOURLY", "unsupported"),
            ("FREQ=DAILY;INTERVAL=2;BYDAY=MO,TU,WE,TH,FR", "unsupported"),
            ("FREQ=MONTHLY;BYMONTHDAY=13;BYDAY=FR", "unsupported"),
            ("FREQ=MONTHLY;BYMONTHDAY=1,15", "unsupported"),
            ("FREQ=MONTHLY;BYMONTHDAY=-2", "unsupported"),
            ("FREQ=YEARLY;BYMONTHDAY=-1", "unsupported"),
            ("FREQ=MONTHLY;BYMONTH=6;BYMONTHDAY=1", "unsupported"),
            ("FREQ=WEEKLY;BYDAY=MO;BYSETPOS=1", "unsupported"),
            ("FREQ=MONTHLY;BYDAY=MO;BYSETPOS=5", "unsupported"),
            ("FREQ=MONTHLY;BYDAY=1MO,1TU", "unsupported"),
            ("FREQ=MONTHLY;BYDAY=5MO", "unsupported"),
            ("FREQ=MONTHLY;BYDAY=2MO;BYSETPOS=1", "unsupported"),
            ("FREQ=YEARLY;BYMONTHDAY=15", "unsupported"),
            // Not an RRULE.
            ("", "malformed"),
            ("BYDAY=MO", "malformed"),
            ("FREQ=SOMETIMES", "malformed"),
            ("FREQ=DAILY;GARBAGE", "malformed"),
            ("FREQ=DAILY;FOO=1", "malformed"),
            ("FREQ=DAILY;FREQ=WEEKLY", "malformed"),
            ("FREQ=DAILY;INTERVAL=abc", "malformed"),
            ("FREQ=DAILY;INTERVAL=0", "malformed"),
            ("FREQ=DAILY;COUNT=3;UNTIL=20290602", "malformed"),
            ("FREQ=DAILY;UNTIL=2029", "malformed"),
            ("FREQ=WEEKLY;BYDAY=MO,XX", "malformed"),
            ("FREQ=WEEKLY;BYDAY=2MO", "malformed"),
            ("FREQ=YEARLY;BYMONTH=13;BYMONTHDAY=1", "malformed"),
            ("FREQ=WEEKLY;WKST=XX", "malformed"),
            // Accepted: the shape is Graph's own, or an equivalent one, or
            // RFC 5545 takes the missing values from DTSTART.
            ("FREQ=DAILY", "ok"),
            ("FREQ=DAILY;BYDAY=MO,TU,WE,TH,FR", "ok"),
            ("FREQ=MONTHLY", "ok"),
            ("FREQ=MONTHLY;BYDAY=2MO", "ok"),
            ("FREQ=MONTHLY;BYDAY=-1FR", "ok"),
            ("FREQ=YEARLY", "ok"),
            ("FREQ=YEARLY;BYMONTH=6", "ok"),
            ("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO;WKST=MO", "ok"),
            ("freq=weekly;byday=mo,we;", "malformed"),
            ("FREQ=WEEKLY;BYDAY=MO;WKST=MO", "ok"),
            ("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO;WKST=SU", "ok"),
            ("FREQ=MONTHLY;BYMONTHDAY=15;UNTIL=20290602T000000Z", "ok"),
            ("FREQ=YEARLY;BYMONTH=6;BYMONTHDAY=2;COUNT=5", "ok"),
            ("FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1", "ok"),
        ];
        for (rrule, expected) in cases {
            assert_eq!(rrule_verdict(rrule), expected, "{rrule:?}");
        }
    }

    #[test]
    fn graph_event_create_writes_relative_yearly_recurrence() {
        let patch = graph_event_from_create(&EventCreate {
            calendar_id: CalendarId("calendar".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed(
                "2026-06-29T12:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-29T13:00:00".to_string(),
                Some("UTC".to_string()),
            ),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence {
                rrule: Some(
                    "FREQ=YEARLY;BYMONTH=6;BYDAY=MO;BYSETPOS=-1;UNTIL=20290602".to_string(),
                ),
                ..EventRecurrence::default()
            },
        })
        .expect("create payload");
        let recurrence = patch
            .recurrence
            .expect("recurrence write")
            .expect("a series, not a clear");
        let pattern = recurrence.pattern.expect("pattern");
        let range = recurrence.range.expect("range");

        assert_eq!(pattern.kind.as_deref(), Some("relativeYearly"));
        assert_eq!(pattern.month, Some(6));
        assert_eq!(pattern.days_of_week, Some(vec!["monday".to_string()]));
        assert_eq!(pattern.index.as_deref(), Some("last"));
        assert_eq!(range.kind.as_deref(), Some("endDate"));
        assert_eq!(range.end_date.as_deref(), Some("2029-06-02"));
    }

    #[test]
    fn search_hit_id_round_trips_through_mailbox_scope() {
        let event = event_from_graph(
            MAILBOX_SCOPE.to_string(),
            GraphEvent {
                id: "e1".to_string(),
                subject: Some("Planning".to_string()),
                body: None,
                location: None,
                start: Some(graph_time("2026-06-02T12:00:00")),
                end: Some(graph_time("2026-06-02T13:00:00")),
                is_all_day: Some(false),
                show_as: None,
                sensitivity: None,
                organizer: None,
                attendees: None,
                original_start: None,
                series_master_id: None,
                recurrence: None,
                web_link: None,
                response_status: None,
                is_cancelled: None,
                change_key: None,
                original_start_time_zone: None,
                row_type: None,
            },
        );

        let (calendar_id, event_id) =
            split_event_id(&event.id.0, AccountOperation::EventGet).expect("split");
        assert_eq!(calendar_id, MAILBOX_SCOPE);
        assert_eq!(event_id, "e1");

        let account = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token"),
            crate::account::PushMode::GraphSubscriptions,
        );
        assert_eq!(
            event_url(&account, &calendar_id, &event_id),
            "/me/events/e1"
        );
    }

    #[test]
    fn event_url_routes_calendar_scoped_ids_through_calendar_collection() {
        let account = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token"),
            crate::account::PushMode::GraphSubscriptions,
        );
        assert_eq!(
            event_url(&account, "calendar", "e1"),
            "/me/calendars/calendar/events/e1"
        );
    }

    #[test]
    fn event_search_path_uses_default_events_collection() {
        assert_eq!(event_search_path("/me", None), "/me/events");
        assert_eq!(
            event_search_path("/me", Some(&CalendarId("calendar with spaces".to_string()))),
            "/me/calendars/calendar%20with%20spaces/events"
        );
    }

    #[test]
    fn graph_search_api_support_requires_unscoped_default_mailbox_search() {
        let account = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token"),
            crate::account::PushMode::GraphSubscriptions,
        );
        assert!(graph_search_api_supported(
            &account,
            &EventSearchRequest {
                calendar_id: None,
                query: "planning".to_string(),
                page_cursor: None,
                limit: None,
                include_cancelled: false,
            }
        ));
        assert!(!graph_search_api_supported(
            &account,
            &EventSearchRequest {
                calendar_id: Some(CalendarId("calendar".to_string())),
                query: "planning".to_string(),
                page_cursor: None,
                limit: None,
                include_cancelled: false,
            }
        ));
        assert!(!graph_search_api_supported(
            &account,
            &EventSearchRequest {
                calendar_id: None,
                query: " ".to_string(),
                page_cursor: None,
                limit: None,
                include_cancelled: false,
            }
        ));

        let shared = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token").for_shared_mailbox("shared"),
            crate::account::PushMode::GraphSubscriptions,
        );
        assert!(!graph_search_api_supported(
            &shared,
            &EventSearchRequest {
                calendar_id: None,
                query: "planning".to_string(),
                page_cursor: None,
                limit: None,
                include_cancelled: false,
            }
        ));
    }

    #[test]
    fn graph_event_search_request_serializes_entity_type_and_fields() {
        let request = GraphSearchRequest {
            requests: vec![GraphSearchEntityRequest {
                entity_types: vec!["event"],
                query: GraphSearchQuery {
                    query_string: "planning".to_string(),
                },
                from: 0,
                size: 10,
                fields: EVENT_SEARCH_FIELDS,
            }],
        };
        let value = serde_json::to_value(&request).expect("search request json");

        assert_eq!(value["requests"][0]["entityTypes"], json!(["event"]));
        assert_eq!(value["requests"][0]["query"]["queryString"], "planning");
        assert_eq!(value["requests"][0]["size"], 10);
        assert_eq!(value["requests"][0]["fields"][0], "id");
    }

    fn scripted_search_account(
        body: serde_json::Value,
    ) -> (
        GraphAccount,
        std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>,
    ) {
        scripted_search_account_pages(vec![body])
    }

    fn scripted_search_account_pages(
        bodies: Vec<serde_json::Value>,
    ) -> (
        GraphAccount,
        std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>,
    ) {
        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use std::sync::Arc;

        let script = ScriptedDispatch::new(bodies.into_iter().map(|body| Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: bytes::Bytes::from(body.to_string()),
        }));
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client = crate::client::GraphClient::with_account_net(
            net,
            "https://graph.contoso.test/v1.0",
            token_source,
        );
        let account =
            GraphAccount::new_for_tests(client, crate::account::PushMode::GraphSubscriptions);
        (account, script)
    }

    fn local_search_request(include_cancelled: bool) -> EventSearchRequest {
        let mut request = EventSearchRequest::new("planning");
        request.calendar_id = Some(CalendarId("calendar".to_string()));
        request.include_cancelled = include_cancelled;
        request
    }

    fn cancelled_and_live_page() -> serde_json::Value {
        json!({
            "value": [
                {"id": "gone", "subject": "Planning", "isCancelled": true},
                {"id": "live", "subject": "Planning", "isCancelled": false}
            ]
        })
    }

    #[tokio::test]
    async fn local_search_drops_cancelled_events_by_default() {
        let (account, _script) = scripted_search_account(cancelled_and_live_page());

        let page = search(account, local_search_request(false))
            .await
            .expect("search loads");

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].native_id, "calendar::live");
        assert_eq!(page.estimated_total, None);
    }

    #[tokio::test]
    async fn local_search_keeps_cancelled_events_when_included() {
        let (account, _script) = scripted_search_account(cancelled_and_live_page());

        let page = search(account, local_search_request(true))
            .await
            .expect("search loads");

        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].status, EventStatus::Cancelled);
    }

    #[tokio::test]
    async fn local_search_limit_counts_only_surviving_events() {
        let (account, _script) = scripted_search_account(cancelled_and_live_page());
        let mut request = local_search_request(false);
        request.limit = Some(1);

        let page = search(account, request).await.expect("search loads");

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].native_id, "calendar::live");
    }

    /// The event-search walk refusing a repeated `nextLink` reports the
    /// provider's contract breach, as every other Graph walk does. It was
    /// mapped through the calendar's local `Unsupported` helper, telling the
    /// operator the account cannot search events at all.
    #[tokio::test]
    async fn a_repeated_event_search_link_is_a_provider_contract_violation() {
        let link = "https://graph.contoso.test/v1.0/me/calendars/calendar/events?page=2";
        let page = json!({"value": [], "@odata.nextLink": link});
        let (account, _script) = scripted_search_account_pages(vec![page.clone(), page]);

        let error = search(account, local_search_request(false))
            .await
            .expect_err("a repeated page link must refuse the walk");

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        );
        assert_eq!(
            error.recovery(),
            &bifrost_types::RecoveryClass::ProviderContractViolation
        );
    }

    fn search_api_page() -> serde_json::Value {
        json!({
            "value": [{
                "hitsContainers": [{
                    "hits": [
                        {"resource": {"id": "gone", "subject": "Planning", "isCancelled": true}},
                        {"resource": {"id": "live", "subject": "Planning"}}
                    ],
                    "moreResultsAvailable": true
                }]
            }]
        })
    }

    #[tokio::test]
    async fn search_api_drops_cancelled_but_advances_offset_by_raw_hits() {
        let (account, _script) = scripted_search_account(search_api_page());

        let page = search(account, EventSearchRequest::new("planning"))
            .await
            .expect("search loads");

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].status, EventStatus::Confirmed);
        assert_eq!(page.estimated_total, None);
        assert_eq!(
            page.next_cursor,
            Some(search_api_cursor(&EventSearchRequest::new("planning"), 2))
        );
    }

    fn search_api_cursor(request: &EventSearchRequest, from: u32) -> bifrost_types::PageCursor {
        encode_search_cursor(
            super::super::TEST_PAGE_OWNER,
            &SearchWalk::of(request),
            SearchPosition::SearchApi { from },
        )
    }

    fn assert_restart_paging(error: &AccountError) {
        assert!(
            error.chain().iter().any(|cause| matches!(
                cause,
                bifrost_types::Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                    field: Some("page_cursor"),
                    ..
                })
            )),
            "{error:?}"
        );
    }

    /// A page with no raw hits that still claims more results cannot advance,
    /// so it fails as the provider's contract breach instead of reading as
    /// the end of the results.
    #[tokio::test]
    async fn search_api_page_without_hits_claiming_more_is_a_contract_violation() {
        let (account, _script) = scripted_search_account(json!({
            "value": [{
                "hitsContainers": [{ "hits": [], "moreResultsAvailable": true }]
            }]
        }));

        let error = search(account, EventSearchRequest::new("planning"))
            .await
            .expect_err("a stalled continuation is not exhaustion");

        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            ),
            "{error:?}"
        );
    }

    /// A zero limit is answered on both lanes after the cursor checks and
    /// before any request.
    #[tokio::test]
    async fn a_zero_limit_event_search_sends_nothing_on_either_lane() {
        for calendar in [None, Some(CalendarId("work".to_string()))] {
            let (account, script) = scripted_search_account_pages(Vec::new());
            let mut request = EventSearchRequest::new("planning");
            request.calendar_id = calendar.clone();
            request.limit = Some(0);

            let page = search(account.clone(), request.clone())
                .await
                .expect("a zero limit is answered");

            assert!(page.items.is_empty(), "{calendar:?}");
            assert_eq!(page.next_cursor, None, "{calendar:?}");
            assert!(script.requests().is_empty(), "{calendar:?}");

            request.page_cursor = Some(b"garbage".to_vec().into());
            let error = search(account, request)
                .await
                .expect_err("the cursor is still checked");
            assert_restart_paging(&error);
        }
    }

    /// A hit the server returned without a resource still occupies an offset
    /// slot: the next `from` counts wire hits, not projected events.
    #[tokio::test]
    async fn search_api_offset_counts_hits_without_a_resource() {
        let (account, _script) = scripted_search_account(json!({
            "value": [{
                "hitsContainers": [{
                    "hits": [{}, {"resource": {"id": "live", "subject": "Planning"}}],
                    "moreResultsAvailable": true
                }]
            }]
        }));

        let page = search(account, EventSearchRequest::new("planning"))
            .await
            .expect("search loads");

        assert_eq!(page.items.len(), 1);
        assert_eq!(
            page.next_cursor,
            Some(search_api_cursor(&EventSearchRequest::new("planning"), 2))
        );
    }

    /// A Search API continuation resumes at its offset under the same
    /// criteria, and is refused before any request under edited text, an
    /// edited cancelled filter or a named calendar.
    #[tokio::test]
    async fn search_api_cursor_resumes_only_its_own_search() {
        let first = EventSearchRequest::new("planning");
        let cursor = search_api_cursor(&first, 2);

        let (account, script) = scripted_search_account(search_api_page());
        let mut same = first.clone();
        same.page_cursor = Some(cursor.clone());
        search(account, same).await.expect("same search resumes");
        let sent: serde_json::Value =
            serde_json::from_slice(script.requests()[0].body.as_deref().expect("body"))
                .expect("json body");
        assert_eq!(sent["requests"][0]["from"], 2);

        let mut edited_text = EventSearchRequest::new("budget");
        edited_text.page_cursor = Some(cursor.clone());
        let mut edited_filter = first.clone();
        edited_filter.include_cancelled = true;
        edited_filter.page_cursor = Some(cursor.clone());
        let mut calendar = first.clone();
        calendar.calendar_id = Some(CalendarId("calendar".to_string()));
        calendar.page_cursor = Some(cursor);
        for request in [edited_text, edited_filter, calendar] {
            let (account, script) = scripted_search_account_pages(Vec::new());
            let error = search(account, request).await.expect_err("other criteria");
            assert_restart_paging(&error);
            assert!(script.requests().is_empty());
        }
    }

    /// A Search API position is served only on a route that runs the Search
    /// API, even when its walk matches: a shared mailbox searches locally.
    #[tokio::test]
    async fn search_api_cursor_is_refused_on_a_shared_mailbox() {
        let shared = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token").for_shared_mailbox("shared"),
            crate::account::PushMode::GraphSubscriptions,
        );
        let mut request = EventSearchRequest::new("planning");
        request.page_cursor = Some(encode_search_cursor(
            &shared.page_owner,
            &SearchWalk::of(&request),
            SearchPosition::SearchApi { from: 2 },
        ));

        let error = search(shared, request).await.expect_err("not served");
        assert_restart_paging(&error);
    }

    /// A local continuation keeps its calendar and text: the minted cursor
    /// resumes the same search, and an edited one restarts paging instead of
    /// walking the old calendar's link under the new criteria.
    #[tokio::test]
    async fn local_search_cursor_resumes_only_its_own_search() {
        let (account, _script) = scripted_search_account(cancelled_and_live_page());
        let mut first = local_search_request(true);
        first.limit = Some(1);
        let page = search(account, first.clone()).await.expect("first page");
        let cursor = page.next_cursor.expect("a second row remains");

        let (account, _script) = scripted_search_account(cancelled_and_live_page());
        let mut same = first.clone();
        same.page_cursor = Some(cursor.clone());
        let page = search(account, same).await.expect("same search resumes");
        assert_eq!(page.items[0].native_id, "calendar::live");

        let mut edited_text = first.clone();
        edited_text.query = "budget".to_string();
        let mut other_calendar = first.clone();
        other_calendar.calendar_id = Some(CalendarId("other".to_string()));
        for mut request in [edited_text, other_calendar] {
            request.page_cursor = Some(cursor.clone());
            let (account, script) = scripted_search_account_pages(Vec::new());
            let error = search(account, request).await.expect_err("other criteria");
            assert_restart_paging(&error);
            assert!(script.requests().is_empty());
        }
    }

    #[tokio::test]
    async fn search_api_keeps_cancelled_when_included() {
        let (account, _script) = scripted_search_account(search_api_page());
        let mut request = EventSearchRequest::new("planning");
        request.include_cancelled = true;

        let page = search(account, request).await.expect("search loads");

        assert_eq!(page.items.len(), 2);
    }

    #[test]
    fn rsvp_status_maps_to_graph_action() {
        assert_eq!(rsvp_action(RsvpStatus::Accepted).unwrap(), "accept");
        assert_eq!(rsvp_action(RsvpStatus::Declined).unwrap(), "decline");
        assert_eq!(
            rsvp_action(RsvpStatus::Tentative).unwrap(),
            "tentativelyAccept"
        );
        assert!(rsvp_action(RsvpStatus::NeedsAction).is_err());
    }
}

#[cfg(test)]
mod sync_identity_tests {
    use super::*;

    #[test]
    fn sync_event_identity_is_accepted_by_the_typed_calendar_parser() {
        {
            let ty = bifrost_types::ObjectType::CalendarEvent;
            let scope = bifrost_types::CursorScope::FolderType {
                folder: bifrost_types::FolderId("calendar".into()),
                ty,
            };
            let id = super::super::inventory::sync_object_id(&scope, "event");
            assert_eq!(
                split_event_id(&id.0, AccountOperation::EventGet).expect("typed id"),
                ("calendar".to_string(), "event".to_string())
            );
        }
    }
}
