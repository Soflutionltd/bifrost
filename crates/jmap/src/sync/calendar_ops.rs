//! Calendar and CalendarEvent account doors.

use super::calendar_mapping::*;
use crate::calendar::CalendarGet;
use crate::calendar_event::query::Filter as EventFilter;
use crate::calendar_event::{
    CalendarEvent as JmapCalendarEvent, CalendarEventGet, CalendarEventId, CalendarEventSet,
};
use crate::core::query::Filter as QueryFilter;
use crate::sync::page_cursor::PageKind;
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, Calendar, CalendarEvent, EventCreate, EventId,
    EventPatch, EventRange, EventSearchRequest, EventStatus, Page, RsvpStatus,
};

pub(crate) type CalendarRoute = super::pim_route::PimRoute<crate::core::capability::Calendars>;

const PAGE_LIMIT: usize = 250;

/// The user's own calendars, then each colleague's, every id qualified with
/// its owner. A shared calendar is never the default: the default names
/// where an unscoped create lands, which is always the user's own account.
pub(crate) fn calendars_list(
    primary: Option<CalendarRoute>,
    shares: Vec<CalendarRoute>,
) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
    Box::pin(async move {
        super::pim_route::union(
            primary,
            shares,
            AccountOperation::CalendarsList,
            |route| async move {
                let response = route.call(CalendarGet::new()).await?;
                response
                    .into_list()
                    .into_iter()
                    .map(|calendar| {
                        let mut calendar = calendar_from_jmap(calendar)?;
                        calendar.id = bifrost_types::CalendarId(route.qualify(&calendar.id.0));
                        if route.is_shared() {
                            calendar.is_default = false;
                        }
                        Ok(calendar)
                    })
                    .collect()
            },
        )
        .await
    })
}

/// Project a native event onto its consumer identity: id and calendar carry
/// the route's owner, provenance stays native.
fn qualify_event(route: &CalendarRoute, mut event: CalendarEvent) -> CalendarEvent {
    event.id = EventId(route.qualify(&event.id.0));
    event.calendar_id = bifrost_types::CalendarId(route.qualify(&event.calendar_id.0));
    event
}

/// `range.calendar_id` is native on `calendars`' account.
pub(crate) fn events_in_range(
    calendars: CalendarRoute,
    range: EventRange,
) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
    Box::pin(async move {
        let filter = range_filter(&range)?;
        let criteria = super::page_cursor::walk_criteria(&filter);
        let cursor = CalendarPages::decode_page_cursor(
            super::page_cursor::unbind_account(
                range.page_cursor.clone(),
                calendars.id_str(),
                AccountOperation::EventsInRange,
            )?,
            &criteria,
            AccountOperation::EventsInRange,
        )?;
        let query = crate::calendar_event::CalendarEventQuery::new()
            .filter(filter)
            .limit(limit(range.limit))
            .calculate_total(true);
        let query = CalendarPages::anchor_query(query, cursor.as_ref());
        let response = calendars
            .call(query)
            .await
            .map_err(CalendarPages::page_call_err(
                AccountOperation::EventsInRange,
                cursor.is_some(),
            ))?;
        // Before the total, before the cursor, before hydration: an
        // inconsistent continuation must expose no items and no successor.
        CalendarPages::verify_query_state(
            cursor.as_ref(),
            response.query_state(),
            AccountOperation::EventsInRange,
        )?;
        let total = response
            .total()
            .map(|total| usize_to_u64(total, AccountOperation::EventsInRange))
            .transpose()?;
        let next_cursor = super::page_cursor::bind_account(
            CalendarPages::next_cursor(
                cursor.as_ref(),
                response.position(),
                response.ids(),
                total,
                response.query_state(),
                &criteria,
                AccountOperation::EventsInRange,
            )?,
            calendars.id_str(),
        );
        let hydrated = get_events(
            &calendars,
            response.into_ids(),
            Some(range.calendar_id.0.as_str()),
            AccountOperation::EventsInRange,
        )
        .await?;
        // The query selected matching occurrences but returns master ids.
        // Retain that decision when recurrence or timezone needs server context.
        let events = hydrated
            .events
            .into_iter()
            .filter(|event| range.admits(event))
            .map(|event| qualify_event(&calendars, event))
            .collect::<Vec<_>>();
        Ok(Page {
            truncated: false,
            items: events,
            next_cursor,
            estimated_total: total,
            failed_ids: calendars.qualify_all(hydrated.failed_ids),
            skipped_scopes: Vec::new(),
        })
    })
}

fn range_filter(range: &EventRange) -> Result<QueryFilter<EventFilter>, AccountError> {
    Ok(QueryFilter::and(vec![
        QueryFilter::from(EventFilter::in_calendar(range.calendar_id.0.clone())),
        QueryFilter::from(EventFilter::after(jmap_utc_filter_time(
            &range.start,
            "start",
        )?)),
        QueryFilter::from(EventFilter::before(jmap_utc_filter_time(
            &range.end, "end",
        )?)),
    ]))
}

/// `event` is the native id on `calendars`' account.
pub(crate) fn get(
    calendars: CalendarRoute,
    event: EventId,
) -> AccountFuture<Result<CalendarEvent, AccountError>> {
    Box::pin(async move {
        // A single-event read reports a conversion failure as itself. The
        // per-item `failed_ids` lane exists so one unrepresentable event
        // cannot destroy a page of neighbours; with a page of one there is
        // no neighbour to protect, and swallowing the reason would leave
        // the caller with "no event" for an event the server did return.
        let (raw, version) = get_raw_event(
            &calendars,
            CalendarEventId::new(event.0),
            AccountOperation::EventGet,
        )
        .await?;
        event_from_jmap(raw, AccountOperation::EventGet).map(|mut event| {
            event.version = Some(version);
            qualify_event(&calendars, event)
        })
    })
}

/// `event.calendar_id` is native on `calendars`' account.
pub(crate) fn create(
    calendars: CalendarRoute,
    event: EventCreate,
) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
    Box::pin(async move {
        validate_shared_recurrence(
            &event.recurrence,
            Some(&event.start),
            event.is_all_day(),
            AccountOperation::EventCreate,
        )?;
        validate_shared_attendees(&event.attendees, AccountOperation::EventCreate)?;
        let mut set = CalendarEventSet::new();
        let create_id = set.create_item(jmap_create_from_event(
            &event,
            AccountOperation::EventCreate,
        )?);
        let mut response = calendars
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::EventCreate))?;
        // Unscoped on purpose: a create has no object id to name, and
        // `notFound` is not a create SetError (RFC 8620 s5.3).
        let event = response
            .created(&create_id)
            .map_err(super::error::answer_error(AccountOperation::EventCreate))?;
        Ok(super::error::created_or_unidentified(
            event.id().as_ref().map(CalendarEventId::as_str),
            AccountOperation::EventCreate,
            "CalendarEvent/set",
        )
        .map(|id| EventId(calendars.qualify(&id))))
    })
}

/// `event` and `patch.calendar_id` are native on `calendars`' account; the
/// caller has already refused a move across owners.
pub(crate) fn update(
    calendars: CalendarRoute,
    event: EventId,
    patch: EventPatch,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let expected = super::mutation::caller_state(
            patch.expected_version.as_ref(),
            AccountOperation::EventUpdate,
            calendars.id().as_str(),
        )?;
        let id = CalendarEventId::new(event.0);
        // A patch that changes only the recurrence rule carries neither the
        // event start nor its all-day flag, yet `UNTIL` conversion and the
        // start/duration write both need them. Read the current server state
        // for exactly the fields the patch leaves unset rather than defaulting
        // to a timed, floating event and mangling the value. An attendee patch
        // needs the read too: JSCalendar `participants` holds the owner
        // participant beside the attendees, so writing the attendee list as a
        // whole-map replacement without carrying the owner over would silently
        // delete the organizer from the event.
        let context = if event_patch_needs_current(&patch) {
            let (raw, _) =
                get_raw_event(&calendars, id.clone(), AccountOperation::EventUpdate).await?;
            event_context_from_patch(&patch, Some(&raw))
        } else {
            event_context_from_patch(&patch, None)
        };
        if let Some(recurrence) = &patch.recurrence {
            validate_shared_recurrence(
                recurrence,
                context.start.as_ref(),
                context.is_all_day,
                AccountOperation::EventUpdate,
            )?;
        }
        if let Some(attendees) = &patch.attendees {
            validate_shared_attendees(attendees, AccountOperation::EventUpdate)?;
        }
        let jmap_patch =
            jmap_patch_from_event_patch(&patch, &context, AccountOperation::EventUpdate)?;
        let mut set = CalendarEventSet::new();
        if let Some(state) = expected {
            set = set.if_in_state(state);
        }
        set.update_item(id.clone(), jmap_patch);
        let mut response = calendars
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::EventUpdate))?;
        response.updated(&id).map_err(event_answer_error(
            &calendars,
            &id,
            AccountOperation::EventUpdate,
        ))?;
        Ok(())
    })
}

pub(crate) fn delete(
    calendars: CalendarRoute,
    event: EventId,
) -> AccountFuture<Result<(), AccountError>> {
    delete_if_version(calendars, event, None)
}

pub(crate) fn delete_if_version(
    calendars: CalendarRoute,
    event: EventId,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let expected = super::mutation::caller_state(
            expected_version.as_ref(),
            AccountOperation::EventDelete,
            calendars.id().as_str(),
        )?;
        let id = CalendarEventId::new(event.0);
        let mut set = CalendarEventSet::new().destroy([id.clone()]);
        if let Some(state) = expected {
            set = set.if_in_state(state);
        }
        let mut response = calendars
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::EventDelete))?;
        // A vanished event stays a scoped `NotFound`: the shared
        // absent-target policy (`AccountOperation::skips_absent_target`)
        // absorbs absence for mail edits only.
        response.destroyed(&id).map_err(event_answer_error(
            &calendars,
            &id,
            AccountOperation::EventDelete,
        ))
    })
}

/// The per-item refusal adapter for a write to one event, scoped to its
/// consumer-facing id so `notFound` is a `NotFound` naming that event.
fn event_answer_error(
    calendars: &CalendarRoute,
    id: &CalendarEventId,
    operation: AccountOperation,
) -> impl Fn(crate::Error) -> AccountError + Send + 'static {
    super::error::scoped_answer_error(
        operation,
        bifrost_types::ErrorScope::Event {
            id: EventId(calendars.qualify(id.as_str())),
        },
    )
}

pub(crate) fn rsvp(
    calendars: CalendarRoute,
    self_emails: Vec<String>,
    event: EventId,
    status: RsvpStatus,
) -> AccountFuture<Result<(), AccountError>> {
    rsvp_if_version(calendars, self_emails, event, status, None)
}

/// Answer an invitation.
///
/// On the user's own calendar the participant answered for is the
/// signed-in user (`self_emails`). On a colleague's calendar it is the
/// calendar owner, as an Outlook delegate answers on a manager's calendar:
/// the participant whose `calendarAddress` is one of the shared account's
/// `ParticipantIdentity` addresses (see [`RsvpAs`]).
///
/// The participant is chosen from a read, so the write is guarded by the
/// state that read observed: a concurrent edit that changed which
/// participant the key names fails the write instead of answering for the
/// wrong person. A caller version is the guard instead when given, and one
/// that differs from the read's state is refused before the write. The
/// answer is sent to the organizer (`sendSchedulingMessages`) only for a
/// participant identified by address (never the sole-attendee guess, who may
/// be someone else), on an invitation the user's server did not originate
/// (`isOrigin` false), and for a real answer: on the organizer's own copy a
/// status change would send a meeting update to the attendees instead, and
/// draft-26 s5.9.2 sends no REPLY for a change back to `needs-action`.
pub(crate) fn rsvp_if_version(
    calendars: CalendarRoute,
    self_emails: Vec<String>,
    event: EventId,
    status: RsvpStatus,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let operation = AccountOperation::EventRsvp;
        let expected = super::mutation::caller_state(
            expected_version.as_ref(),
            operation,
            calendars.id().as_str(),
        )?
        .map(str::to_owned);
        let id = CalendarEventId::new(event.0);
        let delegate_addresses = if calendars.is_shared() {
            Some(participant_identity_addresses(&calendars, operation).await?)
        } else {
            None
        };
        let (current, version) = get_raw_event(&calendars, id.clone(), operation).await?;
        let read_state = version.expected_jmap_state(calendars.id().as_str(), operation)?;
        if read_state.is_empty() {
            return Err(super::error::contract_violation(
                operation,
                None,
                "CalendarEvent/get answered without a usable state",
            ));
        }
        if let Some(expected) = expected.as_deref()
            && expected != read_state
        {
            return Err(super::error::concurrency_conflict(
                operation,
                "the event changed since the caller's version; read it again before answering"
                    .into(),
            ));
        }
        let answer_as = match &delegate_addresses {
            Some(addresses) => RsvpAs::Delegate(addresses),
            None => RsvpAs::SignedIn(&self_emails),
        };
        let (patch, identified) =
            jmap_rsvp_patch_from_participants(current.participants(), answer_as, status)
                .map_err(|message| unsupported(operation, message))?;
        let reply = identified && !current.is_origin() && status != RsvpStatus::NeedsAction;
        let mut set = CalendarEventSet::new()
            .if_in_state(read_state.to_owned())
            .send_scheduling_messages(reply);
        set.update_item(id.clone(), patch);
        let mut response = calendars.call(set).await.map_err(to_acct_err(operation))?;
        response
            .updated(&id)
            .map_err(event_answer_error(&calendars, &id, operation))?;
        Ok(())
    })
}

/// The scheduling addresses a shared calendar account answers as: its
/// `ParticipantIdentity` objects (draft-26 s3).
async fn participant_identity_addresses(
    calendars: &CalendarRoute,
    operation: AccountOperation,
) -> Result<Vec<String>, AccountError> {
    let response = calendars
        .call(crate::participant_identity::ParticipantIdentityGet::new())
        .await
        .map_err(to_acct_err(operation))?;
    Ok(response
        .into_list()
        .iter()
        .filter_map(|identity| identity.calendar_address())
        .filter(|address| !address.is_empty())
        .map(str::to_owned)
        .collect())
}

/// `request.calendar_id` is native on `calendars`' account.
pub(crate) fn search(
    calendars: CalendarRoute,
    request: EventSearchRequest,
) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
    Box::pin(async move {
        let text = QueryFilter::from(EventFilter::text(request.query.clone()));
        let filter = match &request.calendar_id {
            Some(calendar) => QueryFilter::and(vec![
                text,
                QueryFilter::from(EventFilter::in_calendar(calendar.0.clone())),
            ]),
            None => text,
        };
        // The cancelled filter is applied after hydration, so it selects the
        // walk as much as the query filter does.
        let criteria = super::page_cursor::walk_criteria(&(&filter, request.include_cancelled));
        let cursor = CalendarPages::decode_page_cursor(
            super::page_cursor::unbind_account(
                request.page_cursor,
                calendars.id_str(),
                AccountOperation::EventSearch,
            )?,
            &criteria,
            AccountOperation::EventSearch,
        )?;
        let query = crate::calendar_event::CalendarEventQuery::new()
            .filter(filter)
            .limit(limit(request.limit))
            .calculate_total(true);
        let query = CalendarPages::anchor_query(query, cursor.as_ref());
        let response = calendars
            .call(query)
            .await
            .map_err(CalendarPages::page_call_err(
                AccountOperation::EventSearch,
                cursor.is_some(),
            ))?;
        // Before the total, before the cursor, before hydration: an
        // inconsistent continuation must expose no items and no successor.
        CalendarPages::verify_query_state(
            cursor.as_ref(),
            response.query_state(),
            AccountOperation::EventSearch,
        )?;
        let total = response
            .total()
            .map(|total| usize_to_u64(total, AccountOperation::EventSearch))
            .transpose()?;
        // A requested calendar is a server-side `inCalendar` condition, so
        // an event in several calendars matches whichever of them the walk
        // names, and the server's total counts this calendar's hits.
        //
        // The cancelled filter is client-side (draft-26 has no status filter
        // condition, and `get_events` always hydrates `status`), so the
        // server's count includes cancelled events dropped here; reporting
        // it would be a number the consumer cannot reconcile against the
        // pages it receives, and no total is the honest answer then. The
        // cursor stays live either way - it addresses the server-side result
        // set, and a page whose every hit was cancelled is legitimately empty
        // with more pages behind it.
        let reported_total = if request.include_cancelled {
            total
        } else {
            None
        };
        let next_cursor = super::page_cursor::bind_account(
            CalendarPages::next_cursor(
                cursor.as_ref(),
                response.position(),
                response.ids(),
                total,
                response.query_state(),
                &criteria,
                AccountOperation::EventSearch,
            )?,
            calendars.id_str(),
        );
        let hydrated = get_events(
            &calendars,
            response.into_ids(),
            request
                .calendar_id
                .as_ref()
                .map(|calendar| calendar.0.as_str()),
            AccountOperation::EventSearch,
        )
        .await?;
        let events = hydrated
            .events
            .into_iter()
            .filter(|event| request.include_cancelled || event.status != EventStatus::Cancelled)
            .map(|event| qualify_event(&calendars, event))
            .collect();
        Ok(Page {
            truncated: false,
            items: events,
            next_cursor,
            estimated_total: reported_total,
            failed_ids: calendars.qualify_all(hydrated.failed_ids),
            skipped_scopes: Vec::new(),
        })
    })
}

/// The result of hydrating a page of event ids: the events that
/// materialized, plus every submitted id that did not produce one.
struct HydratedEvents {
    events: Vec<CalendarEvent>,
    failed_ids: Vec<String>,
}

/// `in_calendar` is the native calendar a scoped walk runs in; see
/// [`in_view`].
async fn get_events(
    calendars: &CalendarRoute,
    ids: Vec<CalendarEventId>,
    in_calendar: Option<&str>,
    operation: AccountOperation,
) -> Result<HydratedEvents, AccountError> {
    if ids.is_empty() {
        return Ok(HydratedEvents {
            events: Vec::new(),
            failed_ids: Vec::new(),
        });
    }
    let requested = ids
        .iter()
        .cloned()
        .map(CalendarEventId::into_string)
        .collect::<Vec<_>>();
    let response = calendars
        .call(CalendarEventGet::new().ids(ids))
        .await
        .map_err(to_acct_err(operation))?;
    let version = bifrost_types::ServerVersion::jmap_state(
        calendars.id().as_str(),
        bifrost_types::ObjectType::CalendarEvent,
        response.state().to_string(),
    );
    let not_found = response.not_found().to_vec();
    let mut hydrated = reconcile_events(
        requested,
        &not_found,
        response.into_list(),
        in_calendar,
        operation,
    );
    for event in &mut hydrated.events {
        event.version = Some(version.clone());
    }
    Ok(hydrated)
}

/// Split a `CalendarEvent/get` answer into hydrated events and the ids the
/// walk could not hand back an event for.
///
/// Two distinct losses land in the same lane. An id the server answered in
/// neither `list` nor `notFound` has simply vanished from the page, the
/// shape `contacts.rs::reconcile_cards` exists to prevent: read as absence
/// it looks like a deletion. And an event `event_from_jmap` refuses - a
/// modified recurrence override, multiple or excluded recurrence rules, an
/// unknown participant role - is a resource the provider fetched but could
/// not materialize, which is precisely what `Page::failed_ids` is for.
/// Before this, one such event anywhere in the queried window failed the
/// entire call, permanently, because the event does not go away.
fn reconcile_events(
    requested: Vec<String>,
    not_found: &[CalendarEventId],
    list: Vec<JmapCalendarEvent>,
    in_calendar: Option<&str>,
    operation: AccountOperation,
) -> HydratedEvents {
    let not_found = not_found
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut seen = std::collections::HashSet::new();
    let requested = requested
        .into_iter()
        .filter(|id| seen.insert(id.clone()))
        .collect::<Vec<_>>();
    let answers = crate::core::answer::read_answers(&requested, list, &not_found, |object| {
        object
            .id()
            .map(CalendarEventId::into_string)
            .filter(|id| !id.is_empty())
    });
    let mut events = Vec::new();
    let mut failed_ids = Vec::new();
    for (id, answer) in answers {
        match answer {
            crate::core::answer::IdAnswer::Ok(event) => {
                match in_view(&event, in_calendar) {
                    Membership::Member => {}
                    Membership::Left => continue,
                    Membership::Malformed => {
                        failed_ids.push(id);
                        continue;
                    }
                }
                match event_from_jmap(event, operation) {
                    Ok(mut event) => {
                        if let Some(calendar) = in_calendar {
                            event.calendar_id = bifrost_types::CalendarId(calendar.to_owned());
                            event.provenance.calendar_native = Some(calendar.to_owned());
                        }
                        events.push(event);
                    }
                    Err(_) => failed_ids.push(id),
                }
            }
            _ => failed_ids.push(id),
        }
    }
    HydratedEvents { events, failed_ids }
}

enum Membership {
    Member,
    /// A valid membership set without the walk's calendar: the event moved
    /// out of it between the query and this read, so it is not in this view.
    Left,
    /// No valid membership set (absent, malformed, or empty, none of which
    /// draft-26 permits): a hydration failure, not evidence of a move.
    Malformed,
}

/// Whether a hydrated event belongs to the calendar a walk is scoped to.
///
/// An event can sit in several calendars, and the projection names one of
/// them. A walk scoped to calendar `b` must show the event as being in `b`
/// even when another member sorts first, so the caller projects the walk's
/// calendar - but only after this read confirms membership, because the
/// query's `inCalendar` held when the query ran, not necessarily now.
fn in_view(event: &JmapCalendarEvent, in_calendar: Option<&str>) -> Membership {
    let Some(calendar) = in_calendar else {
        return Membership::Member;
    };
    // Read the raw map: the typed `calendar_ids()` set drops `false` members,
    // which would turn a malformed `{"a": true, "b": false}` into a clean
    // move out of `b`. Draft-26 makes every value `true`.
    let Some(members) = event
        .as_properties()
        .get("calendarIds")
        .and_then(serde_json::Value::as_object)
    else {
        return Membership::Malformed;
    };
    if members.is_empty()
        || members
            .values()
            .any(|value| value != &serde_json::Value::Bool(true))
    {
        return Membership::Malformed;
    }
    if members.contains_key(calendar) {
        Membership::Member
    } else {
        Membership::Left
    }
}

async fn get_raw_event(
    calendars: &CalendarRoute,
    id: CalendarEventId,
    operation: AccountOperation,
) -> Result<(JmapCalendarEvent, bifrost_types::ServerVersion), AccountError> {
    let response = calendars
        .call(CalendarEventGet::new().ids([id.clone()]))
        .await
        .map_err(to_acct_err(operation))?;
    let version = bifrost_types::ServerVersion::jmap_state(
        calendars.id().as_str(),
        bifrost_types::ObjectType::CalendarEvent,
        response.state().to_string(),
    );
    let not_found = response.not_found().contains(&id);
    let answer_context = response.answer_context;
    let consumer_id = calendars.qualify(id.as_str());
    super::single_get::require_one(
        response.into_list(),
        |event| event.id().is_some_and(|returned| returned == id),
        not_found,
        answer_context,
        &consumer_id,
        operation,
        bifrost_types::ErrorScope::Event {
            id: EventId(consumer_id.clone()),
        },
    )
    .map(|event| (event, version))
}

/// The calendar page walk's parameters for the shared anchored, state-pinned
/// page cursor (`page_cursor`): the id marker, the query builder, and the
/// wording of its diagnostics. Behaviour is not a parameter.
pub(super) struct CalendarPages;

impl PageKind for CalendarPages {
    type ItemId = CalendarEventId;
    type Query = crate::calendar_event::CalendarEventQuery;

    const COLLECTION: &'static str = "calendar";
    const ITEM: &'static str = "event";
    const ID_LABEL: &'static str = "event";
    const METHOD: &'static str = "CalendarEvent/query";
    const REPEAT: &'static str = "walk";

    fn query_from_start(
        query: crate::calendar_event::CalendarEventQuery,
    ) -> crate::calendar_event::CalendarEventQuery {
        query.position(0)
    }

    fn query_after(
        query: crate::calendar_event::CalendarEventQuery,
        anchor: &str,
    ) -> crate::calendar_event::CalendarEventQuery {
        query.anchor(anchor).anchor_offset(1)
    }
}

fn limit(value: Option<u32>) -> usize {
    value
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(PAGE_LIMIT)
}

fn usize_to_u64(value: usize, operation: AccountOperation) -> Result<u64, AccountError> {
    u64::try_from(value).map_err(|error| {
        super::error::unsupported_error(
            operation,
            None,
            bifrost_types::UnsupportedReason::DataRepresentation,
            format!("JMAP calendar total does not fit u64: {error}"),
        )
    })
}

fn unsupported(operation: AccountOperation, message: &str) -> AccountError {
    super::error::unsupported_error(
        operation,
        None,
        bifrost_types::UnsupportedReason::DataRepresentation,
        message,
    )
}

pub(super) fn to_acct_err(
    operation: AccountOperation,
) -> impl FnOnce(crate::Error) -> AccountError + Send + 'static {
    move |error| {
        super::error::into_account_error(error, super::error::JmapErrorContext::new(operation))
    }
}

#[cfg(test)]
mod tests;
