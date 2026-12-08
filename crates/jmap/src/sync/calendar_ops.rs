//! Calendar and CalendarEvent account doors.

use super::calendar_mapping::*;
use crate::calendar::CalendarGet;
use crate::calendar_event::query::Filter as EventFilter;
use crate::calendar_event::{
    CalendarEvent as JmapCalendarEvent, CalendarEventGet, CalendarEventId, CalendarEventSet,
};
use crate::core::query::Filter as QueryFilter;
use crate::sync::page_cursor::PageKind;
use bifrost_types::calendar::RangeWindow;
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
        // Named window bounds are resolved once, then planned on the viewer's
        // clock, so the wire filter and the post-hydration guard read one
        // window.
        let mut range = range;
        range.start = resolve_bound(range.start);
        range.end = resolve_bound(range.end);
        let window = range.window().map_err(range_window_error)?;
        let filter = range_filter(&range.calendar_id, &window)?;
        // Two viewers can send the same labels, and two windows can widen to
        // the same filter: a continuation belongs to the whole plan.
        let criteria = super::page_cursor::walk_criteria(&(
            &filter,
            window.zone().name(),
            window.start(),
            window.end(),
            window.dates(),
        ));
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
            // Floating rows and the filter labels are read on the viewer's
            // clock (draft-ietf-jmap-calendars section 5.4), not Etc/UTC.
            .time_zone(window.zone().name())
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
        //
        // A series travels whole: admitted when its master or any patched
        // occurrence is, and then with every patched occurrence, in range or
        // not. Filtering an exception out while keeping its master would let
        // the consumer's expansion put the meeting back at the slot the
        // exception moved it from.
        let events = hydrated
            .series
            .into_iter()
            .filter(|series| range_admits_series(&window, series))
            .flat_map(Series::into_events)
            .map(|event| qualify_event(&calendars, event))
            .collect::<Vec<_>>();
        Ok(Page {
            truncated: false,
            items: events,
            next_cursor,
            // The server counts query hits, which are series; a series
            // projects to one item per patched occurrence besides its master,
            // so the count is not the item total the page promises.
            estimated_total: None,
            failed_ids: calendars.qualify_all(hydrated.failed_ids),
            skipped_scopes: Vec::new(),
        })
    })
}

/// A series is in range when its master or any patched occurrence is.
fn range_admits_series(window: &RangeWindow, series: &Series) -> bool {
    window.admits(&series.master) || series.instances.iter().any(|event| window.admits(event))
}

/// The server compares event ends and starts as wall clocks on the query's
/// `timeZone` clock, so the labels are `RangeWindow::label_cover`'s: the
/// window widened across any fold or gap that could put an overlapping row's
/// label outside it, and one second below the start for the strict `after`.
/// The guard prunes what the widening lets in.
fn range_filter(
    calendar: &bifrost_types::CalendarId,
    window: &RangeWindow,
) -> Result<QueryFilter<EventFilter>, AccountError> {
    let (after, before) = window.label_cover();
    Ok(QueryFilter::and(vec![
        QueryFilter::from(EventFilter::in_calendar(calendar.0.clone())),
        QueryFilter::from(EventFilter::after(jmap_filter_label(after, "start")?)),
        QueryFilter::from(EventFilter::before(jmap_filter_label(before, "end")?)),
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
        let operation = AccountOperation::EventGet;
        let (native, key) = split_occurrence_id(&event.0);
        let (raw, version) = get_raw_event(
            &calendars,
            CalendarEventId::new(native),
            &event.0,
            operation,
        )
        .await?;
        let projected = match key {
            None => event_from_jmap(raw, operation)?,
            // A listed occurrence id reads that occurrence alone. The series
            // was returned but holds no patched occurrence under the key any
            // more (excluded, reverted, or the series rebased): absent, as
            // this client read it, so no consumer settles absence on it.
            Some(key) => occurrence_from_jmap(&raw, key, operation)?.ok_or_else(|| {
                let id = calendars.qualify(&event.0);
                super::error::local_not_found(
                    operation,
                    bifrost_types::ResourceKind::Event,
                    &id,
                    bifrost_types::ErrorScope::Event {
                        id: EventId(id.clone()),
                    },
                )
            })?,
        };
        let mut projected = qualify_event(&calendars, projected);
        projected.version = Some(version);
        Ok(projected)
    })
}

/// `event.calendar_id` is native on `calendars`' account.
pub(crate) fn create(
    calendars: CalendarRoute,
    event: EventCreate,
) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
    Box::pin(async move {
        // A create copied from a read marked `incomplete` is refused before
        // any I/O whatever it carries: its schedule is what the read could
        // carry, and an empty marked value (a keyless occurrence, a series
        // whose only override key was dropped) cannot be told from a series.
        // An Outlook user copying a meeting series expects the copy to repeat
        // as the original does or to be told it cannot, never a copy on a
        // different schedule or a silent one-off.
        if event.recurrence.incomplete {
            return Err(unsupported(
                AccountOperation::EventCreate,
                "this JMAP recurrence was copied from an incomplete read; creating a series from it would drop what the read lost",
            ));
        }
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
    let patch = patch.without_recurrence_echo();
    Box::pin(async move {
        let operation = AccountOperation::EventUpdate;
        if let (native, Some(key)) = split_occurrence_id(&event.0) {
            return update_occurrence(&calendars, native, key, &event.0, patch).await;
        }
        // A recurrence marked `incomplete` lists the dates a read could
        // carry, not the ones the series holds, and this write replaces the
        // series' dates from it. Replayed after the stored keys were repaired,
        // or onto another series, it would delete the ones the read lost, so
        // it is refused before any I/O; the `stored_keys_unreadable` guard
        // below sees only the state being written over, which may be whole. A
        // caller changing the schedule sends a recurrence it built.
        if patch
            .recurrence_write()
            .is_some_and(|recurrence| recurrence.incomplete)
        {
            return Err(unsupported(
                operation,
                "this JMAP recurrence was copied from an incomplete read; replacing the series from it would drop what the read lost",
            ));
        }
        let expected = super::mutation::caller_state(
            patch.expected_version.as_ref(),
            operation,
            calendars.id().as_str(),
        )?
        .map(str::to_owned);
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
        //
        // A patch that writes the series start, zone, all-day mode,
        // recurrence, locations or attendees also needs the read to know
        // whether the stored series holds patched occurrences that write
        // would rebase or orphan (`patch_disturbs_occurrences`). The decision
        // rides on what that read saw, so the write is pinned to the read's
        // state: a caller version that differs is a conflict before any
        // decision, and without one the read's state guards the /set.
        let current = if event_patch_needs_current(&patch) || event_patch_touches_series(&patch) {
            let (raw, version) =
                get_raw_event(&calendars, id.clone(), id.as_str(), operation).await?;
            let read_state = version
                .expected_jmap_state(calendars.id().as_str(), operation)?
                .to_owned();
            if let Some(expected) = expected.as_deref()
                && expected != read_state
            {
                return Err(super::error::concurrency_conflict(
                    operation,
                    "the event changed since the caller's version; read it again before editing"
                        .into(),
                ));
            }
            Some((raw, read_state))
        } else {
            None
        };
        let context = event_context_from_patch(&patch, current.as_ref().map(|(raw, _)| raw));
        let expected = match &current {
            Some((_, read_state)) if !read_state.is_empty() => Some(read_state.clone()),
            _ => expected,
        };
        // A stored row with a `recurrenceId` (even an unreadable one) is one
        // occurrence split off a series whose base is not in this account
        // (draft-26 s1.4.1), typically a single meeting the user was invited
        // to. It has no schedule of its own to edit: a rule on it would make
        // an instance recur, and `Clear` would write nulls over null fields
        // and report a one-off while the row stays part of the series. An
        // Outlook user cannot change the repeat pattern of one occurrence
        // either, so every recurrence edit is refused, scoped to the row;
        // other edits, delete and RSVP of the row stay available.
        if patch.changes_recurrence()
            && let Some((raw, _)) = &current
            && raw
                .property("recurrenceId")
                .is_some_and(|value| !value.is_null())
        {
            return Err(super::error::unsupported_error(
                operation,
                Some(bifrost_types::ErrorScope::Event {
                    id: EventId(calendars.qualify(id.as_str())),
                }),
                bifrost_types::UnsupportedReason::OperationUnavailable,
                "this JMAP event is a single occurrence of a series held elsewhere; its repeat pattern cannot be changed here",
            ));
        }
        if patch.recurrence_write().is_some()
            && let Some((raw, _)) = &current
            && stored_keys_unreadable(raw)
        {
            return Err(unsupported(
                operation,
                "this JMAP series holds a recurrence date key the shared model cannot carry; replacing its recurrence would delete it",
            ));
        }
        if let Some(attendees) = &patch.attendees {
            validate_shared_attendees(attendees, AccountOperation::EventUpdate)?;
        }
        let jmap_patch = jmap_patch_from_event_patch(&patch, &context, operation)?;
        // Judged on the encoded patch, after the read: what reaches the
        // server, against the state the write is pinned to. Rule replaces
        // the old cutoff, and its own guard already refuses an authored
        // start whenever dates would be kept on their old clock.
        if let Some((raw, _)) = &current
            && patch.rule_edit().is_none()
        {
            refuse_rekeyed_overrides(
                &jmap_patch,
                patch.start.as_ref(),
                patch.recurrence_write(),
                raw,
                operation,
            )?;
        }
        if let Some((raw, _)) = &current
            && patch_disturbs_occurrences(&jmap_patch, raw)
        {
            return Err(unsupported(
                operation,
                "this JMAP series holds edited occurrences that changing its start, time zone, all-day mode, recurrence, locations or attendees would undo",
            ));
        }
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
        if let (native, Some(key)) = split_occurrence_id(&event.0) {
            return delete_occurrence(&calendars, native, key, &event.0, expected_version).await;
        }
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

// Writes to one patched occurrence (`{native}#{key}`, minted by the listing
// lanes). The id names no JMAP object, so every write reads the master,
// requires `key` to still be a patched occurrence (otherwise a locally
// concluded `NotFound`, as `get` answers), and replaces that one
// `recurrenceOverrides` entry whole, pinned to the read's state: a concurrent
// edit of the series fails the write instead of being written over. An
// Outlook user declining, retitling or deleting one meeting of a series
// expects exactly that meeting to change and the rest to stay as they are.

/// Read the master of an occurrence write and the state the write is
/// pinned to. A caller version that differs from the read is a conflict.
async fn read_occurrence_master(
    calendars: &CalendarRoute,
    native: &str,
    consumer: &str,
    expected_version: Option<&bifrost_types::ServerVersion>,
    operation: AccountOperation,
) -> Result<(JmapCalendarEvent, String), AccountError> {
    let expected =
        super::mutation::caller_state(expected_version, operation, calendars.id().as_str())?
            .map(str::to_owned);
    let (master, version) =
        get_raw_event(calendars, CalendarEventId::new(native), consumer, operation).await?;
    let read_state = version
        .expected_jmap_state(calendars.id().as_str(), operation)?
        .to_owned();
    if read_state.is_empty() {
        return Err(super::error::contract_violation(
            operation,
            None,
            "CalendarEvent/get answered without a usable state",
        ));
    }
    if let Some(expected) = expected
        && expected != read_state
    {
        return Err(super::error::concurrency_conflict(
            operation,
            "the event changed since the caller's version; read it again before editing".into(),
        ));
    }
    Ok((master, read_state))
}

/// The series holds no patched occurrence under the key any more: absent as
/// this client read it, the same answer `get` gives.
fn occurrence_absent(
    calendars: &CalendarRoute,
    consumer: &str,
    operation: AccountOperation,
) -> AccountError {
    let id = calendars.qualify(consumer);
    super::error::local_not_found(
        operation,
        bifrost_types::ResourceKind::Event,
        &id,
        bifrost_types::ErrorScope::Event {
            id: EventId(id.clone()),
        },
    )
}

fn occurrence_refused(
    calendars: &CalendarRoute,
    consumer: &str,
    operation: AccountOperation,
    message: &'static str,
) -> AccountError {
    super::error::unsupported_error(
        operation,
        Some(bifrost_types::ErrorScope::Event {
            id: EventId(calendars.qualify(consumer)),
        }),
        bifrost_types::UnsupportedReason::OperationUnavailable,
        message,
    )
}

/// Replace override `key` of `native` with `entry`, pinned to `read_state`.
/// A per-item refusal names the occurrence, not the series.
async fn write_occurrence_entry(
    calendars: &CalendarRoute,
    (native, key, consumer): (&str, &str, &str),
    read_state: String,
    entry: serde_json::Value,
    scheduling: Option<bool>,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let id = CalendarEventId::new(native);
    let mut patch = crate::calendar_event::CalendarEventPatch::default();
    patch.set_property(
        format!(
            "recurrenceOverrides/{}",
            crate::core::set::escape_json_pointer_token(key)
        ),
        entry,
    );
    let mut set = CalendarEventSet::new().if_in_state(read_state);
    if let Some(reply) = scheduling {
        set = set.send_scheduling_messages(reply);
    }
    set.update_item(id.clone(), patch);
    let mut response = calendars.call(set).await.map_err(to_acct_err(operation))?;
    response.updated(&id).map_err(event_answer_error(
        calendars,
        &CalendarEventId::new(consumer),
        operation,
    ))?;
    Ok(())
}

/// Edit one patched occurrence: the shared patch is encoded against the
/// occurrence's effective object, then folded into its stored override.
///
/// Refused before any I/O: a repeat-pattern change (an Outlook user cannot
/// change the pattern of one occurrence either), a move to another calendar,
/// and a visibility change (RFC 8984 s4.3.5 has the server ignore `privacy`
/// in an override, so it would silently not apply). A calendar or visibility
/// equal to the occurrence's own is an echo and dropped. An attendee list
/// equal to the occurrence's is an echo and dropped too; a changed one is
/// refused, because the attendee encoder rebuilds the participant map, and a
/// whole map stored on one occurrence would stop every later answer to the
/// series from reaching it.
async fn update_occurrence(
    calendars: &CalendarRoute,
    native: &str,
    key: &str,
    consumer: &str,
    mut patch: EventPatch,
) -> Result<(), AccountError> {
    let operation = AccountOperation::EventUpdate;
    let refuse = |message| occurrence_refused(calendars, consumer, operation, message);
    if patch.changes_recurrence() || patch.recurrence_write().is_some() {
        return Err(refuse(
            "the repeat pattern of one occurrence of a JMAP series cannot be changed; edit the series",
        ));
    }
    let (master, read_state) = read_occurrence_master(
        calendars,
        native,
        consumer,
        patch.expected_version.as_ref(),
        operation,
    )
    .await?;
    let occurrence = stored_occurrence(&master, key, operation)?
        .ok_or_else(|| occurrence_absent(calendars, consumer, operation))?;
    if patch.calendar_id.as_ref() == Some(&occurrence.projected.calendar_id) {
        patch.calendar_id = None;
    }
    if patch.calendar_id.is_some() {
        return Err(refuse(
            "one occurrence of a JMAP series cannot move to another calendar; move the series",
        ));
    }
    if patch.visibility == Some(occurrence.projected.visibility) {
        patch.visibility = None;
    }
    if patch.visibility.is_some() {
        return Err(refuse(
            "JMAP keeps one privacy for a whole series; change it on the series",
        ));
    }
    // The read projects one location name; written back it would replace
    // the whole `locations` map, dropping what the name does not carry.
    if patch.location.as_ref() == Some(&occurrence.projected.location) {
        patch.location = None;
    }
    if patch.attendees.as_ref() == Some(&occurrence.projected.attendees) {
        patch.attendees = None;
    }
    if patch.attendees.is_some() {
        return Err(refuse(
            "JMAP cannot change the attendees of one occurrence of a series here",
        ));
    }
    let context = event_context_from_patch(&patch, Some(&occurrence.effective));
    let mut edits = jmap_patch_from_event_patch(&patch, &context, operation)?.properties;
    // The encoder writes the all-day flag beside any time bounds, even an
    // echo of them. Unrequested and equal, it would only pin the flag on this
    // occurrence and stop it following the series.
    let all_day = occurrence.effective.show_without_time().unwrap_or(false);
    if patch.is_all_day.is_none()
        && edits.get("showWithoutTime") == Some(&serde_json::Value::Bool(all_day))
    {
        edits.remove("showWithoutTime");
    }
    if edits.is_empty() {
        return Ok(());
    }
    if edits
        .keys()
        .any(|pointer| ignored_override_pointer(pointer))
    {
        return Err(refuse(
            "this edit writes a property a JMAP override cannot carry; edit the series",
        ));
    }
    let entry = compose_override(occurrence.entry, &edits).map_err(refuse)?;
    write_occurrence_entry(
        calendars,
        (native, key, consumer),
        read_state,
        serde_json::Value::Object(entry),
        None,
        operation,
    )
    .await
}

/// Delete one patched occurrence by excluding it. RFC 8984 s4.3.5 removes
/// an excluded override from the recurrence set whether the rule generates
/// its key or the override added it, so no rule expansion is needed to
/// choose; the entry's edits go with it. No scheduling message is sent, as
/// for a series delete, which destroys without one.
async fn delete_occurrence(
    calendars: &CalendarRoute,
    native: &str,
    key: &str,
    consumer: &str,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> Result<(), AccountError> {
    let operation = AccountOperation::EventDelete;
    let (master, read_state) = read_occurrence_master(
        calendars,
        native,
        consumer,
        expected_version.as_ref(),
        operation,
    )
    .await?;
    if stored_occurrence(&master, key, operation)?.is_none() {
        return Err(occurrence_absent(calendars, consumer, operation));
    }
    write_occurrence_entry(
        calendars,
        (native, key, consumer),
        read_state,
        serde_json::json!({"excluded": true}),
        None,
        operation,
    )
    .await
}

/// Answer one patched occurrence: the participant is chosen from the
/// occurrence's effective participants and its status written into the
/// override, so the series' own answer is untouched. The reply rule is the
/// series rule (see [`rsvp_if_version`]); draft-26 s5.9.2.3 has the server
/// send a REPLY when the effective status changes, and says it should scope
/// it to the occurrence. The status is written even when it equals the
/// inherited one (no REPLY is owed then): the user answered this occurrence,
/// and a later answer to the series must not change it.
async fn rsvp_occurrence(
    calendars: &CalendarRoute,
    native: &str,
    key: &str,
    consumer: &str,
    status: RsvpStatus,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> Result<(), AccountError> {
    let operation = AccountOperation::EventRsvp;
    let refuse = |message| occurrence_refused(calendars, consumer, operation, message);
    let (master, read_state) = read_occurrence_master(
        calendars,
        native,
        consumer,
        expected_version.as_ref(),
        operation,
    )
    .await?;
    let occurrence = stored_occurrence(&master, key, operation)?
        .ok_or_else(|| occurrence_absent(calendars, consumer, operation))?;
    if patches_calendar_address(occurrence.entry) {
        return Err(refuse(
            "this JMAP occurrence patches a participant's calendar address, which the server ignores; the answering participant cannot be chosen",
        ));
    }
    let addresses = participant_identity_addresses(calendars, operation).await?;
    let edits =
        jmap_rsvp_patch_from_participants(occurrence.effective.participants(), &addresses, status)
            .map_err(|message| unsupported(operation, message))?
            .properties;
    let entry = compose_override(occurrence.entry, &edits).map_err(refuse)?;
    let reply = !master.is_origin() && status != RsvpStatus::NeedsAction;
    write_occurrence_entry(
        calendars,
        (native, key, consumer),
        read_state,
        serde_json::Value::Object(entry),
        Some(reply),
        operation,
    )
    .await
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
    event: EventId,
    status: RsvpStatus,
) -> AccountFuture<Result<(), AccountError>> {
    rsvp_if_version(calendars, event, status, None)
}

/// Answer an invitation.
///
/// Match the calendar account's ParticipantIdentity scheduling addresses
/// on both personal and shared calendars.
///
/// The participant is chosen from a read, so the write is guarded by the
/// state that read observed: a concurrent edit that changed which
/// participant the key names fails the write instead of answering for the
/// wrong person. A caller version is the guard instead when given, and one
/// that differs from the read's state is refused before the write. The
/// answer is sent to the organizer (`sendSchedulingMessages`) only for a
/// matched participant on an invitation the user's server did not originate
/// (`isOrigin` false), and for a real answer: on the organizer's own copy a
/// status change would send a meeting update to the attendees instead, and
/// draft-26 s5.9.2 sends no REPLY for a change back to `needs-action`.
pub(crate) fn rsvp_if_version(
    calendars: CalendarRoute,
    event: EventId,
    status: RsvpStatus,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let operation = AccountOperation::EventRsvp;
        if let (native, Some(key)) = split_occurrence_id(&event.0) {
            return rsvp_occurrence(&calendars, native, key, &event.0, status, expected_version)
                .await;
        }
        let expected = super::mutation::caller_state(
            expected_version.as_ref(),
            operation,
            calendars.id().as_str(),
        )?
        .map(str::to_owned);
        let id = CalendarEventId::new(event.0);
        let (current, version) =
            get_raw_event(&calendars, id.clone(), id.as_str(), operation).await?;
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
        let addresses = participant_identity_addresses(&calendars, operation).await?;
        let patch = jmap_rsvp_patch_from_participants(current.participants(), &addresses, status)
            .map_err(|message| unsupported(operation, message))?;
        let reply = !current.is_origin() && status != RsvpStatus::NeedsAction;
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

/// The scheduling addresses a calendar account answers as: its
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
        // A zero limit: the empty terminal page after the cursor checks and
        // before any request (the pinned `queryState` is not compared), as on
        // every search surface (reference/types.md, "Paginated results").
        if request.limit == Some(0) {
            return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
        }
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
        // with more pages behind it. The count is not reported in any case:
        // it counts series, and a series projects to one item per patched
        // occurrence besides its master.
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
        // Search rows are lookup hits, not a placement view (the range lane
        // is that), so the cancelled filter applies per row: a cancelled
        // patched occurrence is dropped and its master is left as the server
        // holds it, never given a synthetic EXDATE that a later write could
        // carry back to the server.
        let events = hydrated
            .series
            .into_iter()
            .flat_map(Series::into_events)
            .filter(|event| request.include_cancelled || event.status != EventStatus::Cancelled)
            .map(|event| qualify_event(&calendars, event))
            .collect();
        Ok(Page {
            truncated: false,
            items: events,
            next_cursor,
            estimated_total: None,
            failed_ids: calendars.qualify_all(hydrated.failed_ids),
            skipped_scopes: Vec::new(),
        })
    })
}

/// The result of hydrating a page of event ids: the series that
/// materialized (each a master and its patched occurrences), plus every
/// submitted id that did not produce one.
struct HydratedEvents {
    series: Vec<Series>,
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
            series: Vec::new(),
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
    for event in hydrated.series.iter_mut().flat_map(Series::events_mut) {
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
/// it looks like a deletion. And an event `series_from_jmap` refuses -
/// multiple or excluded recurrence rules, an unknown participant role, a
/// patched occurrence that does not project (which fails its whole series,
/// under the master id) - is a resource the provider fetched but could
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
    let mut series = Vec::new();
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
                match series_from_jmap(event, operation) {
                    Ok(mut projected) => {
                        if let Some(calendar) = in_calendar {
                            for event in projected.events_mut() {
                                event.calendar_id = bifrost_types::CalendarId(calendar.to_owned());
                                event.provenance.calendar_native = Some(calendar.to_owned());
                            }
                        }
                        series.push(projected);
                    }
                    Err(_) => failed_ids.push(id),
                }
            }
            _ => failed_ids.push(id),
        }
    }
    HydratedEvents { series, failed_ids }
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

/// `consumer_native` is the native id the caller asked about, which names the
/// error scope: the wire `id` itself, or a patched occurrence of it.
async fn get_raw_event(
    calendars: &CalendarRoute,
    id: CalendarEventId,
    consumer_native: &str,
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
    let consumer_id = calendars.qualify(consumer_native);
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
