//! Google Calendar list, range, search, and event CRUD.
//!
//! The Account adapter selects these futures against its shutdown token, so
//! close can interrupt an active request without adding token plumbing to
//! every Calendar operation.
//!
//! Audit boundary: the 2026-07 google bug sweep did NOT line-audit this
//! module; it was skipped as already test-dense. A later auditor should read
//! it fresh rather than assuming that sweep covered it.

use bifrost_types::{
    Application, ErrorScope, PartialCommitBuilder, PrimaryLeg, StepEffect, StepReplay, StepTargets,
    TargetRef, TargetRole,
};
use std::collections::HashSet;
use std::sync::Arc;

#[cfg(test)]
use bifrost_types::{
    AccountErrorKind, Cause, Protocol, ProtocolErrorKind, TransmissionState, WireCause,
};
use bifrost_types::{
    AttendeeRole, Calendar, CalendarAddress, CalendarEvent, CalendarId, CalendarProvenance,
    EventAttendee, EventAvailability, EventCreate, EventId, EventOrganizer, EventPatch, EventRange,
    EventRecurrence, EventSearchRequest, EventStatus, EventTime, EventTimeKind, EventVisibility,
    Page, ProtocolKind, RsvpStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::calendar::api::{event_move_url, event_url};
use crate::calendar::types::*;
use crate::client::GmailClient;

use super::error::{self, GmailErrorContext};
use super::page_cursor::PageOwner;
use bifrost_types::calendar::recurrence_dates::DateProperty;
use bifrost_types::calendar::{OccurrenceKey, RangeWindow, RecurrenceDate};

mod recurrence;
use bifrost_types::{AccountError, AccountFuture, AccountOperation};

const EVENT_ID_SEPARATOR: &str = "::";
const CALENDAR_LIST_PAGE_SIZE: u16 = 250;
const MAX_CALENDAR_LIST_PAGES: usize = 10_000;

// Returns a whole `Vec`, not a `Page`, and that is a considered choice
// rather than an omission. The walk below pages at 250 per request under a
// repeated-token guard and a finite page budget, so it is bounded; a real
// account has tens of calendars, which is one page. The shared trait draws
// this line deliberately - `contacts_list` returns `Page<ContactCard>`
// because contacts number in the tens of thousands, and calendars do not.
// It would change if a deployment appeared where a single account carries
// hundreds of calendars and the caller needs to act before the walk ends;
// short of that, streaming buys nothing and costs the callers (cross-calendar
// event search among them) their simple finite vector.
pub(crate) fn calendars_list(
    client: Arc<GmailClient>,
) -> AccountFuture<Result<Vec<Calendar>, AccountError>> {
    Box::pin(async move {
        let base_url = format!(
            "{}/users/me/calendarList?maxResults={CALENDAR_LIST_PAGE_SIZE}",
            client.calendar_base()
        );
        let mut calendars = Vec::new();
        let mut page_token = None;
        let mut seen_tokens = HashSet::new();
        for pages_walked in 1..=MAX_CALENDAR_LIST_PAGES {
            let mut url = base_url.clone();
            if let Some(token) = page_token.as_deref() {
                url.push_str("&pageToken=");
                url.push_str(&bifrost_net::url::encode_query_value(token));
            }
            let response: CalendarListResponse = client
                .calendar()
                .get(&url)
                .await
                .map_err(|error| collection_error(error, AccountOperation::CalendarsList))?;
            calendars.extend(
                response
                    .items
                    .unwrap_or_default()
                    .into_iter()
                    .map(calendar_from_google),
            );
            let Some(next_token) = response.next_page_token else {
                return Ok(calendars);
            };
            if let Err(refusal) = bifrost_net::pagination::check_next(
                &mut seen_tokens,
                pages_walked,
                MAX_CALENDAR_LIST_PAGES,
                Some(next_token.clone()),
            ) {
                let refusal = match refusal {
                    bifrost_net::pagination::PageRefusal::Repeated => {
                        crate::error::PageRefusal::RepeatedToken(
                            "Google Calendar calendarList repeated a page token".to_string(),
                        )
                    }
                    _ => crate::error::PageRefusal::BudgetExceeded(format!(
                        "Google Calendar calendarList exceeded {MAX_CALENDAR_LIST_PAGES} pages"
                    )),
                };
                return Err(page_refusal(AccountOperation::CalendarsList, refusal));
            }
            page_token = Some(next_token);
        }
        Err(page_refusal(
            AccountOperation::CalendarsList,
            crate::error::PageRefusal::BudgetExceeded(format!(
                "Google Calendar calendarList exceeded {MAX_CALENDAR_LIST_PAGES} pages"
            )),
        ))
    })
}

pub(crate) fn events_in_range(
    client: Arc<GmailClient>,
    owner: PageOwner,
    range: EventRange,
) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
    Box::pin(async move {
        let window = google_range_window(&range)?;
        let calendar_id = range.calendar_id.0;
        let encoded = bifrost_net::url::encode_path_component(&calendar_id);
        let (time_min, time_max) = google_range_cover(&window);
        let query = format!(
            "singleEvents=true&showDeleted=true&orderBy=startTime&timeMin={}&timeMax={}",
            bifrost_net::url::encode_query_value(&time_min),
            bifrost_net::url::encode_query_value(&time_max)
        );
        // The widened wire bounds can stay the same when the local overlap guard
        // changes. Bind both so an Outlook user changing the visible window gets
        // a fresh walk before any event can be skipped by an old page position.
        let (first_date, last_date) = window.dates();
        let criteria = json!([
            calendar_id,
            window.start().to_string(),
            window.end().to_string(),
            first_date.to_string(),
            last_date.to_string(),
            window.zone().name(),
            query,
        ])
        .to_string();
        let page_token = range
            .page_cursor
            .as_deref()
            .map(|cursor| {
                super::page_cursor::token(
                    cursor,
                    &owner,
                    AccountOperation::EventsInRange,
                    &criteria,
                )
            })
            .transpose()?;
        // A zero limit is refused, not answered. Every search surface reads
        // zero as "return no hits" and ends the walk, but a range read is a
        // coverage read: a successful empty final page is evidence the window
        // holds nothing, and a consumer may clear cached appointments on it.
        // An Outlook user keeps seeing their meetings until the calendar was
        // actually checked. Google would also read `maxResults=0` as its
        // default page size rather than as nothing.
        if range.limit == Some(0) {
            return Err(caller_input_error(
                AccountOperation::EventsInRange,
                "a zero limit cannot read a calendar range".to_string(),
            ));
        }
        let mut url = format!(
            "{}/calendars/{encoded}/events?{query}",
            client.calendar_base()
        );
        if let Some(limit) = range.limit {
            url.push_str("&maxResults=");
            url.push_str(&limit.min(2500).to_string());
        }
        if let Some(token) = page_token {
            url.push_str("&pageToken=");
            url.push_str(&bifrost_net::url::encode_query_value(token));
        }
        let response: EventsResponse = client
            .calendar()
            .get(&url)
            .await
            .map_err(|error| collection_error(error, AccountOperation::EventsInRange))?;
        let (mut page, next_token) =
            page_from_events(calendar_id, response, AccountOperation::EventsInRange);
        page.next_cursor = next_token.map(|token| {
            super::page_cursor::encode(&owner, AccountOperation::EventsInRange, &criteria, &token)
        });
        // The cover reaches past the viewer's window on both sides; rows it
        // let in are dropped on evidence. A cancelled row is deletion
        // evidence for an occurrence the consumer may hold, never pruned.
        page.items.retain(|event| {
            matches!(event.status, bifrost_types::EventStatus::Cancelled) || window.admits(event)
        });
        Ok(page)
    })
}

pub(crate) fn get(
    client: Arc<GmailClient>,
    event: EventId,
) -> AccountFuture<Result<CalendarEvent, AccountError>> {
    Box::pin(async move {
        let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventGet)?;
        let url = event_url(client.calendar_base(), &calendar_id, &event_id);
        let event: GoogleEvent = client
            .calendar()
            .get(&url)
            .await
            .map_err(|error| event_error(error, AccountOperation::EventGet, event.0.clone()))?;
        event_from_google(calendar_id, event, AccountOperation::EventGet)
    })
}

pub(crate) fn create(
    client: Arc<GmailClient>,
    event: EventCreate,
) -> AccountFuture<Result<bifrost_types::Created<EventId>, AccountError>> {
    Box::pin(async move {
        refuse_partial_create(&event)?;
        reject_create_organizer(&event)?;
        reject_unusable_write_times(
            AccountOperation::EventCreate,
            Some(&event.start),
            Some(&event.end),
            Some(event.is_all_day()),
        )?;
        let body = google_event_from_create(&event)?;
        let calendar_id = event.calendar_id.0.clone();
        let encoded = bifrost_net::url::encode_path_component(&calendar_id);
        let url = format!("{}/calendars/{encoded}/events", client.calendar_base());
        let created: GoogleEvent = client
            .calendar()
            .post(&url, &body, bifrost_net::ReplayPolicy::Never)
            .await
            .map_err(|error| collection_error(error, AccountOperation::EventCreate))?;
        // The native id is validated before it is joined, so an empty one
        // never becomes a composite id that names nothing.
        Ok(super::created::created_or_unidentified(
            created.id,
            "id",
            "created Google event has no usable id",
            GmailErrorContext::calendar_collection(AccountOperation::EventCreate),
        )
        .map(|id| EventId(join_event_id(&calendar_id, &id))))
    })
}

fn reject_create_organizer(event: &EventCreate) -> Result<(), AccountError> {
    if event.organizer.is_some() {
        return Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                AccountOperation::EventCreate,
                "Google Calendar organizer is server-derived on event creation",
            ),
            GmailErrorContext::calendar_collection(AccountOperation::EventCreate),
        ));
    }
    Ok(())
}

// A first write may commit before the next leg finishes. On shutdown the
// adapter loses that progress, so never replay the original update blindly:
// users expect a moved event or edited contact to be reconciled first. The
// PartialCommit builder below retains the continuation on ordinary failures.
pub(crate) const UPDATE_SHUTDOWN_IDEMPOTENT: bool = false;

pub(crate) fn update(
    client: Arc<GmailClient>,
    event: EventId,
    patch: EventPatch,
) -> AccountFuture<Result<bifrost_types::EventUpdated, AccountError>> {
    // Before the versioned no-field check and the snapshot planning read it:
    // a copied recurrence that writes no schedule is no change.
    let patch = patch.without_recurrence_echo();
    Box::pin(async move {
        validate_recurrence_input(&patch)?;
        let expected = patch
            .expected_version
            .as_ref()
            .map(|version| {
                version
                    .expected_etag(
                        bifrost_types::Protocol::GoogleCalendar,
                        AccountOperation::EventUpdate,
                        false,
                    )
                    .map(str::to_owned)
            })
            .transpose()?;
        let (mut calendar_id, mut native_event_id) =
            split_event_id(&event.0, AccountOperation::EventUpdate)?;
        if expected.is_some()
            && (patch
                .calendar_id
                .as_ref()
                .is_some_and(|id| id.0 != calendar_id)
                || !event_patch_has_non_move_fields(&patch))
        {
            return Err(AccountError::unsupported(
                AccountOperation::EventUpdate,
                bifrost_types::Protocol::GoogleCalendar,
            ));
        }
        let has_field_patch = event_patch_has_non_move_fields(&patch);
        // Validate and encode the field patch before a move. The patch's
        // times and attendee statuses cannot be repaired by moving the event,
        // so refusing them afterwards would strand it in the destination.
        let (mut google_patch, partial_mode) = if has_field_patch {
            reject_unusable_write_times(
                AccountOperation::EventUpdate,
                patch.start.as_ref(),
                patch.end.as_ref(),
                patch.is_all_day,
            )?;
            (
                Some(google_event_from_patch(&patch, None)?),
                partial_mode_request(&patch),
            )
        } else {
            (None, None)
        };
        // A moved start is judged against the stored rule (see
        // `prepare_snapshot_patch`), which only the snapshot holds.
        let needs_snapshot = patch.changes_recurrence()
            || partial_mode.is_some()
            || (has_field_patch && patch.start.is_some());
        let mut if_match = expected.clone();
        if needs_snapshot {
            let current: GoogleEvent = client
                .calendar()
                .get(&event_url(
                    client.calendar_base(),
                    &calendar_id,
                    &native_event_id,
                ))
                .await
                .map_err(|error| {
                    event_error(error, AccountOperation::EventUpdate, event.0.clone())
                })?;
            if_match = Some(prepare_snapshot_patch(
                &current,
                expected.as_deref(),
                &patch,
                partial_mode,
                google_patch
                    .as_mut()
                    .expect("snapshot checks require a field patch"),
            )?);
        }
        let mut moved = false;
        if let Some(target_calendar) = patch.calendar_id.as_ref()
            && target_calendar.0 != calendar_id
        {
            let response = client
                .calendar()
                .execute(
                    &event_move_url(
                        client.calendar_base(),
                        &calendar_id,
                        &native_event_id,
                        &target_calendar.0,
                    ),
                    reqwest::Method::POST,
                    Some(&json!({})),
                    bifrost_net::ReplayPolicy::Never,
                )
                .await
                .map_err(|error| {
                    event_error(error, AccountOperation::EventUpdate, event.0.clone())
                })?;
            let acknowledged = response.status().is_success();
            let destination = crate::client::parse_json_response::<serde_json::Value>(
                response,
                crate::quota::ApiSurface::Calendar,
            )
            .await
            .and_then(|answer| {
                let id = answer
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| crate::Error::missing_field("id", MOVED_WITHOUT_ID))?;
                Ok((id.to_owned(), answer))
            })
            .map_err(|error| event_error(error, AccountOperation::EventUpdate, event.0.clone()));
            // Outlook users expect a moved event to remain addressable. Use
            // the server's destination id for both the follow-up and the result.
            // Acknowledging a move without naming it still saves a move-only
            // edit. A pending PATCH has no safe target in that case.
            let (destination_id, destination) = match destination {
                Ok(destination) => destination,
                Err(error) if acknowledged => {
                    if !needs_snapshot
                        && google_patch.as_ref().is_none_or(GoogleEventPatch::is_empty)
                    {
                        return Ok(bifrost_types::EventUpdated::unidentified_because(
                            bifrost_types::DiagnosticText::support_only(MOVED_WITHOUT_ID),
                            Some(error),
                        ));
                    }
                    return Err(unaddressable_moved_event(error, &event));
                }
                Err(error) => return Err(error),
            };
            native_event_id = destination_id;
            calendar_id = target_calendar.0.clone();
            moved = true;
            // The move response is the destination resource, and the version
            // the PATCH below is conditioned on. A change that landed between
            // the source check and the move is caught here, after the move
            // committed, so it reports through the partial-commit path.
            if needs_snapshot {
                let moved_error = |error| {
                    moved_event_patch_error(
                        error,
                        &event,
                        EventId(join_event_id(&calendar_id, &native_event_id)),
                    )
                };
                let destination = serde_json::from_value(destination)
                    .map_err(|source| crate::Error::JsonDecode {
                        service: crate::quota::ApiSurface::Calendar,
                        source,
                    })
                    .map_err(|error| {
                        moved_error(event_error(
                            error,
                            AccountOperation::EventUpdate,
                            join_event_id(&calendar_id, &native_event_id),
                        ))
                    })?;
                if_match = Some(
                    prepare_snapshot_patch(
                        &destination,
                        None,
                        &patch,
                        partial_mode,
                        google_patch
                            .as_mut()
                            .expect("snapshot checks require a field patch"),
                    )
                    .map_err(moved_error)?,
                );
            }
        }
        // A patch whose only fields have no Google wire form (an `is_all_day`
        // equal to the stored mode, an echoed empty `end`) is satisfied by the
        // checks above: an empty PATCH would only bump the etag.
        let target_event_id = EventId(if moved {
            join_event_id(&calendar_id, &native_event_id)
        } else {
            event.0.clone()
        });
        if google_patch.as_ref().is_none_or(GoogleEventPatch::is_empty) {
            return Ok(bifrost_types::EventUpdated::identified(target_event_id));
        }
        let url = event_url(client.calendar_base(), &calendar_id, &native_event_id);
        // After a move the event lives under the destination calendar, so
        // the composite id the caller passed in no longer addresses it.
        // Scope the patch failure to where the event actually is - a
        // reconcile directive that names the source calendar sends the
        // consumer to look at a resource that is no longer there.
        let google_patch = google_patch.expect("a field patch was prepared before the move");
        let response = client
            .calendar()
            .execute_if_match(
                &url,
                reqwest::Method::PATCH,
                Some(&google_patch),
                if_match.as_deref(),
                bifrost_net::ReplayPolicy::Never,
            )
            .await;
        let result = match response {
            Ok(response) => {
                crate::client::check_response_status(response, crate::quota::ApiSurface::Calendar)
                    .await
            }
            Err(error) => Err(error),
        };
        result.map_err(|error| {
            let error = event_error(
                error,
                AccountOperation::EventUpdate,
                join_event_id(&calendar_id, &native_event_id),
            );
            if moved {
                moved_event_patch_error(error, &event, target_event_id.clone())
            } else {
                error
            }
        })?;
        Ok(bifrost_types::EventUpdated::identified(target_event_id))
    })
}

/// Check recurrence input before reading an event. An Outlook user changing
/// only the end expects the same series anchor. A copied, incomplete schedule
/// could make cancelled meetings come back or other meetings vanish if
/// written onto a repaired or different series.
fn validate_recurrence_input(patch: &EventPatch) -> Result<(), AccountError> {
    if patch.end_edit().is_some() && (patch.start.is_some() || patch.is_all_day.is_some()) {
        return Err(unsupported_event_update(
            "Google end-only edits require the stored start and all-day mode",
        ));
    }
    if patch
        .recurrence_write()
        .is_some_and(|recurrence| recurrence.incomplete)
    {
        return Err(unsupported_event_update(
            "Google event recurrence was copied from an incomplete read; replacing the series from it would drop what the read lost",
        ));
    }
    Ok(())
}

/// A create whose recurrence is marked `incomplete` is refused `Unsupported`
/// before any I/O, even one with no rule and no dates: a keyless occurrence
/// and a series whose schedule could not be read look alike, and create has
/// no stored schedule to keep. An Outlook user copying a meeting series
/// expects the copy to repeat as the original does or to be told it cannot,
/// never a copy on a different schedule or a silent one-off. A caller copying
/// one occurrence as its own event sends a fresh recurrence.
fn refuse_partial_create(event: &EventCreate) -> Result<(), AccountError> {
    if event.recurrence.incomplete {
        let operation = AccountOperation::EventCreate;
        return Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                operation,
                "Google event recurrence was copied from an incomplete read; creating a series from it would drop what the read lost",
            ),
            GmailErrorContext::calendar_collection(operation),
        ));
    }
    Ok(())
}

fn unsupported_event_update(message: &'static str) -> AccountError {
    let operation = AccountOperation::EventUpdate;
    error::into_account_error(
        crate::error::Error::unsupported_with(operation, message),
        GmailErrorContext::calendar_collection(operation),
    )
}

/// Validate and render against the same snapshot. A move can change the
/// stored clock or recurrence lines, so the destination runs these steps again.
fn prepare_snapshot_patch(
    current: &GoogleEvent,
    caller: Option<&str>,
    patch: &EventPatch,
    mode: Option<bool>,
    wire: &mut GoogleEventPatch,
) -> Result<String, AccountError> {
    let etag = write_snapshot(
        current,
        caller,
        SnapshotChecks {
            recurrence: patch.changes_recurrence(),
            replaces_schedule: patch.recurrence_write().is_some(),
            mode,
            patch: wire,
        },
    )?;
    let stored_start = || {
        current
            .start
            .clone()
            .map(event_time)
            .unwrap_or_else(unknown_event_time)
    };
    // Judged against this snapshot, so a move re-runs it at the destination.
    let written_rule = match patch.rule_edit() {
        Some(rule) => Some(rule.clone()),
        None => patch
            .recurrence_write()
            .map(EventRecurrence::parsed_rule)
            .transpose()
            .map_err(|error| caller_input_error(AccountOperation::EventUpdate, error.to_string()))?
            .flatten(),
    };
    if let Some(rule) = &written_rule {
        let start = patch.start.clone().unwrap_or_else(stored_start);
        refuse_unsynchronized_rule(rule, &start, AccountOperation::EventUpdate)?;
    } else if let Some(start) = &patch.start
        && !patch.changes_recurrence()
    {
        refuse_start_move_over_clock_keys(current, wire)?;
        refuse_start_off_kept_rule(current, start, &stored_start())?;
    }
    // A cutoff before the series start is the caller's contradiction on
    // every door that authors one (create and `Set` judge it in
    // `recurrence_lines`).
    if let Some(until) = patch
        .rule_edit()
        .and_then(bifrost_types::calendar::RecurrenceRule::until)
    {
        let start = patch.start.clone().unwrap_or_else(stored_start);
        refuse_until_before_start(until, &start, AccountOperation::EventUpdate)?;
    } else if let Some(bifrost_types::calendar::RecurrenceEndKind::Until(until)) = patch
        .end_edit()
        .map(bifrost_types::calendar::RecurrenceEnd::kind)
    {
        refuse_until_before_start(until, &stored_start(), AccountOperation::EventUpdate)?;
    }
    if let Some(rule) = patch.rule_edit() {
        let lines = recurrence::StoredLines::parse(current.recurrence.as_deref())
            .map_err(unsupported_event_update)?;
        if lines.has_dates() && (patch.start.is_some() || patch.is_all_day.is_some()) {
            return Err(unsupported_event_update(
                "Google rule-only edits cannot change the clock of stored recurrence dates",
            ));
        }
        let start = patch.start.clone().unwrap_or_else(stored_start);
        wire.recurrence = Some(
            lines
                .replace_rule(rule, &start)
                .map_err(unsupported_event_update)?,
        );
    } else if let Some(end) = patch.end_edit() {
        let lines = recurrence::StoredLines::parse(current.recurrence.as_deref())
            .map_err(unsupported_event_update)?;
        wire.recurrence = Some(
            lines
                .replace_end(end, &stored_start())
                .map_err(unsupported_event_update)?,
        );
    } else if let Some(recurrence) = patch.recurrence_write()
        && patch.start.is_none()
        && recurrence_needs_clock(recurrence)
    {
        wire.recurrence = Some(
            recurrence_lines(recurrence, &stored_start(), AccountOperation::EventUpdate)?
                .unwrap_or_default(),
        );
    }
    Ok(etag)
}

/// What an update checks against the stored event before it writes.
#[derive(Clone, Copy)]
struct SnapshotChecks<'a> {
    recurrence: bool,
    /// The patch replaces the schedule from the shared projection.
    replaces_schedule: bool,
    /// The all-day mode a patch with fewer than both bounds asks for: see
    /// `partial_mode_request`.
    mode: Option<bool>,
    /// The encoded bounds, including any offset attached by the writer.
    patch: &'a GoogleEventPatch,
}

/// The all-day mode a patch asks for while carrying fewer than both bounds,
/// or `None` when it carries both or asks for no mode at all.
///
/// The mode is the explicit `is_all_day`, else the kind of the supplied
/// `start`, else of a non-empty `end` (an empty `end` is the projection's
/// "no end" echo, which `google_event_from_patch` omits). Google carries the
/// mode only in the shape of `start`/`end` (`date` vs `dateTime`), so a patch
/// sending one bound in a kind the stored other bound does not share would
/// leave the event half converted, and one sending none cannot convert it.
fn partial_mode_request(patch: &EventPatch) -> Option<bool> {
    let end = patch.end.as_ref().filter(|time| !is_blank_time(time));
    if patch.start.is_some() && end.is_some() {
        return None;
    }
    patch.is_all_day.or_else(|| {
        patch
            .start
            .as_ref()
            .map(EventTime::is_all_day)
            .or_else(|| end.map(EventTime::is_all_day))
    })
}

/// The stored event's all-day mode, from the shape of its `start`; `None`
/// when the snapshot does not say (no usable `start`), which is not read as
/// timed: Google has no separate flag to fall back on.
fn stored_all_day(current: &GoogleEvent) -> Option<bool> {
    let start = current.start.as_ref()?;
    if start
        .date_time
        .as_deref()
        .is_some_and(|value| !value.is_empty())
    {
        return Some(false);
    }
    start
        .date
        .as_deref()
        .is_some_and(|value| !value.is_empty())
        .then_some(true)
}

/// The `If-Match` an update checked against `current` is conditioned on, or
/// why it may not run.
///
/// A recurrence replacement is the shared projection written back over the
/// whole `recurrence[]` array, so a line the projection did not carry whole (a
/// dropped RDATE/EXDATE value, a second RRULE, an EXRULE) would be deleted by
/// a save that reports success, and an Outlook-style user who only changed the
/// repeat rule would see a cancelled meeting come back. That is refused as
/// `Unsupported`; scalar edits stay available.
///
/// A patch with fewer than both bounds keeps the stored other bound, so it
/// may not ask for a mode the stored event is not in: Google would hold a
/// `date` beside a `dateTime`. Changing all-day mode needs both bounds, and
/// the missing one is never filled in from this snapshot, which would choose
/// a zone and a span nobody chose; an Outlook editor holds both bounds while
/// the user toggles "All day" and can restate them. `Unsupported`, not
/// `Request(Malformed)`: the patch is valid shared input other providers apply
/// (CalDAV re-emits the stored DTSTART/DTEND under the new value type, JMAP
/// sets `showWithoutTime`). A snapshot whose mode cannot be read refuses the
/// same way rather than guess. One bound in the stored mode is ordered against
/// its counterpart when both values can be established.
///
/// The PATCH then carries the exact etag of the snapshot that passed, so a
/// change landing between this read and the write is a conflict, not a silent
/// overwrite. A caller version the snapshot already proves stale is that
/// conflict now, before anything is inspected or sent.
fn write_snapshot(
    current: &GoogleEvent,
    caller: Option<&str>,
    checks: SnapshotChecks<'_>,
) -> Result<String, AccountError> {
    let operation = AccountOperation::EventUpdate;
    if let Some(caller) = caller
        && current.etag.as_deref() != Some(caller)
    {
        return Err(stale_caller_version(operation));
    }
    if let Some(requested) = checks.mode {
        match stored_all_day(current) {
            Some(stored) if stored == requested => {}
            Some(_) => {
                return Err(unsupported_event_update(
                    "Google Calendar all-day/timed change needs both start and end in the same patch",
                ));
            }
            None => {
                return Err(unsupported_event_update(
                    "Google event start does not say whether it is all-day; a partial time patch cannot be checked against it",
                ));
            }
        }
    }
    // The repeat schedule belongs to the series. An Outlook user editing one
    // meeting expects only that meeting touched, so a rule or a clear sent on
    // an instance is refused rather than written as a schedule on it. Judged
    // on the snapshot, which names its series; the instance id's shape is not
    // a contract. Checked before the move and again on its destination, like
    // the rest of this function.
    if checks.recurrence
        && (current.recurring_event_id.is_some() || current.original_start_time.is_some())
    {
        return Err(unsupported_event_update(
            "Google event is one instance of a series: its recurrence belongs to the series; write the series instead",
        ));
    }
    if checks.replaces_schedule && {
        let stored = current
            .start
            .clone()
            .map(event_time)
            .unwrap_or_else(unknown_event_time);
        recurrence::read(
            current.recurrence.as_deref(),
            &recurrence::series_clock(&stored),
        )
        .lossy
    } {
        return Err(unsupported_event_update(
            "Google event recurrence holds lines the shared model cannot carry; replacing it would delete them",
        ));
    }
    let etag = current.etag.clone().ok_or_else(|| {
        unsupported_event_update("Google event carries no etag to condition the update on")
    })?;
    reject_inverted_one_bound(checks.patch, current)?;
    Ok(etag)
}

/// Use only instants established by the wire value. A bare zoned clock
/// in a daylight-saving fold or gap is left to Google.
fn wire_instant(time: &GoogleEventTime) -> Option<jiff::Timestamp> {
    let value = EventTime::from_observed(time.date_time.clone()?, time.time_zone.clone());
    match value.kind() {
        EventTimeKind::Offset(at) => Some(at),
        EventTimeKind::Zoned(local) => jiff::tz::TimeZone::get(value.timezone()?)
            .ok()?
            .to_ambiguous_timestamp(local)
            .unambiguous()
            .ok(),
        _ => None,
    }
}

fn wire_date(time: &GoogleEventTime) -> Option<jiff::civil::Date> {
    let date = time.date.as_deref()?;
    if time.date_time.is_some() || date.len() != 10 {
        return None;
    }
    date.parse().ok()
}

fn reject_inverted_one_bound(
    patch: &GoogleEventPatch,
    current: &GoogleEvent,
) -> Result<(), AccountError> {
    let (start, end) = match (&patch.start, &patch.end) {
        (Some(start), None) if current.end_time_unspecified != Some(true) => {
            (Some(start), current.end.as_ref())
        }
        (None, Some(end)) => (current.start.as_ref(), Some(end)),
        _ => return Ok(()),
    };
    let (Some(start), Some(end)) = (start, end) else {
        return Ok(());
    };
    // An Outlook calendar editor expects an inverted edit to fail before
    // moving the event. Timed events can have zero duration; an all-day end
    // is exclusive, so the dates must span at least one day.
    let inverted = if let (Some(start), Some(end)) = (wire_date(start), wire_date(end)) {
        end <= start
    } else if let (Some(start), Some(end)) = (wire_instant(start), wire_instant(end)) {
        end < start
    } else {
        false
    };
    if inverted {
        return Err(caller_input_error(
            AccountOperation::EventUpdate,
            "Google Calendar end must follow start in the same time domain".to_string(),
        ));
    }
    Ok(())
}

/// The conflict a caller version the server has already moved past reports,
/// before anything was sent.
fn stale_caller_version(operation: AccountOperation) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::ConcurrencyConflict,
    ))
    .push_cause(bifrost_types::Cause::Attempt(
        bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
    ))
    .operation(operation)
    .context(GmailErrorContext::calendar_collection(operation).identity())
    .text(bifrost_types::DiagnosticText::support_only(
        "Google event changed since the caller read it; refresh before updating it",
    ))
    .try_build()
    .expect("valid account error classification")
}

pub(crate) fn delete(
    client: Arc<GmailClient>,
    event: EventId,
) -> AccountFuture<Result<(), AccountError>> {
    delete_if_version(client, event, None)
}

pub(crate) fn delete_if_version(
    client: Arc<GmailClient>,
    event: EventId,
    expected: Option<bifrost_types::ServerVersion>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let expected = expected
            .as_ref()
            .map(|version| {
                version.expected_etag(
                    bifrost_types::Protocol::GoogleCalendar,
                    AccountOperation::EventDelete,
                    false,
                )
            })
            .transpose()?;
        let (calendar_id, native_id) = split_event_id(&event.0, AccountOperation::EventDelete)?;
        let url = event_url(client.calendar_base(), &calendar_id, &native_id);
        let response = client
            .calendar()
            .execute_if_match(
                &url,
                reqwest::Method::DELETE,
                None::<&()>,
                expected,
                bifrost_net::ReplayPolicy::Never,
            )
            .await
            .map_err(|error| event_error(error, AccountOperation::EventDelete, event.0.clone()))?;
        crate::client::check_response_status(response, crate::quota::ApiSurface::Calendar)
            .await
            .map_err(|error| event_error(error, AccountOperation::EventDelete, event.0))
    })
}

pub(crate) fn rsvp(
    client: Arc<GmailClient>,
    self_email: String,
    event: EventId,
    status: RsvpStatus,
) -> AccountFuture<Result<(), AccountError>> {
    rsvp_if_version(client, self_email, event, status, None)
}

pub(crate) fn rsvp_if_version(
    client: Arc<GmailClient>,
    self_email: String,
    event: EventId,
    status: RsvpStatus,
    expected: Option<bifrost_types::ServerVersion>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let expected = expected
            .as_ref()
            .map(|version| {
                version.expected_etag(
                    bifrost_types::Protocol::GoogleCalendar,
                    AccountOperation::EventRsvp,
                    false,
                )
            })
            .transpose()?;
        // Validate the requested status before the GET so an unrepresentable
        // shared value can never turn into an accidental `needsAction` write.
        let response_status = rsvp_request_value(status)?;
        let (calendar_id, event_id) = split_event_id(&event.0, AccountOperation::EventRsvp)?;
        let mut current: GoogleEvent = client
            .calendar()
            .get(&event_url(client.calendar_base(), &calendar_id, &event_id))
            .await
            .map_err(|error| event_error(error, AccountOperation::EventRsvp, event.0.clone()))?;
        rsvp_google_attendees_for_self(&mut current.attendees, &self_email, response_status)?;
        let patch = GoogleEventPatch {
            attendees: current.attendees,
            ..GoogleEventPatch::default()
        };
        let response = client
            .calendar()
            .execute_if_match(
                &event_url(client.calendar_base(), &calendar_id, &event_id),
                reqwest::Method::PATCH,
                Some(&patch),
                expected,
                bifrost_net::ReplayPolicy::Never,
            )
            .await
            .map_err(|error| event_error(error, AccountOperation::EventRsvp, event.0.clone()))?;
        let _: GoogleEvent =
            crate::client::parse_json_response(response, crate::quota::ApiSurface::Calendar)
                .await
                .map_err(|error| {
                    event_error(error, AccountOperation::EventRsvp, event.0.clone())
                })?;
        Ok(())
    })
}

/// The walk an event search cursor is bound to: the calendar (null for the
/// cross-calendar walk, so a position from one mode is never fed to the
/// other), the query text and whether cancelled events are included. An
/// Outlook user who edits the search box or flips "show cancelled" expects
/// fresh results, not the tail of the previous search. The literal calendar
/// id is bound, not its resolved identity: it names the returned events, so
/// `primary` and the concrete id are separate walks. The page size is not
/// bound, as on every other surface.
fn event_search_criteria(request: &EventSearchRequest) -> String {
    json!([
        request.calendar_id.as_ref().map(|id| id.0.as_str()),
        request.query,
        request.include_cancelled,
    ])
    .to_string()
}

pub(crate) fn search(
    client: Arc<GmailClient>,
    owner: PageOwner,
    request: EventSearchRequest,
) -> AccountFuture<Result<Page<CalendarEvent>, AccountError>> {
    Box::pin(async move {
        let criteria = event_search_criteria(&request);
        // Owner, surface, walk and the cross-calendar position are all
        // checked before the calendar enumeration, so a foreign or malformed
        // cursor costs no request.
        let position = super::page_cursor::decode(
            request.page_cursor.as_ref(),
            &owner,
            AccountOperation::EventSearch,
            &criteria,
        )?;
        let cross_position = if request.calendar_id.is_none() {
            CrossPosition::parse(position.as_deref())?
        } else {
            None
        };
        // A zero limit asks for no hits: the empty terminal page, after the
        // cursor checks and before any request (Google reads `maxResults=0`
        // as its default page size). It ends the requested walk without
        // evaluating matches, the same answer Gmail search and the directory
        // give. Answering with a cursor would hand back a position that never
        // advances.
        if request.limit == Some(0) {
            return Ok(super::page_cursor::empty_terminal_page());
        }
        if let Some(calendar_id) = request.calendar_id {
            let (mut page, next_token) = search_one_calendar(
                &client,
                calendar_id.0,
                &request.query,
                request.limit,
                position,
                request.include_cancelled,
            )
            .await?;
            page.next_cursor = next_token.map(|token| {
                super::page_cursor::encode(&owner, AccountOperation::EventSearch, &criteria, &token)
            });
            return Ok(page);
        }

        let calendars = calendars_list(Arc::clone(&client)).await?;
        let calendar_ids = cross_calendar_walk_order(calendars);
        let (mut index, mut resume) =
            resolve_cross_calendar_position(cross_position, &calendar_ids)?;
        let limit = request
            .limit
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(250)
            .min(MAX_EVENT_PAGE as usize);
        let mut items = Vec::new();
        // The per-calendar pages can now carry refused ids, and this
        // aggregate is the only Page the caller ever sees. Zeroing the lane
        // here would reinstate the silent drop one layer up.
        let mut failed_ids = Vec::new();
        let finish = |items, failed_ids, next: Option<CrossPosition>| Page {
            truncated: false,
            items,
            next_cursor: next.map(|position| position.encode(&owner, &criteria)),
            estimated_total: None,
            failed_ids,
            skipped_scopes: Vec::new(),
        };
        while let Some(calendar_id) = calendar_ids.get(index) {
            let remaining = limit.saturating_sub(items.len());
            if remaining == 0 {
                let next = CrossPosition::Start {
                    calendar_id: calendar_id.clone(),
                };
                return Ok(finish(items, failed_ids, Some(next)));
            }
            // Google requires a continuation to repeat the request that
            // issued its token, `maxResults` included, so a resumed request
            // sends the size its position recorded, not the room this page
            // has left. Only a calendar entered afresh picks its size: the
            // room left.
            let Resume {
                page_token,
                max_results,
                skip,
                prefix,
            } = resume.take().unwrap_or(Resume {
                page_token: None,
                max_results: u32::try_from(remaining).unwrap_or(MAX_EVENT_PAGE),
                skip: 0,
                prefix: None,
            });
            let response = fetch_calendar_events(
                &client,
                calendar_id,
                &request.query,
                Some(max_results),
                page_token.as_deref(),
                request.include_cancelled,
                AccountOperation::EventSearch,
            )
            .await?;
            let rows = response.items.unwrap_or_default();
            let total = rows.len();
            let skip = usize::try_from(skip).unwrap_or(usize::MAX);
            let mut fingerprint = RowFingerprint::default();
            // A replay re-reads the page an earlier call stopped inside and
            // resumes after the rows it consumed. Google does not promise a
            // replay returns the same rows, so the consumed prefix is checked
            // first: a page that changed under the walk is a conflict whose
            // refresh is restarting the search, never a silent skip of a hit
            // that moved into the consumed slots.
            if let Some(prefix) = prefix {
                let Some(consumed) = rows.get(..skip) else {
                    return Err(cross_calendar_conflict(
                        "a resumed cross-calendar search page no longer holds the rows already \
                         returned; restart the search",
                        Some(bifrost_types::TransmissionState::Acknowledged),
                    ));
                };
                for row in consumed {
                    let projects = event_from_google(
                        calendar_id.clone(),
                        row.clone(),
                        AccountOperation::EventSearch,
                    )
                    .is_ok();
                    fingerprint.push(RowFingerprint::identity(row), projects);
                }
                if fingerprint.hex() != prefix {
                    return Err(cross_calendar_conflict(
                        "a resumed cross-calendar search page changed under the walk; restart \
                         the search",
                        Some(bifrost_types::TransmissionState::Acknowledged),
                    ));
                }
            }
            let mut consumed = skip;
            for row in rows.into_iter().skip(skip) {
                if items.len() >= limit {
                    break;
                }
                let identity = RowFingerprint::identity(&row);
                consumed += 1;
                // Rows are consumed in wire order. A refused row advances the
                // walk and is reported once, by the page that consumed it; it
                // does not count toward the caller's limit.
                let native = join_event_id(calendar_id, row.id.as_deref().unwrap_or_default());
                match event_from_google(calendar_id.clone(), row, AccountOperation::EventSearch) {
                    Ok(event) => {
                        fingerprint.push(identity, true);
                        items.push(event);
                    }
                    Err(_) => {
                        fingerprint.push(identity, false);
                        failed_ids.push(native);
                    }
                }
            }
            if consumed < total {
                // The page holds rows this call had no room for (Google may
                // also deliver more than `maxResults`): resume inside it.
                let next = CrossPosition::Replay {
                    calendar_id: calendar_id.clone(),
                    page_token: page_token.unwrap_or_default(),
                    max_results,
                    skip: u32::try_from(consumed).unwrap_or(u32::MAX),
                    prefix: fingerprint.hex(),
                };
                return Ok(finish(items, failed_ids, Some(next)));
            }
            // An empty token is no continuation: the calendar is done.
            if let Some(next_token) = response.next_page_token.filter(|token| !token.is_empty()) {
                // A token handed back unchanged would mint a cursor that
                // never advances, so the walk is refused instead.
                if page_token.as_deref() == Some(next_token.as_str()) {
                    return Err(page_refusal(
                        AccountOperation::EventSearch,
                        crate::error::PageRefusal::RepeatedToken(
                            "Google Calendar event search repeated a page token".to_string(),
                        ),
                    ));
                }
                let next = CrossPosition::Follow {
                    calendar_id: calendar_id.clone(),
                    page_token: next_token,
                    max_results,
                };
                return Ok(finish(items, failed_ids, Some(next)));
            }
            index += 1;
            if items.len() >= limit {
                let next = calendar_ids
                    .get(index)
                    .map(|calendar_id| CrossPosition::Start {
                        calendar_id: calendar_id.clone(),
                    });
                return Ok(finish(items, failed_ids, next));
            }
        }
        Ok(finish(items, failed_ids, None))
    })
}

/// The largest `maxResults` Google Calendar accepts for `events.list`.
const MAX_EVENT_PAGE: u32 = 2500;

/// The order the cross-calendar walk visits calendars in: the account's own
/// (primary) calendar first, then every other calendar by id. Google's
/// calendar list order is not stable across calls, and the position is a
/// calendar id resolved against a fresh enumeration, so walking in list
/// order skipped or repeated calendars whenever the list reordered between
/// pages. `primary` is a read-only account property and ids never change, so
/// this order only moves when calendars are added or removed. An Outlook user
/// sees their own calendar's hits first, and shared calendars in a stable
/// order. A calendar added mid-walk that sorts before the position is not
/// visited by that walk; one removed mid-walk is the conflict below.
fn cross_calendar_walk_order(calendars: Vec<Calendar>) -> Vec<String> {
    let mut calendars = calendars
        .into_iter()
        .map(|calendar| (!calendar.is_default, calendar.id.0))
        .collect::<Vec<_>>();
    calendars.sort();
    calendars.into_iter().map(|(_, id)| id).collect()
}

/// FNV-1a 64 over the ordered identities of the rows a cross-calendar page
/// consumed. Change detection, not authentication: the position rides in a
/// cursor this crate minted and the owner check already binds. Each row is
/// tagged and length-prefixed: its event id when non-empty, else the decoded
/// row's serialization, so two different id-less rows never hash alike.
#[derive(Clone, Copy)]
struct RowFingerprint {
    hash: u64,
}

impl Default for RowFingerprint {
    fn default() -> Self {
        Self {
            hash: 0xcbf2_9ce4_8422_2325,
        }
    }
}

impl RowFingerprint {
    fn bytes(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.hash ^= u64::from(*byte);
            self.hash = self.hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn identity(row: &GoogleEvent) -> (u8, String) {
        match row.id.as_deref().filter(|id| !id.is_empty()) {
            Some(id) => (b'i', id.to_string()),
            None => (
                b'r',
                serde_json::to_string(row).expect("a decoded event re-serializes"),
            ),
        }
    }

    /// One consumed row: its identity and whether it projected. The outcome
    /// is part of the prefix, so a row reported in `failed_ids` that now
    /// projects is a changed page, not a hit the replay silently skips.
    fn push(&mut self, (tag, identity): (u8, String), projects: bool) {
        self.bytes(&[tag, u8::from(projects)]);
        self.bytes(&(identity.len() as u64).to_be_bytes());
        self.bytes(identity.as_bytes());
    }

    fn hex(self) -> String {
        format!("{:016x}", self.hash)
    }
}

/// The query sends `showDeleted=true` only when the caller set
/// `include_cancelled`. A search is a query surface, so by default it answers
/// with live events only (Google hides cancelled events unless asked); the
/// range walk above is a COVERAGE question and always carries tombstones.
/// Cancelled stubs project through `event_from_google`'s tombstone tolerance,
/// so they cannot poison the page.
///
/// Returns the page with no cursor and Google's raw next page token; the
/// caller mints the one cursor its walk hands out.
async fn search_one_calendar(
    client: &GmailClient,
    calendar_id: String,
    query: &str,
    limit: Option<u32>,
    page_token: Option<String>,
    include_cancelled: bool,
) -> Result<(Page<CalendarEvent>, Option<String>), AccountError> {
    let response = fetch_calendar_events(
        client,
        &calendar_id,
        query,
        limit,
        page_token.as_deref(),
        include_cancelled,
        AccountOperation::EventSearch,
    )
    .await?;
    Ok(page_from_events(
        calendar_id,
        response,
        AccountOperation::EventSearch,
    ))
}

/// One raw `events.list` search request against one calendar.
async fn fetch_calendar_events(
    client: &GmailClient,
    calendar_id: &str,
    query: &str,
    limit: Option<u32>,
    page_token: Option<&str>,
    include_cancelled: bool,
    operation: AccountOperation,
) -> Result<EventsResponse, AccountError> {
    let encoded = bifrost_net::url::encode_path_component(calendar_id);
    let show_deleted = if include_cancelled {
        "&showDeleted=true"
    } else {
        ""
    };
    let mut url = format!(
        "{}/calendars/{encoded}/events?singleEvents=true{show_deleted}&orderBy=startTime&q={}",
        client.calendar_base(),
        bifrost_net::url::encode_query_value(query)
    );
    if let Some(limit) = limit {
        url.push_str("&maxResults=");
        url.push_str(&limit.min(MAX_EVENT_PAGE).to_string());
    }
    if let Some(token) = page_token {
        url.push_str("&pageToken=");
        url.push_str(&bifrost_net::url::encode_query_value(token));
    }
    client
        .calendar()
        .get(&url)
        .await
        .map_err(|error| collection_error(error, operation))
}

// A projection failure is a fact about ONE event, so it is isolated to that
// event rather than destroying the page around it. Collecting through
// `Result` meant a single item the projection refused failed every
// neighbour Google had already returned, and the walk had no way to make
// progress past it. The refused id rides `Page::failed_ids`, which exists
// precisely so a consumer can tell "the provider could not give me this
// one" apart from "this one is gone" - dropping it silently would let a
// range reread read the absence as a deletion. The sibling calendar
// providers (bifrost-jmap, bifrost-caldav) already route per-item
// conversion failures the same way.
//
// This is not a licence to swallow a parse regression: a refused item is
// still absent from `items` and still named in a lane the sync engine
// turns into an operator warning. What it stops being is a page-level
// error.
//
// The page carries no cursor: Google's raw next page token is returned beside
// it, and the caller mints the cursor bound to its own owner and walk.
fn page_from_events(
    calendar_id: String,
    response: EventsResponse,
    operation: AccountOperation,
) -> (Page<CalendarEvent>, Option<String>) {
    let mut items = Vec::new();
    let mut failed_ids = Vec::new();
    for event in response.items.unwrap_or_default() {
        // Captured before the projection consumes the event, and in the
        // same composite namespace as `CalendarEvent::native_id`, so a
        // consumer can match a refused id against what it already holds.
        let native = join_event_id(&calendar_id, event.id.as_deref().unwrap_or_default());
        match event_from_google(calendar_id.clone(), event, operation) {
            Ok(event) => items.push(event),
            Err(_) => failed_ids.push(native),
        }
    }
    let page = Page {
        truncated: false,
        items,
        next_cursor: None,
        estimated_total: None,
        failed_ids,
        skipped_scopes: Vec::new(),
    };
    (page, response.next_page_token)
}

/// Where a cross-calendar search resumes, the payload of an owner- and
/// walk-checked EventSearch cursor. Three states, each with exactly the
/// fields it needs:
///
/// - `Start`: enter the calendar afresh, at whatever size the call has room
///   for.
/// - `Follow`: Google's next page token for the calendar, with the
///   `maxResults` of the request that issued it, since Google requires a
///   continuation to repeat that request.
/// - `Replay`: re-send the request that produced a page the previous call
///   stopped inside (`page_token` empty for the calendar's first request), at
///   its recorded size, skip the `skip` raw rows already consumed and check
///   they still fingerprint to `prefix`.
///
/// The tags carry the layout generation. Earlier positions recorded no size
/// and resolved against Google's list order, so neither the token's size nor
/// the calendars already visited can be recovered from one: they are refused
/// as invalid, and the caller restarts the search.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "at")]
enum CrossPosition {
    #[serde(rename = "start-2")]
    Start { calendar_id: String },
    #[serde(rename = "follow-2")]
    Follow {
        calendar_id: String,
        page_token: String,
        max_results: u32,
    },
    #[serde(rename = "replay-2")]
    Replay {
        calendar_id: String,
        page_token: String,
        max_results: u32,
        skip: u32,
        prefix: String,
    },
}

/// The request a resolved position re-sends.
#[derive(Debug, PartialEq, Eq)]
struct Resume {
    page_token: Option<String>,
    max_results: u32,
    skip: u32,
    prefix: Option<String>,
}

impl CrossPosition {
    fn encode(&self, owner: &PageOwner, criteria: &str) -> bifrost_types::PageCursor {
        super::page_cursor::encode(
            owner,
            AccountOperation::EventSearch,
            criteria,
            &serde_json::to_string(self).expect("cross-calendar position serializes"),
        )
    }

    /// Parsed and checked before the calendar enumeration, so a malformed
    /// position costs no request.
    fn parse(position: Option<&str>) -> Result<Option<Self>, AccountError> {
        let Some(position) = position else {
            return Ok(None);
        };
        let invalid = || {
            AccountError::invalid_page_cursor(
                AccountOperation::EventSearch,
                bifrost_types::Protocol::GoogleCalendar,
                "invalid cross-calendar search cursor; restart the search",
            )
        };
        let position = serde_json::from_str::<Self>(position).map_err(|_| invalid())?;
        let size_ok = |size: &u32| (1..=MAX_EVENT_PAGE).contains(size);
        let valid = match &position {
            Self::Start { .. } => true,
            Self::Follow {
                page_token,
                max_results,
                ..
            } => !page_token.is_empty() && size_ok(max_results),
            Self::Replay {
                max_results,
                skip,
                prefix,
                ..
            } => {
                size_ok(max_results)
                    && *skip > 0
                    && prefix.len() == 16
                    && prefix.bytes().all(|b| b.is_ascii_hexdigit())
            }
        };
        valid.then_some(Some(position)).ok_or_else(invalid)
    }

    fn calendar_id(&self) -> &str {
        match self {
            Self::Start { calendar_id }
            | Self::Follow { calendar_id, .. }
            | Self::Replay { calendar_id, .. } => calendar_id,
        }
    }

    fn into_resume(self) -> Option<Resume> {
        match self {
            Self::Start { .. } => None,
            Self::Follow {
                page_token,
                max_results,
                ..
            } => Some(Resume {
                page_token: Some(page_token),
                max_results,
                skip: 0,
                prefix: None,
            }),
            Self::Replay {
                page_token,
                max_results,
                skip,
                prefix,
                ..
            } => Some(Resume {
                page_token: (!page_token.is_empty()).then_some(page_token),
                max_results,
                skip,
                prefix: Some(prefix),
            }),
        }
    }
}

/// The cross-calendar walk met state that moved under the caller's
/// pagination: not a caller bug and not a provider fault, so a conflict whose
/// refresh is restarting the search. `transmission` records whether a
/// request went out before the walk noticed.
fn cross_calendar_conflict(
    text: &'static str,
    transmission: Option<bifrost_types::TransmissionState>,
) -> AccountError {
    let mut builder = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::ConcurrencyConflict,
    ));
    if let Some(transmission) = transmission {
        builder = builder.push_cause(bifrost_types::Cause::Attempt(
            bifrost_types::AttemptCause::new(transmission),
        ));
    }
    builder
        .operation(AccountOperation::EventSearch)
        .context(
            super::error::GmailErrorContext::calendar_collection(AccountOperation::EventSearch)
                .identity(),
        )
        .text(bifrost_types::DiagnosticText::support_only(text))
        .try_build()
        .expect("valid account error classification")
}

fn resolve_cross_calendar_position(
    position: Option<CrossPosition>,
    calendar_ids: &[String],
) -> Result<(usize, Option<Resume>), AccountError> {
    let Some(position) = position else {
        return Ok((0, None));
    };
    // A cursor this crate minted can name a calendar the account no longer
    // lists: it was removed between pages. Refused before the search request.
    let index = calendar_ids
        .iter()
        .position(|candidate| candidate == position.calendar_id())
        .ok_or_else(|| {
            cross_calendar_conflict(
                "cross-calendar search cursor references a calendar no longer listed; \
                 restart the search",
                Some(bifrost_types::TransmissionState::Unsent),
            )
        })?;
    Ok((index, position.into_resume()))
}

fn calendar_from_google(calendar: GoogleCalendarListEntry) -> Calendar {
    let native = calendar.id.unwrap_or_default();
    let access = calendar.access_role.unwrap_or_default();
    let can_write = matches!(access.as_str(), "owner" | "writer");
    Calendar {
        id: CalendarId(native.clone()),
        native_id: native.clone(),
        name: calendar.summary.unwrap_or_else(|| "Calendar".to_string()),
        color: calendar.background_color,
        provenance: CalendarProvenance {
            provider: ProtocolKind::Gmail,
            native,
            calendar_native: None,
        },
        is_default: calendar.primary.unwrap_or(false),
        can_create_events: can_write,
        can_update_events: can_write,
        can_delete_events: can_write,
    }
}

fn event_from_google(
    calendar_id: String,
    event: GoogleEvent,
    operation: AccountOperation,
) -> Result<CalendarEvent, AccountError> {
    let event_id = event.id.unwrap_or_default();
    let native = join_event_id(&calendar_id, &event_id);
    let is_cancelled = event.status.as_deref() == Some("cancelled");
    let cancelled_instance_time = is_cancelled
        .then(|| event.original_start_time.clone())
        .flatten();
    // A cancelled instance can carry its date only in originalStartTime.
    // Its typed effective start owns the all-day interpretation.
    let effective_start = event.start.or_else(|| cancelled_instance_time.clone());
    // A tombstone is not a malformed event. Under `showDeleted=true` a
    // cancelled INSTANCE of a recurrence arrives with only
    // `originalStartTime`, and a cancelled STANDALONE event arrives as a
    // bare stub: an id, `status: "cancelled"`, and no `start`, `end` or
    // `originalStartTime` at all. Both are the deletion notice the caller
    // asked for, and the only fact they carry is "this id is gone", so
    // they project with whatever time the provider did send and an empty
    // `EventTime` where it sent none. Refusing them would turn a normal
    // deletion into a projection error. A LIVE event missing its times is
    // still an error - that is a provider contract break, not a deletion.
    // That includes a live event with a start and no end: Google documents
    // that an end is sent even when the event's end is unspecified
    // (`endTimeUnspecified: true`, "an end time is still provided for
    // compatibility reasons"), so projecting a missing one as zero-length
    // would invent a duration the provider promised to state.
    let start = match effective_start.map(event_time) {
        Some(start) => start,
        None if is_cancelled => unknown_event_time(),
        None => {
            return Err(local_error_with_field(
                operation,
                "start",
                "Google event missing start".to_string(),
            ));
        }
    };
    //
    // `endTimeUnspecified: true` is the one case where that provided end is
    // NOT a real end: Google fills `end` with a placeholder (typically the
    // start) only because its API cannot omit the field. It projects as no
    // end at all. Forwarding the placeholder would tell the consumer a
    // fabricated end is real, and substituting the start would invent a
    // zero-length duration. The placeholder is discarded even when `end` is
    // absent, so an unspecified end never trips the missing-end refusal
    // below. A tombstone with no end has none either, rather than a copy of
    // its start.
    let end = match event.end.or(cancelled_instance_time).map(event_time) {
        _ if event.end_time_unspecified == Some(true) => None,
        Some(end) => Some(end),
        None if is_cancelled => None,
        None => {
            return Err(local_error_with_field(
                operation,
                "end",
                "Google event missing end".to_string(),
            ));
        }
    };
    // The clock this series' RDATE / EXDATE keys are put on: the start's
    // `timeZone`, else its own offset.
    let series = recurrence::series_clock(&start);
    Ok(CalendarEvent {
        id: EventId(native.clone()),
        calendar_id: CalendarId(calendar_id.clone()),
        native_id: native.clone(),
        uid: event.i_cal_uid,
        version: event.etag.map(|tag| {
            bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::GoogleCalendar,
                bifrost_types::ObjectType::CalendarEvent,
                tag,
            )
        }),
        provenance: CalendarProvenance {
            provider: ProtocolKind::Gmail,
            native,
            calendar_native: Some(calendar_id),
        },
        title: event.summary,
        description: event.description,
        location: event.location,
        start,
        end,
        status: event_status(event.status.as_deref()),
        availability: availability(event.transparency.as_deref()),
        visibility: visibility(event.visibility.as_deref()),
        self_response: RsvpStatus::Unknown,
        organizer: event.organizer.and_then(|organizer| {
            Some(EventOrganizer {
                address: CalendarAddress::Email(organizer.email?),
                name: organizer.display_name,
            })
        }),
        attendees: event
            .attendees
            .unwrap_or_default()
            .into_iter()
            .filter_map(attendee_from_google)
            .collect(),
        // Google Calendar reminders are not projected onto the shared read
        // surface yet; other providers (CalDAV VALARM, JMAP alerts) supply
        // them.
        reminders: Vec::new(),
        recurrence: {
            let read = recurrence::read(event.recurrence.as_deref(), &series);
            let had_original = event.original_start_time.is_some();
            let recurrence_id = event.original_start_time.and_then(recurrence_id);
            EventRecurrence {
                rrule: read.rrule,
                rdate: read.rdate,
                exdate: read.exdate,
                // An occurrence whose original slot has no key lost its link to
                // the series; say so rather than look like a standalone event.
                incomplete: read.incomplete || (had_original && recurrence_id.is_none()),
                recurrence_id,
            }
        },
        html_link: event.html_link,
        raw_ical: None,
    })
}

fn google_event_from_create(event: &EventCreate) -> Result<GoogleEventPatch, AccountError> {
    if let Some(rule) = event
        .recurrence
        .parsed_rule()
        .map_err(|error| caller_input_error(AccountOperation::EventCreate, error.to_string()))?
    {
        refuse_unsynchronized_rule(&rule, &event.start, AccountOperation::EventCreate)?;
    }
    Ok(GoogleEventPatch {
        summary: event.title.clone().map(Some),
        description: event.description.clone().map(Some),
        location: event.location.clone().map(Some),
        start: Some(google_time(&event.start, event.is_all_day())),
        // A blank end never reaches here: `reject_unusable_write_times`
        // refuses it on create.
        end: Some(google_time(&event.end, event.is_all_day())),
        status: Some(google_event_status(event.status).to_string()),
        attendees: google_attendees(&event.attendees, AccountOperation::EventCreate)?,
        recurrence: recurrence_lines(
            &event.recurrence,
            &event.start,
            AccountOperation::EventCreate,
        )?,
        visibility: Some(match event.visibility {
            EventVisibility::Private => "private".to_string(),
            EventVisibility::Public => "public".to_string(),
            EventVisibility::Confidential => "confidential".to_string(),
            EventVisibility::Default => "default".to_string(),
            _ => "default".to_string(),
        }),
        transparency: Some(transparency(event.availability).to_string()),
    })
}

/// The wire patch. `stored_start` is the start the event holds, which a
/// recurrence write that moves no start needs for its keys' clock; without
/// one (before the snapshot read) such a recurrence is left out, and `update`
/// encodes it from the snapshot.
fn google_event_from_patch(
    patch: &EventPatch,
    stored_start: Option<&EventTime>,
) -> Result<GoogleEventPatch, AccountError> {
    let series_start = patch.start.as_ref().or(stored_start);
    Ok(GoogleEventPatch {
        summary: patch.title.clone(),
        description: patch.description.clone(),
        location: patch.location.clone(),
        start: patch
            .start
            .as_ref()
            .map(|time| google_time(time, patch.is_all_day.unwrap_or(time.is_all_day()))),
        // An empty `end` is the projection's "no end" for an
        // `endTimeUnspecified` event (see `reject_unusable_write_times`), so
        // echoing it back leaves the stored end alone: it is omitted rather
        // than sent as `dateTime: ""`.
        end: patch
            .end
            .as_ref()
            .filter(|time| !is_blank_time(time))
            .map(|time| google_time(time, patch.is_all_day.unwrap_or(time.is_all_day()))),
        status: patch
            .status
            .map(|status| google_event_status(status).to_string()),
        attendees: patch
            .attendees
            .as_ref()
            .map(|attendees| google_attendee_vec(attendees, AccountOperation::EventUpdate))
            .transpose()?,
        // A recurrence write always emits the key. `RecurrenceEdit::Clear`
        // reaches here as an empty recurrence and produces an empty array,
        // which is how the Google API clears an existing RRULE/RDATE/EXDATE;
        // no write (absent, or a `Set` with no schedule) omits the key and
        // leaves the server value untouched.
        recurrence: match (patch.recurrence_write(), series_start) {
            (Some(recurrence), Some(start)) => Some(
                recurrence_lines(recurrence, start, AccountOperation::EventUpdate)?
                    .unwrap_or_default(),
            ),
            // No dates: no clock is needed (the empty start is never read).
            (Some(recurrence), None) if !recurrence_needs_clock(recurrence) => Some(
                recurrence_lines(
                    recurrence,
                    &unknown_event_time(),
                    AccountOperation::EventUpdate,
                )?
                .unwrap_or_default(),
            ),
            _ => None,
        },
        visibility: patch.visibility.map(|visibility| match visibility {
            EventVisibility::Private => "private".to_string(),
            EventVisibility::Public => "public".to_string(),
            EventVisibility::Confidential => "confidential".to_string(),
            EventVisibility::Default => "default".to_string(),
            _ => "default".to_string(),
        }),
        transparency: patch
            .availability
            .map(|availability| transparency(availability).to_string()),
    })
}

fn attendee_from_google(attendee: GoogleAttendee) -> Option<EventAttendee> {
    Some(EventAttendee {
        address: CalendarAddress::Email(attendee.email?),
        name: attendee.display_name,
        role: attendee.resource.map_or_else(
            || {
                attendee
                    .optional
                    .map_or(AttendeeRole::Required, |optional| {
                        if optional {
                            AttendeeRole::Optional
                        } else {
                            AttendeeRole::Required
                        }
                    })
            },
            |resource| {
                if resource {
                    AttendeeRole::Resource
                } else {
                    AttendeeRole::Required
                }
            },
        ),
        status: rsvp_status(attendee.response_status.as_deref()),
    })
}

fn google_attendees(
    attendees: &[EventAttendee],
    operation: AccountOperation,
) -> Result<Option<Vec<GoogleAttendee>>, AccountError> {
    if attendees.is_empty() {
        return Ok(None);
    }
    google_attendee_vec(attendees, operation).map(Some)
}

fn google_attendee_vec(
    attendees: &[EventAttendee],
    operation: AccountOperation,
) -> Result<Vec<GoogleAttendee>, AccountError> {
    attendees
        .iter()
        .map(|attendee| google_attendee(attendee, operation))
        .collect()
}

fn google_attendee(
    attendee: &EventAttendee,
    operation: AccountOperation,
) -> Result<GoogleAttendee, AccountError> {
    // Google invites mailboxes only. An attendee whose scheduling identity
    // is another URI cannot be expressed: dropping the row would report
    // success for a different guest list and inventing a mailbox would invite
    // someone else, so an Outlook user is told it cannot be saved. This runs
    // while the patch is encoded, before any snapshot read or calendar move.
    let Some(email) = attendee.address.email() else {
        return Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                operation,
                "Google Calendar attendees must be mailboxes; a non-mailbox scheduling address cannot be written",
            ),
            GmailErrorContext::calendar_collection(operation),
        ));
    };
    // Google has no information-only guest and never reads one. A create (a
    // copied meeting) keeps the recipient invited as optional. An edit
    // carrying the role is an organizer asking to stop requesting their
    // attendance; writing optional would report that as saved while they are
    // still asked, so it is refused here, before any I/O.
    if attendee.role == AttendeeRole::Informational && operation != AccountOperation::EventCreate {
        return Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                operation,
                "Google Calendar has no information-only guest; an attendee edit cannot set one",
            ),
            GmailErrorContext::calendar_collection(operation),
        ));
    }
    Ok(GoogleAttendee {
        email: Some(email.to_string()),
        display_name: attendee.name.clone(),
        response_status: Some(attendee_status_value(attendee.status, operation)?.to_string()),
        optional: Some(matches!(
            attendee.role,
            AttendeeRole::Optional | AttendeeRole::Informational
        )),
        resource: matches!(attendee.role, AttendeeRole::Resource).then_some(true),
        extra: Map::new(),
    })
}

fn google_time(time: &EventTime, all_day: bool) -> GoogleEventTime {
    if all_day {
        GoogleEventTime {
            date: Some(time.value().to_owned()),
            date_time: None,
            time_zone: time.timezone().map(str::to_owned),
        }
    } else {
        GoogleEventTime {
            date: None,
            date_time: Some(
                attached_instant_spelling(time).unwrap_or_else(|| time.value().to_owned()),
            ),
            time_zone: time.timezone().map(str::to_owned),
        }
    }
}

/// A zoned wall clock another provider projected with the instant it names
/// (an end in the second pass of a fall-back hour, say) is written as that
/// instant with its offset in the zone. Google reads a bare `dateTime`
/// compatibly, which would move such an end to the first pass; an offset
/// `dateTime` beside the same `timeZone` is the instant itself.
fn attached_instant_spelling(time: &EventTime) -> Option<String> {
    if !matches!(time.kind(), EventTimeKind::Zoned(_)) {
        return None;
    }
    let at = time.resolved_instant()?;
    let zone = jiff::tz::TimeZone::get(time.timezone()?).ok()?;
    let offset = zone.to_offset(at);
    let seconds = offset.seconds();
    // RFC 3339 offsets are whole minutes; a historical offset with seconds
    // is spelled in UTC instead, which is the same instant.
    if seconds % 60 != 0 {
        return Some(
            jiff::tz::Offset::UTC
                .to_datetime(at)
                .strftime("%Y-%m-%dT%H:%M:%S%.fZ")
                .to_string(),
        );
    }
    let sign = if seconds < 0 { '-' } else { '+' };
    let minutes = seconds.abs() / 60;
    Some(format!(
        "{}{sign}{:02}:{:02}",
        offset.to_datetime(at).strftime("%Y-%m-%dT%H:%M:%S%.f"),
        minutes / 60,
        minutes % 60
    ))
}

/// A write-side bound with the instant its IANA `timeZone` gives it, so the
/// pair orders by instant whichever way each bound was spelled.
fn resolve_bound(time: &EventTime) -> EventTime {
    match time
        .timezone()
        .and_then(|zone| jiff::tz::TimeZone::get(zone).ok())
    {
        Some(zone) => time.clone().resolved_in(&zone),
        None => time.clone(),
    }
}

fn is_blank_time(time: &EventTime) -> bool {
    time.is_unspecified()
}

// Write-side guard for event times, run before any request (and, on update,
// before the calendar move) so a refused patch strands nothing.
//
// `start` must carry a value. The empty `EventTime` is what the read side
// projects for a cancelled tombstone, and Google has no meaning for a start
// of `dateTime: ""`, so an empty start is malformed caller input:
// `Request(Malformed)` naming `start`.
//
// An empty `end` is how a caller says "no end". The read side projects an
// `endTimeUnspecified: true` event with `CalendarEvent::end` `None`
// (`reference/google/calendar-contacts.md`, "Event projection"), which echoes into a patch as no end
// change at all; an empty `EventTime` is the same statement made explicitly.
// `endTimeUnspecified` is not a writable Events property, so "no end" cannot
// be written; forwarding the empty value would send `dateTime: ""`, and
// substituting the start would fabricate a zero-length end. What an empty end
// can honestly mean on a write therefore depends on the write:
// - a patch leaves the stored end untouched, so the empty end is omitted and
//   the read-modify-write round-trips. That holds whether or not the patch
//   carries `start`: a consumer echoing the whole event sends its unchanged
//   start back, and nothing here can tell an echo from a move without
//   fetching the stored event. A real move past Google's stored placeholder
//   end is refused by Google itself, with nothing invented on this side;
// - a create must send some end, so it is `Unsupported`: the caller has to
//   supply the end it wants.
//
// A non-empty value must also have the shape Google will read, checked here
// rather than left to Google's 400. Google does answer a malformed value with
// a 400, which classifies as `Request(Malformed)` (the caller's input) with
// nothing applied, and that is an honest outcome on a create or a plain field
// patch. It is NOT on an update that also moves the event to another
// calendar: `events.move` has already succeeded when the field patch is
// rejected. The destination-scoped second-leg error retains its own recovery
// class and carries support text recording the move. Since this guard runs
// before the move, the shape rules below (a bare `YYYY-MM-DD` date for an
// all-day value, a full RFC 3339 timestamp with an offset or a local
// date-time plus a `timezone` for a timed one) turn the common bad-input cases
// into a refusal that strands nothing.
//
// Accepted limit: the `timezone` NAME is not validated (that would need a
// time-zone database this crate does not carry, and a false refusal is worse
// than Google's 400), and neither are calendar-valid corner cases beyond what
// the date and timestamp parsers reject. An unknown zone name combined with a
// calendar move can therefore still leave the event moved with a failed
// destination patch; the second-leg error retains its classification and
// names the successful move in support diagnostics.
//
// `is_all_day` is the write's all-day flag when it states one; when it does
// not (a patch that leaves it unset) each value is judged by its own shape,
// exactly as `google_event_from_patch` chooses `date` versus `dateTime`.
fn reject_unusable_write_times(
    operation: AccountOperation,
    start: Option<&EventTime>,
    end: Option<&EventTime>,
    is_all_day: Option<bool>,
) -> Result<(), AccountError> {
    if start.is_some_and(is_blank_time) {
        return Err(caller_input_error(
            operation,
            "Google Calendar event `start` must not be empty".to_string(),
        ));
    }
    for (field, time) in [("start", start), ("end", end)] {
        if let Some(time) = time.filter(|time| !is_blank_time(time)) {
            reject_malformed_time_shape(operation, field, time, is_all_day)?;
        }
    }
    if operation == AccountOperation::EventCreate && end.is_some_and(is_blank_time) {
        return Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                operation,
                "Google Calendar cannot create an event with no end: endTimeUnspecified is not \
                 writable, so a create needs an explicit end",
            ),
            GmailErrorContext::calendar_collection(operation),
        ));
    }
    if let (Some(start), Some(end)) = (start, end.filter(|end| !end.is_unspecified())) {
        resolve_bound(start)
            .validate_end(&resolve_bound(end))
            .map_err(|_| {
                caller_input_error(
                    operation,
                    "Google Calendar end must follow start in the same time domain".to_string(),
                )
            })?;
    }
    Ok(())
}

fn reject_malformed_time_shape(
    operation: AccountOperation,
    field: &str,
    time: &EventTime,
    is_all_day: Option<bool>,
) -> Result<(), AccountError> {
    if is_all_day.unwrap_or_else(|| time.is_all_day()) {
        if time.is_all_day() {
            return Ok(());
        }
        return Err(caller_input_error(
            operation,
            format!("Google Calendar all-day `{field}` must be a YYYY-MM-DD date"),
        ));
    }
    if matches!(time.kind(), EventTimeKind::Offset(_))
        || matches!(time.kind(), EventTimeKind::Zoned(_))
            && time.timezone().is_some_and(|zone| !zone.trim().is_empty())
    {
        return Ok(());
    }

    Err(caller_input_error(
        operation,
        format!(
            "Google Calendar timed `{field}` must be an RFC 3339 timestamp with an offset, \
             or a local date-time with a `timezone`"
        ),
    ))
}

/// The range on the viewer's clock. A zoned bound is resolved in the tz
/// database first; one whose zone it does not know, like a missing or
/// malformed bound, is refused before any request.
fn google_range_window(range: &EventRange) -> Result<RangeWindow, AccountError> {
    let resolve = |time: &EventTime| match time
        .timezone()
        .and_then(|zone| jiff::tz::TimeZone::get(zone).ok())
    {
        Some(zone) => time.clone().resolved_in(&zone),
        None => time.clone(),
    };
    let mut range = range.clone();
    range.start = resolve(&range.start);
    range.end = resolve(&range.end);
    range.window().map_err(|error| {
        caller_input_error(
            AccountOperation::EventsInRange,
            format!("Google Calendar range: {error}"),
        )
    })
}

/// Google selects an all-day event by the midnights of the CALENDAR's zone,
/// not the viewer's, so a June 2 birthday on a calendar fourteen hours
/// ahead of the viewer can end before the viewer's June 2 begins. The query
/// covers both: the viewer's timed window, and the viewer's dates read at
/// every midnight from UTC+14 to UTC-12 (with two hours to spare). `timeMin`
/// compares event ends strictly, so it sits a second below the window, and
/// Google ignores fractions, so both edges are whole seconds rounded
/// outward. The rows the cover lets in are pruned by the window's guard.
fn google_range_cover(window: &RangeWindow) -> (String, String) {
    let span = jiff::SignedDuration::from_hours(14);
    let midnight = |date: jiff::civil::Date| {
        jiff::tz::Offset::UTC
            .to_timestamp(date.to_datetime(jiff::civil::Time::MIN))
            .unwrap_or(jiff::Timestamp::MIN)
    };
    let (first, last) = window.dates();
    let early = |at: jiff::Timestamp, by: jiff::SignedDuration| {
        at.checked_sub(by).unwrap_or(jiff::Timestamp::MIN)
    };
    let late = |at: jiff::Timestamp, by: jiff::SignedDuration| {
        at.checked_add(by).unwrap_or(jiff::Timestamp::MAX)
    };
    let min =
        early(window.start(), jiff::SignedDuration::from_secs(1)).min(early(midnight(first), span));
    let max = window.end().max(late(midnight(last), span));
    let max = if max.subsec_nanosecond() == 0 {
        max
    } else {
        late(max, jiff::SignedDuration::from_secs(1))
    };
    let stamp = |at: jiff::Timestamp| {
        jiff::tz::Offset::UTC
            .to_datetime(at)
            .strftime("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    };
    (stamp(min), stamp(max))
}

/// The `recurrence_id` an `originalStartTime` names: the shared key, on the
/// series clock (the module doc of `bifrost_types::calendar::recurrence_dates`).
/// A `date` is a date key. A `dateTime` is put on the clock of its
/// `timeZone`, the series' zone: an offset-less wall clock is the key as
/// written, an offset one goes through the instant it names. With no
/// `timeZone` the clock is the value's own offset, which is the clock a master
/// start with no `timeZone` projects to; Google requires a `timeZone` on
/// recurring events, so that is a degraded path; with neither a `timeZone` nor
/// an offset there is no clock at all. A value that cannot be put on
/// its clock (an unresolvable zone under an explicit offset, the second pass
/// of a fall-back hour, a malformed value) is left absent with a warning
/// rather than guessed, which would name a different occurrence.
fn recurrence_id(time: GoogleEventTime) -> Option<OccurrenceKey> {
    let Some(value) = time.date_time else {
        return time
            .date
            .as_deref()
            .and_then(|date| date.parse::<jiff::civil::Date>().ok())
            .map(OccurrenceKey::Date);
    };
    let observed = EventTime::from_observed(value.clone(), time.time_zone.clone());
    let clock = recurrence::series_clock(&observed);
    let key = match observed.kind() {
        EventTimeKind::Zoned(local) => Some(local),
        // A bare wall clock with neither zone nor offset is no evidence of
        // the series clock; absent (and the row marked incomplete) rather
        // than guessed. The shared rule that reads a floating value as
        // series-local presupposes a known series clock, which an instance
        // row lacks, and Google's Events reference requires an offset or a
        // `timeZone` here, so this is malformed input, not a floating series.
        EventTimeKind::Floating(_) => None,
        EventTimeKind::Offset(at) => clock.key_of_instant(at),
        _ => None,
    };
    if key.is_none() {
        tracing::warn!(
            original_start = value,
            time_zone = time.time_zone,
            "Google originalStartTime cannot be put on the series clock; recurrence_id left absent"
        );
    }
    key.map(OccurrenceKey::DateTime)
}

fn event_time(time: GoogleEventTime) -> EventTime {
    EventTime::from_observed(
        time.date_time.or(time.date).unwrap_or_default(),
        time.time_zone,
    )
}

// The time a tombstone that carries no time at all projects to. Not a new
// shape on the shared surface: `event_time` already yields an empty value
// for any `GoogleEventTime` carrying neither `date` nor `dateTime`. An
// empty value reads as "the provider did not say", which is the truth for
// a cancelled standalone stub, and is distinguishable from any real
// Google timestamp.
fn unknown_event_time() -> EventTime {
    EventTime::from_observed(String::new(), None)
}

const MOVED_WITHOUT_ID: &str = "Google Calendar acknowledged the move without a usable event id";

fn unaddressable_moved_event(evidence: AccountError, source: &EventId) -> AccountError {
    let mut record = PartialCommitBuilder::new(PrimaryLeg::effectless(StepTargets::unknown()));
    record.committed(
        StepEffect::Moved,
        StepTargets::at_least(vec![TargetRef::new(
            TargetRole::Source,
            ErrorScope::Event { id: source.clone() },
        )]),
        StepReplay::Blocking,
    );
    evidence
        .into_builder()
        .partial_commit(record)
        .try_build()
        .expect("valid unidentified calendar move record")
}

/// A PATCH failed after the move committed. The PATCH leaf keeps its own
/// classification (`leg_recovery`), re-addressed at the destination event;
/// the committed move is `Blocking` because replaying the public update
/// would move again from a source id that no longer exists.
fn moved_event_patch_error(
    error: AccountError,
    source: &EventId,
    destination: EventId,
) -> AccountError {
    let destination = ErrorScope::Event { id: destination };
    let mut record = PartialCommitBuilder::new(PrimaryLeg::new(
        StepEffect::Updated,
        StepTargets::complete(vec![TargetRef::new(
            TargetRole::Subject,
            destination.clone(),
        )]),
        StepReplay::Repeatable,
        Application::from_leaf(&error),
    ));
    record.committed(
        StepEffect::Moved,
        StepTargets::complete(vec![
            TargetRef::new(TargetRole::Source, ErrorScope::Event { id: source.clone() }),
            TargetRef::new(TargetRole::Destination, destination),
        ]),
        StepReplay::Blocking,
    );
    error
        .into_builder()
        .partial_commit(record)
        .try_build()
        .expect("valid calendar move record")
}

fn event_patch_has_non_move_fields(patch: &EventPatch) -> bool {
    patch.title.is_some()
        || patch.description.is_some()
        || patch.location.is_some()
        || patch.start.is_some()
        || patch.end.is_some()
        || patch.is_all_day.is_some()
        || patch.availability.is_some()
        || patch.visibility.is_some()
        || patch.attendees.is_some()
        || patch.changes_recurrence()
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct CalendarEventKey {
    calendar_id: String,
    event_id: String,
}

impl CalendarEventKey {
    fn encode(&self) -> String {
        serde_json::to_string(self).expect("string-only event key serialization")
    }

    fn decode(value: &str) -> Option<Self> {
        serde_json::from_str(value).ok().or_else(|| {
            // Enterprise users must retain access to event ids persisted before
            // the codec change. The old delimiter split remains read-only.
            value
                .split_once(EVENT_ID_SEPARATOR)
                .map(|(calendar, event)| Self {
                    calendar_id: calendar.to_string(),
                    event_id: event.to_string(),
                })
        })
    }
}

fn join_event_id(calendar_id: &str, event_id: &str) -> String {
    // Event ids are durable identities a consumer has already stored. Minting
    // a new spelling would make every synced event look new to an Outlook-style
    // client, which expects its calendar to stay put across an upgrade. Google
    // calendar ids (addresses) and event ids (base32hex) never contain the
    // separator, so the historical form stays the minted one; the JSON form is
    // only used when a component would make the split ambiguous.
    if calendar_id.contains(EVENT_ID_SEPARATOR) || event_id.contains(EVENT_ID_SEPARATOR) {
        return CalendarEventKey {
            calendar_id: calendar_id.to_string(),
            event_id: event_id.to_string(),
        }
        .encode();
    }
    format!("{calendar_id}{EVENT_ID_SEPARATOR}{event_id}")
}

fn split_event_id(
    value: &str,
    operation: AccountOperation,
) -> Result<(String, String), AccountError> {
    CalendarEventKey::decode(value)
        .map(|key| (key.calendar_id, key.event_id))
        .ok_or_else(|| {
            caller_input_error(
                operation,
                "Google event id is missing calendar id".to_string(),
            )
        })
}

/// The `recurrence[]` lines for `recurrence` on a series whose start is
/// `start` (the start written beside them, or the stored one when the patch
/// moves no start): its keys are on that start's clock.
fn recurrence_lines(
    recurrence: &EventRecurrence,
    start: &EventTime,
    operation: AccountOperation,
) -> Result<Option<Vec<String>>, AccountError> {
    // Validate before rendering so malformed caller rules never reach Calendar.
    let rule = recurrence
        .parsed_rule()
        .map_err(|error| caller_input_error(operation, error.to_string()))?;
    let mut lines = Vec::new();
    if let Some(rule) = rule {
        // A cutoff is put on the start's clock as a `Rule` edit puts it:
        // one whose form cannot be written exactly there (a date beside a
        // timed start, a local time in a fold or gap) is refused as on that
        // door, a zoned local time is written in UTC, and one before the
        // start is the caller's contradiction. Only reached with the real
        // start: `recurrence_needs_clock` holds a startless `Set` carrying
        // an `UNTIL` for the snapshot.
        let mut text = recurrence
            .rrule
            .clone()
            .unwrap_or_else(|| rule.as_str().to_owned());
        if let Some(until) = rule.until() {
            let native = recurrence::until_on_clock(until, start).map_err(|message| {
                error::into_account_error(
                    crate::error::Error::unsupported_with(operation, message),
                    GmailErrorContext::calendar_collection(operation),
                )
            })?;
            refuse_until_before_start(native, start, operation)?;
            if native != until {
                text = bifrost_types::calendar::RecurrenceEnd::until(native)
                    .and_then(|end| end.applied_to(rule.as_str()))
                    .map_err(|_| {
                        error::into_account_error(
                            crate::error::Error::unsupported_with(
                                operation,
                                "Google recurrence UNTIL cannot be written exactly on the series clock",
                            ),
                            GmailErrorContext::calendar_collection(operation),
                        )
                    })?
                    .to_string();
            }
        }
        lines.push(format!("RRULE:{text}"));
    }
    let series = recurrence::series_clock(start);
    let exdate = recurrence
        .exdate
        .iter()
        .copied()
        .map(RecurrenceDate::from)
        .collect::<Vec<_>>();
    for (values, property) in [
        (recurrence.rdate.as_slice(), DateProperty::Rdate),
        (exdate.as_slice(), DateProperty::Exdate),
    ] {
        lines.extend(
            recurrence::write_lines(values, property, &series)
                .map_err(|message| caller_input_error(operation, message))?,
        );
    }
    Ok((!lines.is_empty()).then_some(lines))
}

/// Refuse a written rule whose pattern does not generate `start`, the series
/// start Google will hold. Google expands such a pair with the start as an
/// extra occurrence, RFC 5545 leaves it undefined and Graph drops the start:
/// an Outlook user who asks for every Tuesday from a Monday start does not
/// expect a Monday meeting. A pattern the shared predicate cannot judge, or
/// a start whose wall clock on the series zone is unknown, passes.
fn refuse_unsynchronized_rule(
    rule: &bifrost_types::calendar::RecurrenceRule,
    start: &EventTime,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if rule_misses_start(rule, start) {
        return Err(caller_input_error(
            operation,
            "recurrence.rrule: the recurrence rule does not generate the series start; move the start onto the pattern".to_string(),
        ));
    }
    Ok(())
}

/// Whether `rule` is proven not to generate `start` on the clock Google
/// expands it on: the start's `timeZone`, an explicit offset converted into
/// it (whichever pass of a fold it names). A pattern the shared predicate
/// cannot judge, or a start whose wall clock is unknown, is not.
fn rule_misses_start(rule: &bifrost_types::calendar::RecurrenceRule, start: &EventTime) -> bool {
    let zone = start.timezone().filter(|name| !name.is_empty());
    let wall = match (start.instant(), zone) {
        (Some(at), Some(name)) => jiff::tz::TimeZone::get(name)
            .ok()
            .map(|zone| zone.to_datetime(at)),
        _ => start.local_datetime(),
    };
    wall.and_then(|wall| rule.admits_start(wall, start.is_all_day())) == Some(false)
}

/// Refuse a series start move that keeps values written on the old clock:
/// RDATE / EXDATE lines, a rule `UNTIL`, or a line the crate cannot model.
/// A daily 09:00 series moved to 10:00 would keep a 09:00 exclusion naming no
/// meeting, so a meeting the Outlook user cancelled comes back, and a 09:00
/// cutoff would drop the last 10:00 meeting. Shifting every key by the move's
/// delta is a guess (DST, week shifts), as JMAP and CalDAV rule too, so the
/// move is refused `Unsupported` and the caller restates the recurrence with
/// it. Judged on the array of the event being patched: an instance has none,
/// so a one-meeting edit is never vetoed by its series' dates. A start that
/// names the stored one (`same_start`) is no move.
fn refuse_start_move_over_clock_keys(
    current: &GoogleEvent,
    wire: &GoogleEventPatch,
) -> Result<(), AccountError> {
    let (Some(written), Some(stored)) = (wire.start.as_ref(), current.start.as_ref()) else {
        return Ok(());
    };
    if same_start(written, stored) {
        return Ok(());
    }
    let keyed = recurrence::StoredLines::parse(current.recurrence.as_deref())
        .map_or(true, |lines| lines.holds_clock_keys());
    if keyed {
        return Err(unsupported_event_update(
            "Google series start moves cannot keep recurrence dates or an UNTIL written on the old start's clock; send the recurrence with the move",
        ));
    }
    Ok(())
}

/// Whether a written start names the stored one on the same series clock:
/// an exact echo; two valid DATE values on one day (Google gives an all-day
/// zone no meaning); or two date-times under one named zone resolving to the
/// same instant. A date-time with no named zone keys recurrence on its own
/// offset, so only an exact echo matches it; a zone change is a move even at
/// the same instant, since later occurrences shift across DST.
fn same_start(written: &GoogleEventTime, stored: &GoogleEventTime) -> bool {
    let zone = |time: &GoogleEventTime| time.time_zone.clone().filter(|zone| !zone.is_empty());
    if written.date == stored.date
        && written.date_time == stored.date_time
        && zone(written) == zone(stored)
    {
        return true;
    }
    if let (Some(a), Some(b)) = (wire_date(written), wire_date(stored)) {
        return a == b;
    }
    if written.date.is_some() || stored.date.is_some() {
        return false;
    }
    zone(written).is_some()
        && zone(written) == zone(stored)
        && wire_instant(written).is_some_and(|at| wire_instant(stored) == Some(at))
}

/// Refuse a start moved under the kept rule onto a date the rule does not
/// select (a `BYDAY=MO` series moved to a Tuesday): Google would expand the
/// start as an extra occurrence beside a pattern it is not on. Refused as
/// the caller's malformed move on `start`, as every provider refuses it; an
/// Outlook user moving a series onto another weekday restates the pattern.
/// Only where the stored start was itself on the pattern, so a series
/// already held that way is not refused for what it held. A rule the
/// projection cannot parse is not judged.
fn refuse_start_off_kept_rule(
    current: &GoogleEvent,
    start: &EventTime,
    stored_start: &EventTime,
) -> Result<(), AccountError> {
    let Some(rule) = recurrence::read(
        current.recurrence.as_deref(),
        &recurrence::series_clock(stored_start),
    )
    .rrule
    .and_then(|rule| rule.parse::<bifrost_types::calendar::RecurrenceRule>().ok()) else {
        return Ok(());
    };
    if rule_misses_start(&rule, start) && !rule_misses_start(&rule, stored_start) {
        return Err(caller_input_error(
            AccountOperation::EventUpdate,
            "start: the moved start falls on a date the series' repeat pattern does not select; move the start onto the pattern or send the recurrence with the move".to_string(),
        ));
    }
    Ok(())
}

/// Refuse a recurrence cutoff that falls before the series start: such a
/// rule holds no occurrence past the start, a contradiction an Outlook user
/// is told about rather than shown a one-meeting "series". Compared in the
/// cutoff's own domain (a date against the start's date, a UTC cutoff
/// against the start's instant, a floating one against its wall clock);
/// `UNTIL` is inclusive, so a cutoff at the start passes. A cutoff whose
/// form does not fit the start is left to `until_on_clock`'s refusal.
fn refuse_until_before_start(
    until: bifrost_types::calendar::RecurrenceUntil,
    start: &EventTime,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let Ok(native) = recurrence::until_on_clock(until, start) else {
        return Ok(());
    };
    if recurrence::until_precedes_start(native, start) {
        return Err(caller_input_error(
            operation,
            "recurrence.rrule: the recurrence UNTIL falls before the series start".to_string(),
        ));
    }
    Ok(())
}

/// Whether a recurrence write needs to know the series clock: it carries
/// dates, whose keys are on that clock, or a rule `UNTIL`, which is checked
/// against the start and written on its clock.
fn recurrence_needs_clock(recurrence: &EventRecurrence) -> bool {
    !recurrence.rdate.is_empty()
        || !recurrence.exdate.is_empty()
        || recurrence
            .parsed_rule()
            .ok()
            .flatten()
            .is_some_and(|rule| rule.until().is_some())
}

fn event_status(value: Option<&str>) -> EventStatus {
    // An absent status is `confirmed`, the documented Google default, so
    // `Unknown` means only an unrecognized value.
    match value.unwrap_or("confirmed") {
        "confirmed" => EventStatus::Confirmed,
        "tentative" => EventStatus::Tentative,
        "cancelled" => EventStatus::Cancelled,
        _ => EventStatus::Unknown,
    }
}

fn google_event_status(value: EventStatus) -> &'static str {
    match value {
        EventStatus::Tentative => "tentative",
        EventStatus::Cancelled => "cancelled",
        EventStatus::Confirmed | EventStatus::Unknown => "confirmed",
        _ => "confirmed",
    }
}

fn visibility(value: Option<&str>) -> EventVisibility {
    match value.unwrap_or_default() {
        "private" => EventVisibility::Private,
        "public" => EventVisibility::Public,
        "confidential" => EventVisibility::Confidential,
        _ => EventVisibility::Default,
    }
}

fn availability(value: Option<&str>) -> EventAvailability {
    match value.unwrap_or_default() {
        "transparent" => EventAvailability::Free,
        "opaque" => EventAvailability::Busy,
        _ => EventAvailability::Unknown,
    }
}

fn transparency(value: EventAvailability) -> &'static str {
    match value {
        EventAvailability::Free => "transparent",
        EventAvailability::Busy | EventAvailability::Tentative | EventAvailability::OutOfOffice => {
            "opaque"
        }
        EventAvailability::Unknown => "opaque",
        _ => "opaque",
    }
}

fn rsvp_status(value: Option<&str>) -> RsvpStatus {
    match value.unwrap_or_default() {
        "accepted" => RsvpStatus::Accepted,
        "declined" => RsvpStatus::Declined,
        "tentative" => RsvpStatus::Tentative,
        "needsAction" => RsvpStatus::NeedsAction,
        _ => RsvpStatus::Unknown,
    }
}

fn attendee_status_value(
    value: RsvpStatus,
    operation: AccountOperation,
) -> Result<&'static str, AccountError> {
    match value {
        RsvpStatus::Accepted => Ok("accepted"),
        RsvpStatus::Declined => Ok("declined"),
        RsvpStatus::Tentative => Ok("tentative"),
        RsvpStatus::NeedsAction => Ok("needsAction"),
        // Google Calendar has no wire value for delegated or future shared
        // states. Refuse before a create, update, or move can write a
        // misleading `needsAction` response on the attendee's behalf.
        _ => Err(error::into_account_error(
            crate::error::Error::unsupported_with(
                operation,
                "Google Calendar cannot write this attendee status",
            ),
            GmailErrorContext::calendar_collection(operation),
        )),
    }
}

fn rsvp_request_value(value: RsvpStatus) -> Result<&'static str, AccountError> {
    attendee_status_value(value, AccountOperation::EventRsvp)
}

fn rsvp_google_attendees_for_self(
    attendees: &mut Option<Vec<GoogleAttendee>>,
    self_email: &str,
    response_status: &str,
) -> Result<(), AccountError> {
    let Some(attendees) = attendees.as_mut() else {
        return Err(rsvp_unsupported(
            "Google Calendar event does not contain the account attendee",
        ));
    };
    // Google marks the authenticated account's attendee with `self: true`.
    // That identity is authoritative when the account uses an alias or a
    // secondary/delegated calendar whose attendee email differs from profile.
    let index = attendees
        .iter()
        .position(|attendee| attendee.extra.get("self").and_then(Value::as_bool) == Some(true))
        .or_else(|| {
            attendees.iter().position(|attendee| {
                attendee
                    .email
                    .as_deref()
                    .is_some_and(|email| email.eq_ignore_ascii_case(self_email))
            })
        });
    let Some(attendee) = index.and_then(|index| attendees.get_mut(index)) else {
        // The event state has no attendee for this account. This is an
        // unsupported RSVP target, not malformed caller input.
        return Err(rsvp_unsupported(
            "Google Calendar event does not contain the account attendee",
        ));
    };
    attendee.response_status = Some(response_status.to_string());
    Ok(())
}

fn rsvp_unsupported(detail: impl Into<String>) -> AccountError {
    error::into_account_error(
        crate::error::Error::unsupported_with(AccountOperation::EventRsvp, detail),
        GmailErrorContext::calendar_collection(AccountOperation::EventRsvp),
    )
}

fn collection_error(error: crate::Error, operation: AccountOperation) -> AccountError {
    error::into_account_error(error, GmailErrorContext::calendar_collection(operation))
}

fn event_error(error: crate::Error, operation: AccountOperation, id: String) -> AccountError {
    error::into_account_error(error, GmailErrorContext::calendar_event(operation, id))
}

/// The CALLER's input cannot be used - an event id, page cursor or range
/// bound this crate cannot express. (A cursor that was valid when minted but
/// names a calendar since removed is state that moved, not this.) Refused
/// before the request it would shape is sent, so never a provider fault:
/// `Request(Malformed)`, per the local-refusal rule in `reference/error-model.md`.
fn caller_input_error(operation: AccountOperation, message: String) -> AccountError {
    error::into_account_error(
        crate::error::Error::invalid_request(operation, message),
        GmailErrorContext::calendar_collection(operation),
    )
}

/// A pagination walk refused to follow its next token: a repeated token is
/// the provider's contract breach, the page budget is this crate's own limit.
fn page_refusal(operation: AccountOperation, refusal: crate::error::PageRefusal) -> AccountError {
    error::into_account_error(
        crate::error::Error::from(refusal),
        GmailErrorContext::calendar_collection(operation),
    )
}

/// A complete response Google sent lacks `field`, which it must carry (a
/// created event with no id, a live event with no start or end): a provider
/// fault, `Protocol(MissingField)` with `AttemptCause(Acknowledged)`. Only for
/// use after the response arrived.
fn local_error_with_field(
    operation: AccountOperation,
    field: &'static str,
    message: String,
) -> AccountError {
    error::into_account_error(
        crate::error::Error::missing_field(field, message),
        GmailErrorContext::calendar_collection(operation),
    )
}

#[cfg(test)]
mod tests {
    use bifrost_net::test_support::{Canned, ScriptedDispatch};
    use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource};
    use bifrost_types::RecoveryClass;
    use bytes::Bytes;
    use reqwest::StatusCode;

    use super::*;
    use bifrost_types::RecurrenceEdit;

    /// Caller input Google Calendar cannot express is refused before any
    /// request, as the caller's fault - never `Protocol(MissingField)`, which
    /// used to blame Google for an id or cursor it never saw.
    #[test]
    fn persisted_calendar_keys_and_delimiter_components_round_trip() {
        let event = CalendarEventKey {
            calendar_id: "calendar::with\nseparator".to_string(),
            event_id: "event::part".to_string(),
        };
        assert_eq!(CalendarEventKey::decode(&event.encode()), Some(event));
        assert_eq!(
            split_event_id("primary::old", AccountOperation::EventGet).unwrap(),
            ("primary".to_string(), "old".to_string())
        );
        let calendars = vec!["calendar\npart".to_string()];
        assert_eq!(
            resolve_cross_calendar_position(
                cross_position(&calendars[0], "opaque\ntoken"),
                &calendars
            )
            .unwrap(),
            (
                0,
                Some(Resume {
                    page_token: Some("opaque\ntoken".to_string()),
                    max_results: 250,
                    skip: 0,
                    prefix: None,
                })
            )
        );
        assert!(CrossPosition::parse(Some("primary\nold-token")).is_err());
        // The previous position layout recorded neither the token's size nor
        // a list-order-independent place in the walk: retired.
        assert!(
            CrossPosition::parse(Some(r#"{"calendar_id":"primary","page_token":"t"}"#)).is_err()
        );
    }

    #[test]
    fn unusable_caller_input_is_a_client_bug_not_a_provider_fault() {
        let assert_client_bug = |error: AccountError| {
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Request(
                        bifrost_types::RequestErrorKind::Malformed
                    )
                ),
                "got {:?}",
                error.kind()
            );
            assert!(matches!(error.recovery(), RecoveryClass::ClientBug));
        };

        assert_client_bug(
            split_event_id("no-separator", AccountOperation::EventGet)
                .expect_err("an event id without a calendar id is refused"),
        );
        assert_client_bug(
            google_range_window(&EventRange::new(
                CalendarId("primary".into()),
                EventTime::from_observed("2026-09-29T10:00:00", Some("Not/AZone".into())),
                EventTime::from_observed("2026-09-30T10:00:00Z", None),
                bifrost_types::calendar::ViewerZone::utc(),
            ))
            .expect_err("a bound in a zone nobody resolves is refused"),
        );
        assert_client_bug(
            super::super::page_cursor::token(
                &[0xff],
                &test_owner(),
                AccountOperation::EventSearch,
                "",
            )
            .expect_err("a non-UTF-8 cursor is refused"),
        );

        // A cursor this crate minted, naming a calendar removed between pages:
        // state that moved, so a conflict whose refresh is restarting the
        // search - neither the caller's fault nor the provider's.
        let stale = resolve_cross_calendar_position(cross_position("primary", "token"), &[])
            .expect_err("a cursor naming an unlisted calendar is refused");
        assert_eq!(
            *stale.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert!(matches!(
            stale.recovery(),
            RecoveryClass::Retry(advice)
                if advice.disposition == bifrost_types::RetryDisposition::AfterStateRefresh
        ));
    }

    fn canned_json(status: StatusCode, value: serde_json::Value) -> Canned {
        Canned::Response {
            status,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from(serde_json::to_vec(&value).expect("fixture serializes")),
        }
    }

    #[test]
    fn recurrence_writes_use_shared_rule_validation() {
        let recurrence = EventRecurrence {
            rrule: Some("FREQ=DAILY;COUNT=0".into()),
            ..Default::default()
        };
        assert!(
            recurrence_lines(
                &recurrence,
                &unknown_event_time(),
                AccountOperation::EventCreate
            )
            .is_err()
        );
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(recurrence)),
            ..Default::default()
        };
        assert!(google_event_from_patch(&patch, None).is_err());
    }

    fn scripted_client(steps: Vec<Canned>) -> (Arc<GmailClient>, Arc<ScriptedDispatch>) {
        let script = ScriptedDispatch::new(steps);
        let net = bifrost_net::test_support::scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::new(StaticTokenSource::new("token", None)),
            RetryPolicy::disabled(),
        );
        (
            Arc::new(GmailClient::with_account_net("https://gmail.test", net)),
            script,
        )
    }

    fn timed(value: &str) -> GoogleEventTime {
        GoogleEventTime {
            date: None,
            date_time: Some(value.to_string()),
            time_zone: None,
        }
    }

    #[test]
    fn google_event_maps_transparency_and_original_start_time() {
        let event = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("e1".to_string()),
                start: Some(timed("2026-06-02T12:00:00Z")),
                end: Some(timed("2026-06-02T13:00:00Z")),
                transparency: Some("transparent".to_string()),
                original_start_time: Some(timed("2026-06-01T12:00:00Z")),
                ..GoogleEvent::default()
            },
            AccountOperation::EventGet,
        )
        .expect("valid event");

        assert_eq!(event.availability, EventAvailability::Free);
        // No `timeZone`: the key is on the value's own (UTC) clock.
        assert_eq!(
            event.recurrence.recurrence_id,
            Some(OccurrenceKey::DateTime(
                "2026-06-01T12:00:00".parse().unwrap()
            ))
        );
        assert!(!event.recurrence.incomplete);

        // An original start with no key on its clock (the second pass of the
        // Oslo fall-back hour) leaves the row marked incomplete.
        let lost = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("e1".to_string()),
                start: Some(timed("2026-10-25T05:00:00Z")),
                end: Some(timed("2026-10-25T06:00:00Z")),
                original_start_time: Some(GoogleEventTime {
                    date: None,
                    date_time: Some("2026-10-25T01:30:00Z".to_string()),
                    time_zone: Some("Europe/Oslo".to_string()),
                }),
                ..GoogleEvent::default()
            },
            AccountOperation::EventGet,
        )
        .expect("valid event");
        assert_eq!(lost.recurrence.recurrence_id, None);
        assert!(lost.recurrence.incomplete);
    }

    #[test]
    fn google_event_rejects_missing_times() {
        let error = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("e1".to_string()),
                end: Some(timed("2026-06-02T13:00:00Z")),
                ..GoogleEvent::default()
            },
            AccountOperation::EventGet,
        )
        .expect_err("missing start should fail");

        assert_eq!(error.operation(), Some(AccountOperation::EventGet));
    }

    #[tokio::test]
    async fn caller_event_etags_reach_patch_and_delete_and_conflict() {
        for delete in [false, true] {
            let (client, script) = scripted_client(vec![canned_json(
                StatusCode::PRECONDITION_FAILED,
                json!({"error": {"code": 412, "message": "stale", "errors": [{"reason": "conditionNotMet"}]}}),
            )]);
            let expected = Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::GoogleCalendar,
                bifrost_types::ObjectType::CalendarEvent,
                "\"caller-old\"",
            ));
            let error = if delete {
                delete_if_version(client, EventId(join_event_id("primary", "e1")), expected).await
            } else {
                update(
                    client,
                    EventId(join_event_id("primary", "e1")),
                    EventPatch {
                        expected_version: expected,
                        title: Some(Some("new title".into())),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
            }
            .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::ConcurrencyConflict
            );
            let requests = script.requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].headers.get("If-Match").unwrap(),
                "\"caller-old\""
            );
        }
    }

    #[tokio::test]
    async fn absent_event_version_keeps_unconditional_patch_and_delete() {
        for delete in [false, true] {
            let (client, script) = scripted_client(vec![canned_json(StatusCode::OK, json!({}))]);
            if delete {
                delete_if_version(client, EventId(join_event_id("primary", "e1")), None)
                    .await
                    .unwrap();
            } else {
                let _ = update(
                    client,
                    EventId(join_event_id("primary", "e1")),
                    EventPatch {
                        title: Some(Some("new title".into())),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            }
            let requests = script.requests();
            assert_eq!(requests.len(), 1);
            assert!(!requests[0].headers.contains_key("If-Match"));
        }
    }

    #[tokio::test]
    async fn caller_event_version_refuses_relocation_before_io() {
        let (client, script) = scripted_client(Vec::new());
        let error = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                expected_version: Some(bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::GoogleCalendar,
                    bifrost_types::ObjectType::CalendarEvent,
                    "\"old\"",
                )),
                calendar_id: Some(CalendarId("other".into())),
                title: Some(Some("new title".into())),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert!(script.requests().is_empty());
    }

    fn recurrence_patch(expected: Option<&str>, calendar: Option<&str>) -> EventPatch {
        EventPatch {
            expected_version: expected.map(|tag| {
                bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::GoogleCalendar,
                    bifrost_types::ObjectType::CalendarEvent,
                    tag,
                )
            }),
            calendar_id: calendar.map(|id| CalendarId(id.into())),
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY".into()),
                ..EventRecurrence::default()
            })),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn partial_recurrence_rule_keeps_raw_dates_and_uses_snapshot_etag() {
        let dates = [
            "exdate;X-ORIGIN=sync:unreadable",
            "RDATE;VALUE=DATE:20260606",
        ];
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "recurrence": [dates[0], "RRULE:FREQ=WEEKLY;COUNT=5", dates[1]],
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let mut patch = recurrence_patch(Some("\"v1\""), None);
        patch.recurrence = Some(RecurrenceEdit::Rule("FREQ=DAILY;COUNT=3".parse().unwrap()));
        let _ = update(client, EventId(join_event_id("primary", "e1")), patch)
            .await
            .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, reqwest::Method::GET);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert_eq!(requests[1].headers.get("If-Match").unwrap(), "\"v1\"");
        let body: Value = serde_json::from_slice(requests[1].body.as_deref().unwrap()).unwrap();
        assert_eq!(
            body,
            json!({"recurrence": [dates[0], "RRULE:FREQ=DAILY;COUNT=3", dates[1]]})
        );
    }

    #[tokio::test]
    async fn partial_recurrence_end_rebuilds_from_the_move_destination() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"source\"",
                    "start": {"dateTime": "2026-06-02T09:00:00Z"},
                    "recurrence": ["RRULE:FREQ=DAILY;COUNT=4"],
                }),
            ),
            canned_json(
                StatusCode::OK,
                json!({
                    "id": "e1", "etag": "\"destination\"",
                    "start": {"dateTime": "2026-06-02T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "recurrence": [
                        "rrule;X-ORIGIN=\"sync:copy\":FREQ=WEEKLY;COUNT=7;BYDAY=TU",
                        "RDATE;VALUE=DATE:20260609",
                        "EXDATE:unreadable",
                    ],
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let mut patch = recurrence_patch(None, Some("other"));
        let cutoff: bifrost_types::calendar::RecurrenceRule =
            "FREQ=DAILY;UNTIL=20260616T090000".parse().unwrap();
        patch.recurrence = Some(RecurrenceEdit::End(
            bifrost_types::calendar::RecurrenceEnd::until(cutoff.until().unwrap()).unwrap(),
        ));
        let _ = update(client, EventId(join_event_id("primary", "e1")), patch)
            .await
            .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].method, reqwest::Method::POST);
        assert_eq!(requests[2].method, reqwest::Method::PATCH);
        assert_eq!(
            requests[2].headers.get("If-Match").unwrap(),
            "\"destination\""
        );
        let body: Value = serde_json::from_slice(requests[2].body.as_deref().unwrap()).unwrap();
        assert_eq!(
            body,
            json!({"recurrence": [
                "rrule;X-ORIGIN=\"sync:copy\":FREQ=WEEKLY;BYDAY=TU;UNTIL=20260616T070000Z",
                "RDATE;VALUE=DATE:20260609",
                "EXDATE:unreadable",
            ]})
        );
    }

    #[tokio::test]
    async fn partial_recurrence_refuses_anchor_changes_and_ruleless_end() {
        use bifrost_types::calendar::RecurrenceEnd;

        for (start, is_all_day) in [
            (Some(EventTime::parse("2026-06-02", None).unwrap()), None),
            (None, Some(true)),
        ] {
            for end_only in [false, true] {
                let stored = json!({
                    "etag": "\"v1\"",
                    "start": {"date": "2026-06-02"},
                    "recurrence": ["RDATE;VALUE=DATE:unreadable"],
                });
                let responses = if end_only {
                    vec![]
                } else {
                    vec![canned_json(StatusCode::OK, stored)]
                };
                let (client, script) = scripted_client(responses);
                let recurrence = if end_only {
                    RecurrenceEdit::End(RecurrenceEnd::never())
                } else {
                    RecurrenceEdit::Rule("FREQ=DAILY".parse().unwrap())
                };
                let error = update(
                    client,
                    EventId(join_event_id("primary", "e1")),
                    EventPatch {
                        start: start.clone(),
                        is_all_day,
                        recurrence: Some(recurrence),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
                assert_eq!(
                    error.kind(),
                    &AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
                );
                assert_eq!(script.requests().len(), usize::from(!end_only));
            }
        }

        for recurrence in [json!(null), json!(["RDATE;VALUE=DATE:20260609"])] {
            let (client, script) = scripted_client(vec![canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "recurrence": recurrence}),
            )]);
            let error = update(
                client,
                EventId(join_event_id("primary", "e1")),
                EventPatch {
                    recurrence: Some(RecurrenceEdit::End(RecurrenceEnd::never())),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert_eq!(script.requests().len(), 1);
        }
    }

    #[tokio::test]
    async fn partial_recurrence_rule_uses_authored_start_when_no_dates_are_kept() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "start": {"date": "2026-06-02"}}),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let zone = Some("Europe/Oslo".to_owned());
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                start: Some(EventTime::parse("2026-06-02T09:00:00+02:00", zone.clone()).unwrap()),
                end: Some(EventTime::parse("2026-06-02T10:00:00+02:00", zone).unwrap()),
                recurrence: Some(RecurrenceEdit::Rule(
                    "FREQ=DAILY;UNTIL=20260609T090000".parse().unwrap(),
                )),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        let body: Value = serde_json::from_slice(requests[1].body.as_deref().unwrap()).unwrap();
        assert_eq!(
            body["recurrence"],
            json!(["RRULE:FREQ=DAILY;UNTIL=20260609T070000Z"])
        );
    }

    #[tokio::test]
    async fn partial_recurrence_refuses_unmodelled_lines_and_instances_before_move() {
        let end = bifrost_types::calendar::RecurrenceEnd::never();
        let rule = RecurrenceEdit::Rule("FREQ=DAILY".parse().unwrap());
        for (edit, stored) in [rule, RecurrenceEdit::End(end)].into_iter().flat_map(|edit| {
            [
                json!({"recurrence": ["RRULE:FREQ=WEEKLY", "RRULE:FREQ=MONTHLY"]}),
                json!({"recurrence": ["RRULE:FREQ=WEEKLY", "EXRULE:FREQ=DAILY"]}),
                json!({"recurrence": ["RRULE:FREQ=WEEKLY", "X-DATES:20260603"]}),
                json!({"recurrence": ["RRULE:FREQ=WEEKLY", "EXDATE;TZID:20260603"]}),
                json!({"recurrence": ["RRULE:FREQ=WEEKLY"], "recurringEventId": "series"}),
                json!({"recurrence": ["RRULE:FREQ=WEEKLY"], "originalStartTime": {"date": "2026-06-03"}}),
            ].into_iter().map(move |stored| (edit.clone(), stored))
        }) {
            let mut stored = stored;
            stored["etag"] = json!("\"v1\"");
            let (client, script) = scripted_client(vec![canned_json(StatusCode::OK, stored)]);
            let mut patch = recurrence_patch(None, Some("other"));
            patch.recurrence = Some(edit);
            let error = update(client, EventId(join_event_id("primary", "e1")), patch)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), &AccountErrorKind::Unsupported(AccountOperation::EventUpdate));
            let requests = script.requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].method, reqwest::Method::GET);
        }
    }

    #[tokio::test]
    async fn a_recurrence_patch_over_lines_the_projection_drops_is_refused() {
        for lossy in [
            "EXDATE;TZID=Not/AZone:20260603T090000",
            "RRULE:FREQ=MONTHLY",
            "EXRULE:FREQ=WEEKLY;BYDAY=FR",
        ] {
            let (client, script) = scripted_client(vec![canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "recurrence": ["RRULE:FREQ=WEEKLY", lossy]}),
            )]);
            let error = update(
                client,
                EventId(join_event_id("primary", "e1")),
                recurrence_patch(None, None),
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate),
                "{lossy:?}"
            );
            let requests = script.requests();
            assert_eq!(requests.len(), 1, "{lossy:?}: only the read went out");
            assert_eq!(requests[0].method, reqwest::Method::GET);
        }
    }

    #[tokio::test]
    async fn a_recurrence_patch_is_conditioned_on_the_snapshot_it_inspected() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "start": {"dateTime": "2026-06-02T09:00:00Z"},
                    "recurrence": ["RRULE:FREQ=WEEKLY", "EXDATE:20260603T090000Z"],
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            recurrence_patch(None, None),
        )
        .await
        .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].headers.get("If-Match").unwrap(), "\"v1\"");
    }

    /// A recurrence patch that carries dates and no start is keyed on the
    /// stored start's clock, which the snapshot read supplies: the exclusion
    /// goes out under the stored `timeZone`. Encoding it before the read (with
    /// no clock) would have to guess one.
    #[tokio::test]
    async fn recurrence_dates_without_a_start_are_written_on_the_stored_clock() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "start": {"dateTime": "2026-06-02T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "recurrence": ["RRULE:FREQ=WEEKLY"],
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let mut patch = recurrence_patch(None, None);
        let Some(RecurrenceEdit::Set(recurrence)) = patch.recurrence.as_mut() else {
            unreachable!("recurrence_patch sets a rule");
        };
        recurrence.exdate = vec![OccurrenceKey::DateTime(
            "2026-06-09T09:00:00".parse().unwrap(),
        )];
        let _ = update(client, EventId(join_event_id("primary", "e1")), patch)
            .await
            .unwrap();
        let requests = script.requests();
        let body: Value =
            serde_json::from_slice(requests[1].body.as_deref().expect("body")).expect("json");
        assert_eq!(
            body["recurrence"],
            json!([
                "RRULE:FREQ=DAILY",
                "EXDATE;TZID=Europe/Oslo:20260609T090000"
            ])
        );
    }

    #[tokio::test]
    async fn a_stale_caller_version_conflicts_before_the_recurrence_write() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({"etag": "\"v2\"", "recurrence": ["RRULE:FREQ=WEEKLY"]}),
        )]);
        let error = update(
            client,
            EventId(join_event_id("primary", "e1")),
            recurrence_patch(Some("\"v1\""), None),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test]
    async fn moved_recurrence_dates_are_keyed_on_the_destination_start() {
        // The start zone changed between the source read and the move: the
        // PATCH, conditioned on the destination, carries keys for its clock.
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "start": {"dateTime": "2026-06-02T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "recurrence": ["RRULE:FREQ=WEEKLY"],
                }),
            ),
            canned_json(
                StatusCode::OK,
                json!({
                    "id": "e1", "etag": "\"moved\"",
                    "start": {"dateTime": "2026-06-02T09:00:00-04:00", "timeZone": "America/New_York"},
                    "recurrence": ["RRULE:FREQ=WEEKLY"],
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let mut patch = recurrence_patch(None, Some("other"));
        let Some(RecurrenceEdit::Set(recurrence)) = patch.recurrence.as_mut() else {
            unreachable!("recurrence_patch sets a rule");
        };
        recurrence.exdate = vec![OccurrenceKey::DateTime(
            "2026-06-09T09:00:00".parse().unwrap(),
        )];
        let _ = update(client, EventId(join_event_id("primary", "e1")), patch)
            .await
            .unwrap();
        let requests = script.requests();
        let body: Value =
            serde_json::from_slice(requests[2].body.as_deref().expect("body")).expect("json");
        assert_eq!(
            body["recurrence"],
            json!([
                "RRULE:FREQ=DAILY",
                "EXDATE;TZID=America/New_York:20260609T090000"
            ])
        );
    }

    #[tokio::test]
    async fn a_moved_recurrence_patch_is_conditioned_on_the_move_response() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "recurrence": ["RRULE:FREQ=WEEKLY"]}),
            ),
            canned_json(
                StatusCode::OK,
                json!({"id": "e1", "etag": "\"moved\"", "recurrence": ["RRULE:FREQ=WEEKLY"]}),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            recurrence_patch(None, Some("other")),
        )
        .await
        .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2].headers.get("If-Match").unwrap(), "\"moved\"");

        // A line that arrived between the source read and the move is caught
        // on the move response, after the move committed.
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "recurrence": ["RRULE:FREQ=WEEKLY"]}),
            ),
            canned_json(
                StatusCode::OK,
                json!({"id": "e1", "etag": "\"moved\"", "recurrence": ["RRULE:FREQ=WEEKLY", "EXRULE:FREQ=DAILY"]}),
            ),
        ]);
        let error = update(
            client,
            EventId(join_event_id("primary", "e1")),
            recurrence_patch(None, Some("other")),
        )
        .await
        .unwrap_err();
        assert_eq!(script.requests().len(), 2, "no PATCH after the refusal");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        let record = error
            .partial_commit()
            .expect("the committed move is reported");
        assert_eq!(record.steps()[0].effect(), Some(StepEffect::Moved));
    }

    /// A zoned end another provider projected in the second pass of a
    /// fall-back hour goes out as that instant with its offset, which Google
    /// reads exactly; the bare wall clock would name the first pass. A wall
    /// clock nobody resolved keeps its own spelling.
    #[test]
    fn an_attached_instant_is_written_with_its_offset() {
        let second_pass = EventTime::zoned_at(
            "2026-10-25T02:15:00".parse().unwrap(),
            "Europe/Oslo",
            "2026-10-25T01:15:00Z".parse().unwrap(),
        );
        let written = google_time(&second_pass, false);
        assert_eq!(
            written.date_time.as_deref(),
            Some("2026-10-25T02:15:00+01:00")
        );
        assert_eq!(written.time_zone.as_deref(), Some("Europe/Oslo"));
        let bare = EventTime::from_observed("2026-10-25T02:15:00", Some("Europe/Oslo".into()));
        assert_eq!(
            google_time(&bare, false).date_time.as_deref(),
            Some("2026-10-25T02:15:00")
        );
    }

    #[test]
    fn original_start_time_names_a_key_on_the_series_clock() {
        let time = |date_time: &str, zone: Option<&str>| GoogleEventTime {
            date: None,
            date_time: Some(date_time.into()),
            time_zone: zone.map(Into::into),
        };
        let id = |time| recurrence_id(time).map(|key| key.to_string());
        // An instant goes onto its zone's clock, whatever offset spelled it.
        assert_eq!(
            id(time("2026-06-02T10:00:00Z", Some("Europe/Oslo"))).as_deref(),
            Some("2026-06-02T12:00:00")
        );
        // An offset-less wall clock is the key as written.
        assert_eq!(
            id(time("2026-06-02T12:00:00", Some("Europe/Oslo"))).as_deref(),
            Some("2026-06-02T12:00:00")
        );
        assert_eq!(
            id(time("2026-06-02T12:00:00.5", Some("Europe/Oslo"))).as_deref(),
            Some("2026-06-02T12:00:00.5")
        );
        assert_eq!(
            id(time("2026-06-02T12:00:00", Some("Not/AZone"))).as_deref(),
            Some("2026-06-02T12:00:00")
        );
        // Neither zone nor offset: no evidence of the series clock.
        assert_eq!(id(time("2026-06-02T12:00:00", None)), None);
        // No zone: the value's own offset is the clock.
        assert_eq!(
            id(time("2026-06-02T12:00:00+02:00", None)).as_deref(),
            Some("2026-06-02T12:00:00")
        );
        // An instant under a zone nobody can resolve, and the second pass of
        // a fall-back hour, have no key.
        assert_eq!(id(time("2026-06-02T10:00:00Z", Some("Not/AZone"))), None);
        assert_eq!(id(time("2026-10-25T01:30:00Z", Some("Europe/Oslo"))), None);
        assert_eq!(
            id(GoogleEventTime {
                date: Some("2026-06-02".into()),
                date_time: None,
                time_zone: None,
            })
            .as_deref(),
            Some("2026-06-02")
        );
    }

    #[tokio::test]
    async fn caller_rsvp_etag_is_not_replaced_by_the_preflight_read() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"new\"", "attendees": [{"email": "self@example.test", "self": true, "responseStatus": "needsAction"}]
                }),
            ),
            canned_json(
                StatusCode::PRECONDITION_FAILED,
                json!({"error": {"code": 412, "message": "stale"}}),
            ),
        ]);
        let error = rsvp_if_version(
            client,
            "self@example.test".into(),
            EventId(join_event_id("primary", "e1")),
            RsvpStatus::Accepted,
            Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::GoogleCalendar,
                bifrost_types::ObjectType::CalendarEvent,
                "\"old\"",
            )),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert!(!requests[0].headers.contains_key("If-Match"));
        assert_eq!(requests[1].headers.get("If-Match").unwrap(), "\"old\"");
    }

    #[tokio::test]
    async fn caller_event_versions_are_refused_before_io() {
        let (client, script) = scripted_client(Vec::new());
        let error = update(
            client,
            EventId("calendar::one".into()),
            EventPatch {
                expected_version: Some(bifrost_types::ServerVersion::HistoryAt(1)),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert!(script.requests().is_empty());
    }

    #[tokio::test]
    async fn events_in_range_requests_and_surfaces_cancelled_instances() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({
                "items": [{
                    "id": "cancelled-instance",
                    "status": "cancelled",
                    "originalStartTime": {"dateTime": "2026-06-02T12:00:00Z"}
                }]
            }),
        )]);
        let range = EventRange {
            calendar_id: CalendarId("primary".to_string()),
            start: bifrost_types::EventTime::from_observed(
                "2026-06-01T00:00:00Z".to_string(),
                None,
            ),
            end: bifrost_types::EventTime::from_observed("2026-06-03T00:00:00Z".to_string(), None),
            viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
            limit: None,
            page_cursor: None,
        };

        let page = events_in_range(client, test_owner(), range)
            .await
            .expect("range loads");

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].status, EventStatus::Cancelled);
        assert!(
            !page.items[0].is_all_day(),
            "a dateTime tombstone is a timed instance",
        );
        assert!(script.requests()[0].url.query().is_some_and(|query| {
            query.contains("singleEvents=true") && query.contains("showDeleted=true")
        }));
    }

    /// A cancelled instance of an ALL-DAY recurrence carries no `start`
    /// and only `originalStartTime.date`. Reading all-day-ness off
    /// `event.start` alone left `is_all_day: false` beside date-valued
    /// start and end fields, which the shared surface reads as a timed
    /// event at midnight.
    #[tokio::test]
    async fn a_cancelled_all_day_instance_stays_all_day() {
        let (client, _script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({
                "items": [{
                    "id": "cancelled-all-day",
                    "status": "cancelled",
                    "originalStartTime": {"date": "2026-06-02"}
                }]
            }),
        )]);
        let range = EventRange {
            calendar_id: CalendarId("primary".to_string()),
            start: bifrost_types::EventTime::from_observed(
                "2026-06-01T00:00:00Z".to_string(),
                None,
            ),
            end: bifrost_types::EventTime::from_observed("2026-06-03T00:00:00Z".to_string(), None),
            viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
            limit: None,
            page_cursor: None,
        };

        let page = events_in_range(client, test_owner(), range)
            .await
            .expect("range loads");

        let event = &page.items[0];
        assert_eq!(event.status, EventStatus::Cancelled);
        assert_eq!(event.start.value(), "2026-06-02");
        assert_eq!(event.end.as_ref().map(EventTime::value), Some("2026-06-02"));
        assert!(
            event.is_all_day(),
            "a date-valued tombstone must project as an all-day instance",
        );
    }

    fn primary_range() -> EventRange {
        EventRange {
            calendar_id: CalendarId("primary".to_string()),
            start: EventTime::from_observed("2026-06-01T00:00:00Z".to_string(), None),
            end: EventTime::from_observed("2026-06-03T00:00:00Z".to_string(), None),
            viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
            limit: None,
            page_cursor: None,
        }
    }

    #[tokio::test]
    async fn range_cursor_continues_only_the_walk_that_minted_it() {
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"nextPageToken": "token:+&"})),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let mut range = primary_range();
        range.page_cursor = events_in_range(Arc::clone(&client), test_owner(), range.clone())
            .await
            .unwrap()
            .next_cursor;
        assert!(range.page_cursor.is_some());

        let mut other_calendar = range.clone();
        other_calendar.calendar_id = CalendarId("another:calendar".into());
        let mut other_start = range.clone();
        other_start.start = EventTime::from_observed("2026-06-01T00:00:00.001Z", None);
        let mut other_end = range.clone();
        other_end.end = EventTime::from_observed("2026-06-02T23:59:59.999Z", None);
        let mut other_zone = range.clone();
        other_zone.viewer_zone =
            bifrost_types::calendar::ViewerZone::new("Africa/Abidjan").unwrap();
        let mut retired = range.clone();
        retired.page_cursor = Some(
            format!(
                "google-page-1:{}:token",
                AccountOperation::EventsInRange.ledger_tag()
            )
            .into_bytes()
            .into(),
        );
        for (owner, other) in [
            (test_owner(), other_calendar),
            (test_owner(), other_start),
            (test_owner(), other_end),
            (test_owner(), other_zone),
            (test_owner(), retired),
            // The same walk, presented to another account.
            (PageOwner::for_test("other-owner"), range.clone()),
        ] {
            let error = events_in_range(Arc::clone(&client), owner, other)
                .await
                .unwrap_err();
            assert_eq!(error.operation(), Some(AccountOperation::EventsInRange));
            assert_eq!(error.protocol(), Some(Protocol::GoogleCalendar));
            assert!(error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                    field: Some("page_cursor"),
                    ..
                })
            )));
            assert_eq!(script.requests().len(), 1);
        }

        range.limit = Some(3);
        range.start = EventTime::from_observed("2026-06-01T01:00:00+01:00", None);
        let page = events_in_range(client, test_owner(), range).await.unwrap();
        assert!(page.next_cursor.is_none());
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[1]
                .url
                .query_pairs()
                .any(|(key, value)| { key == "pageToken" && value == "token:+&" })
        );
        assert!(
            requests[1]
                .url
                .query_pairs()
                .any(|(key, value)| { key == "maxResults" && value == "3" })
        );
    }

    /// A cancelled STANDALONE event is the shape `showDeleted=true` returns
    /// for an ordinary deletion: an id, `status: "cancelled"`, and no times
    /// whatsoever - not even `originalStartTime`, which only a cancelled
    /// INSTANCE of a recurrence carries. It is a tombstone, not a malformed
    /// event, so it must cross the surface carrying its id and its cancelled
    /// status rather than being refused.
    #[test]
    fn a_cancelled_standalone_stub_projects_as_a_tombstone() {
        let event = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("deleted-standalone".to_string()),
                status: Some("cancelled".to_string()),
                ..GoogleEvent::default()
            },
            AccountOperation::EventsInRange,
        )
        .expect("a cancelled stub is a deletion notice, not a projection failure");

        assert_eq!(event.id.0, join_event_id("primary", "deleted-standalone"));
        assert_eq!(event.status, EventStatus::Cancelled);
        assert_eq!(event.start.value(), "");
        assert_eq!(event.end, None);
        assert!(
            !event.is_all_day(),
            "a stub with no times says nothing about all-day-ness",
        );
    }

    /// `endTimeUnspecified: true` means Google's `end` is a placeholder, so
    /// it projects as no end rather than the fabricated value. Fails if the
    /// `end_time_unspecified` arm of the `end` match is removed.
    #[test]
    fn an_unspecified_end_does_not_project_the_placeholder() {
        let event = event_from_google(
            "primary".to_string(),
            serde_json::from_value(json!({
                "id": "open-ended",
                "status": "confirmed",
                "start": {"dateTime": "2026-06-02T12:00:00Z", "timeZone": "UTC"},
                "end": {"dateTime": "2026-06-02T12:00:00Z", "timeZone": "UTC"},
                "endTimeUnspecified": true
            }))
            .expect("fixture deserializes"),
            AccountOperation::EventGet,
        )
        .expect("an unspecified end is a valid event");

        assert_eq!(event.start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(event.end, None);
        assert!(!event.is_all_day());
    }

    /// The flag also wins over a missing `end`: a live event whose end is
    /// unspecified is not a contract break, so it must not hit the
    /// missing-end refusal. Fails if the arm is moved below the
    /// `None => Err` arm or the flag stops being deserialized.
    #[test]
    fn an_unspecified_end_with_no_end_object_is_not_refused() {
        let event = event_from_google(
            "primary".to_string(),
            serde_json::from_value(json!({
                "id": "open-ended-bare",
                "status": "confirmed",
                "start": {"date": "2026-06-02"},
                "endTimeUnspecified": true
            }))
            .expect("fixture deserializes"),
            AccountOperation::EventGet,
        )
        .expect("no end plus endTimeUnspecified is valid");

        assert_eq!(event.end, None);
        assert!(event.is_all_day());
    }

    /// `endTimeUnspecified: false` (or absent) leaves a real end alone, so
    /// the fix cannot swallow ordinary ends. Fails if the arm matches on
    /// anything but `Some(true)`.
    #[test]
    fn a_specified_end_is_still_projected() {
        let event = event_from_google(
            "primary".to_string(),
            serde_json::from_value(json!({
                "id": "closed",
                "status": "confirmed",
                "start": {"dateTime": "2026-06-02T12:00:00Z"},
                "end": {"dateTime": "2026-06-02T13:00:00Z"},
                "endTimeUnspecified": false
            }))
            .expect("fixture deserializes"),
            AccountOperation::EventGet,
        )
        .expect("valid event");

        assert_eq!(event.end.expect("end").value(), "2026-06-02T13:00:00Z");
    }

    /// The tolerance is gated on the cancelled status, not on the mere
    /// absence of a start: a live event the provider sent without times is
    /// a contract break and stays an error.
    #[test]
    fn a_live_event_missing_start_is_still_refused() {
        let error = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("live".to_string()),
                status: Some("confirmed".to_string()),
                original_start_time: Some(timed("2026-06-02T12:00:00Z")),
                ..GoogleEvent::default()
            },
            AccountOperation::EventsInRange,
        )
        .expect_err("a confirmed event with no start is malformed");

        assert_eq!(error.operation(), Some(AccountOperation::EventsInRange));
    }

    /// One unprojectable item used to fail the ENTIRE page, because the
    /// projection collected through `Result`. A deleted standalone event
    /// is reachable on this exact path (`showDeleted=true`), so a single
    /// ordinary deletion could take a whole range page with it.
    #[tokio::test]
    async fn a_deleted_standalone_event_does_not_poison_the_range_page() {
        let (client, _script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({
                "items": [
                    {
                        "id": "deleted-standalone",
                        "status": "cancelled",
                        "etag": "\"tomb\""
                    },
                    {
                        "id": "live",
                        "status": "confirmed",
                        "summary": "Planning",
                        "start": {"dateTime": "2026-06-02T12:00:00Z"},
                        "end": {"dateTime": "2026-06-02T13:00:00Z"}
                    }
                ]
            }),
        )]);

        let page = events_in_range(client, test_owner(), primary_range())
            .await
            .expect("a deletion must not fail the page");

        assert_eq!(
            page.items
                .iter()
                .map(|event| event.native_id.as_str())
                .collect::<Vec<_>>(),
            [
                join_event_id("primary", "deleted-standalone"),
                join_event_id("primary", "live")
            ]
        );
        assert_eq!(page.items[0].status, EventStatus::Cancelled);
        assert!(
            page.failed_ids.is_empty(),
            "a tombstone is not a failure to report",
        );
    }

    /// The boundary, pinned in one page: a cancelled instance and a
    /// cancelled standalone stub are tolerated as tombstones, a malformed
    /// LIVE event is still a failure - but a per-item one, named on
    /// `failed_ids` and absent from `items`, rather than one that destroys
    /// every neighbour Google already returned.
    #[tokio::test]
    async fn a_malformed_live_event_rides_failed_ids_without_failing_the_page() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "items": [
                        {"id": "broken", "status": "confirmed", "summary": "No times"},
                        {
                            "id": "cancelled-instance",
                            "status": "cancelled",
                            "originalStartTime": {"dateTime": "2026-06-02T12:00:00Z"}
                        },
                        {"id": "bare-tombstone", "status": "cancelled"},
                        {
                            "id": "live",
                            "start": {"dateTime": "2026-06-02T14:00:00Z"},
                            "end": {"dateTime": "2026-06-02T15:00:00Z"}
                        }
                    ],
                    "nextPageToken": "page-2"
                }),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);

        let mut range = primary_range();
        let page = events_in_range(Arc::clone(&client), test_owner(), range.clone())
            .await
            .expect("one bad item must not fail the page");

        assert_eq!(
            page.items
                .iter()
                .map(|event| event.native_id.as_str())
                .collect::<Vec<_>>(),
            [
                join_event_id("primary", "cancelled-instance"),
                join_event_id("primary", "bare-tombstone"),
                join_event_id("primary", "live")
            ]
        );
        // The cancelled instance keeps projecting off `originalStartTime`
        // for both bounds, which is what makes the stub case a widening
        // rather than a replacement.
        assert_eq!(page.items[0].start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(
            page.items[0].end.as_ref().map(EventTime::value),
            Some("2026-06-02T12:00:00Z")
        );
        assert_eq!(page.failed_ids, vec![join_event_id("primary", "broken")]);
        range.page_cursor = page.next_cursor;
        assert!(range.page_cursor.is_some());
        events_in_range(client, test_owner(), range)
            .await
            .expect("range continues past the bad item");
        assert!(
            script.requests()[1]
                .url
                .query_pairs()
                .any(|(key, value)| { key == "pageToken" && value == "page-2" })
        );
    }

    /// Cross-calendar search assembles its own aggregate `Page`, so the
    /// per-calendar `failed_ids` have to be carried across the join. A
    /// literal `Vec::new()` there would reinstate the silent drop one layer
    /// above the fix.
    #[tokio::test]
    async fn cross_calendar_search_carries_per_calendar_failed_ids() {
        let (client, _script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "primary"}, {"id": "work"}]}),
            ),
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "broken-a", "summary": "No times"}]}),
            ),
            canned_json(
                StatusCode::OK,
                json!({
                    "items": [
                        {"id": "broken-b", "summary": "No times"},
                        {
                            "id": "good",
                            "start": {"dateTime": "2026-06-02T12:00:00Z"},
                            "end": {"dateTime": "2026-06-02T13:00:00Z"}
                        }
                    ]
                }),
            ),
        ]);

        let page = search(
            client,
            test_owner(),
            EventSearchRequest {
                calendar_id: None,
                query: "planning".to_string(),
                limit: None,
                page_cursor: None,
                include_cancelled: false,
            },
        )
        .await
        .expect("a bad item in one calendar must not fail the whole search");

        assert_eq!(
            page.items
                .iter()
                .map(|event| event.native_id.as_str())
                .collect::<Vec<_>>(),
            [join_event_id("work", "good")]
        );
        assert_eq!(
            page.failed_ids,
            vec![
                join_event_id("primary", "broken-a"),
                join_event_id("work", "broken-b")
            ]
        );
    }

    #[tokio::test]
    async fn search_omits_show_deleted_by_default() {
        let (client, script) =
            scripted_client(vec![canned_json(StatusCode::OK, json!({"items": []}))]);
        let mut request = EventSearchRequest::new("planning");
        request.calendar_id = Some(CalendarId("primary".to_string()));

        search(client, test_owner(), request)
            .await
            .expect("search loads");

        assert!(
            script.requests()[0]
                .url
                .query()
                .is_some_and(|query| !query.contains("showDeleted")),
            "a default search must not ask for tombstones",
        );
    }

    #[tokio::test]
    async fn search_sends_show_deleted_when_include_cancelled() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({
                "items": [{"id": "gone", "status": "cancelled"}]
            }),
        )]);
        let mut request = EventSearchRequest::new("planning");
        request.calendar_id = Some(CalendarId("primary".to_string()));
        request.include_cancelled = true;

        let page = search(client, test_owner(), request)
            .await
            .expect("search loads");

        assert!(
            script.requests()[0]
                .url
                .query()
                .is_some_and(|query| query.contains("showDeleted=true")),
        );
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].status, EventStatus::Cancelled);
        assert!(page.failed_ids.is_empty());
    }

    #[tokio::test]
    async fn cross_calendar_search_sends_show_deleted_to_every_calendar() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "primary"}, {"id": "work"}]}),
            ),
            canned_json(StatusCode::OK, json!({"items": []})),
            canned_json(StatusCode::OK, json!({"items": []})),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.include_cancelled = true;

        search(client, test_owner(), request)
            .await
            .expect("search loads");

        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        for request in &requests[1..] {
            assert!(
                request
                    .url
                    .query()
                    .is_some_and(|query| query.contains("showDeleted=true")),
            );
        }
    }

    /// A search cursor answers only the account that minted it, in both
    /// modes, and is refused before the calendar enumeration or any search
    /// request goes out under the receiving account's token.
    #[tokio::test]
    async fn search_cursors_are_refused_by_another_account_before_io() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({"items": [{"id": "primary"}, {"id": "work"}]}),
        )]);
        let other = PageOwner::for_test("other-owner");
        for calendar_id in [Some(CalendarId("primary".to_string())), None] {
            let mut request = EventSearchRequest::new("planning");
            request.calendar_id = calendar_id;
            request.page_cursor = Some(search_cursor(&request, "work", "token"));
            let error = search(Arc::clone(&client), other.clone(), request)
                .await
                .expect_err("foreign cursor");
            assert_eq!(error.operation(), Some(AccountOperation::EventSearch));
            assert!(error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                    field: Some("page_cursor"),
                    ..
                })
            )));
        }
        assert!(script.requests().is_empty());
    }

    /// A cursor minted by this account for one search, in either mode.
    fn search_cursor(
        request: &EventSearchRequest,
        calendar_id: &str,
        token: &str,
    ) -> bifrost_types::PageCursor {
        let criteria = event_search_criteria(request);
        if request.calendar_id.is_some() {
            super::super::page_cursor::encode(
                &test_owner(),
                AccountOperation::EventSearch,
                &criteria,
                token,
            )
        } else {
            cross_cursor(&test_owner(), &criteria, calendar_id, token)
        }
    }

    /// A search cursor continues only the walk that minted it: another
    /// query, the other mode, another calendar or a flipped
    /// `include_cancelled` is a restart signal raised before the calendar
    /// enumeration or any search request, so a cross-calendar position never
    /// reaches Google as a `pageToken` and a single-calendar token is never
    /// parsed as a position. The page size is not part of the walk. A
    /// malformed cross-calendar position is refused before I/O too.
    #[tokio::test]
    async fn search_cursors_are_bound_to_their_walk_before_io() {
        let (client, script) = scripted_client(Vec::new());
        let primary = Some(CalendarId("primary".to_string()));
        let request = |query: &str, calendar_id: Option<CalendarId>, cancelled: bool| {
            let mut request = EventSearchRequest::new(query);
            request.calendar_id = calendar_id;
            request.include_cancelled = cancelled;
            request
        };
        let walks = [
            request("planning", primary.clone(), false),
            request("planning", None, false),
            request("planning", Some(CalendarId("work".to_string())), false),
            request("planning 2", primary.clone(), false),
            request("planning", primary.clone(), true),
            request("planning", None, true),
            request("planning 2", None, false),
        ];
        for (m, minted) in walks.iter().enumerate() {
            let cursor = search_cursor(minted, "work", "token");
            for (u, used) in walks.iter().enumerate() {
                if m == u {
                    continue;
                }
                let mut used = used.clone();
                used.page_cursor = Some(cursor.clone());
                let error = search(Arc::clone(&client), test_owner(), used)
                    .await
                    .expect_err("another walk");
                assert!(error.chain().iter().any(|cause| matches!(
                    cause,
                    Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                        field: Some("page_cursor"),
                        ..
                    })
                )));
            }
        }
        let mut cross = request("planning", None, false);
        cross.page_cursor = Some(super::super::page_cursor::encode(
            &test_owner(),
            AccountOperation::EventSearch,
            &event_search_criteria(&cross),
            "not-a-position",
        ));
        search(Arc::clone(&client), test_owner(), cross)
            .await
            .expect_err("malformed position");
        assert!(script.requests().is_empty());

        // The same walk at another page size resumes.
        let (client, script) =
            scripted_client(vec![canned_json(StatusCode::OK, json!({"items": []}))]);
        let mut resumed = walks[0].clone();
        resumed.page_cursor = Some(search_cursor(&walks[0], "work", "token"));
        resumed.limit = Some(7);
        search(client, test_owner(), resumed)
            .await
            .expect("same walk resumes");
        assert!(
            script.requests()[0]
                .url
                .query()
                .is_some_and(|query| query.contains("pageToken=token"))
        );
    }

    #[test]
    fn event_status_absent_is_confirmed_and_unrecognized_is_unknown() {
        assert_eq!(event_status(None), EventStatus::Confirmed);
        assert_eq!(event_status(Some("confirmed")), EventStatus::Confirmed);
        assert_eq!(event_status(Some("cancelled")), EventStatus::Cancelled);
        assert_eq!(event_status(Some("x-weird")), EventStatus::Unknown);
    }

    #[test]
    fn cross_calendar_search_cursor_round_trips_calendar_and_token() {
        let calendars = vec!["primary".to_string(), "work".to_string()];
        let (index, resume) =
            resolve_cross_calendar_position(cross_position("work", "next-token"), &calendars)
                .expect("cursor");

        assert_eq!(index, 1);
        let resume = resume.expect("a token follow");
        assert_eq!(resume.page_token.as_deref(), Some("next-token"));
        assert_eq!(resume.max_results, 250);
    }

    #[test]
    fn cross_calendar_search_cursor_can_resume_at_calendar_boundary() {
        let calendars = vec!["primary".to_string(), "work".to_string()];
        let (index, resume) =
            resolve_cross_calendar_position(cross_position("work", ""), &calendars)
                .expect("cursor");

        assert_eq!(index, 1);
        assert_eq!(resume, None);
    }

    /// Positions that no call could have minted are refused before I/O.
    #[test]
    fn cross_calendar_positions_are_checked_per_state() {
        for position in [
            r#"{"at":"follow-2","calendar_id":"a","page_token":"","max_results":5}"#,
            r#"{"at":"follow-2","calendar_id":"a","page_token":"t","max_results":0}"#,
            r#"{"at":"follow-2","calendar_id":"a","page_token":"t","max_results":2501}"#,
            r#"{"at":"replay-2","calendar_id":"a","page_token":"","max_results":5,"skip":0,"prefix":"0123456789abcdef"}"#,
            r#"{"at":"replay-2","calendar_id":"a","page_token":"","max_results":5,"skip":1,"prefix":"xyz"}"#,
            r#"{"at":"replay-2","calendar_id":"a","max_results":5,"skip":1,"prefix":"0123456789abcdef"}"#,
        ] {
            assert!(CrossPosition::parse(Some(position)).is_err(), "{position}");
        }
        assert!(
            CrossPosition::parse(Some(
                r#"{"at":"replay-2","calendar_id":"a","page_token":"","max_results":5,"skip":1,"prefix":"0123456789abcdef"}"#
            ))
            .is_ok()
        );
    }

    fn test_owner() -> PageOwner {
        PageOwner::for_test("test-owner")
    }

    /// The position a cross-calendar cursor carries, through the real codec:
    /// a token follow at size 250, or the calendar's start for an empty token.
    fn cross_position(calendar_id: &str, token: &str) -> Option<CrossPosition> {
        let cursor = cross_cursor(&test_owner(), "walk", calendar_id, token);
        let position = super::super::page_cursor::decode(
            Some(&cursor),
            &test_owner(),
            AccountOperation::EventSearch,
            "walk",
        )
        .expect("own cursor");
        CrossPosition::parse(position.as_deref()).expect("own position")
    }

    fn cross_cursor(
        owner: &PageOwner,
        criteria: &str,
        calendar_id: &str,
        token: &str,
    ) -> bifrost_types::PageCursor {
        let calendar_id = calendar_id.to_string();
        let position = if token.is_empty() {
            CrossPosition::Start { calendar_id }
        } else {
            CrossPosition::Follow {
                calendar_id,
                page_token: token.to_string(),
                max_results: 250,
            }
        };
        position.encode(owner, criteria)
    }

    fn timed_event(id: &str) -> serde_json::Value {
        json!({
            "id": id,
            "start": {"dateTime": "2026-06-02T12:00:00Z"},
            "end": {"dateTime": "2026-06-02T13:00:00Z"}
        })
    }

    fn query_value(
        request: &bifrost_net::test_support::RequestSnapshot,
        name: &str,
    ) -> Option<String> {
        request
            .url
            .query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.into_owned())
    }

    fn native_ids(page: &Page<CalendarEvent>) -> Vec<String> {
        page.items
            .iter()
            .map(|event| event.native_id.clone())
            .collect()
    }

    /// A token is resumed at the `maxResults` of the request that issued it,
    /// not at the room the resuming call has: a calendar entered with 6 rows
    /// of room keeps size 6 when a call with room for 10 follows its token.
    #[tokio::test]
    async fn cross_calendar_search_follows_a_token_at_its_issuing_size() {
        let list = json!({"items": [{"id": "a", "primary": true}, {"id": "b"}]});
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, list.clone()),
            canned_json(
                StatusCode::OK,
                json!({"items": [timed_event("a1"), timed_event("a2"), timed_event("a3"), timed_event("a4")]}),
            ),
            canned_json(
                StatusCode::OK,
                json!({"items": [timed_event("b1")], "nextPageToken": "b-next"}),
            ),
            canned_json(StatusCode::OK, list),
            canned_json(StatusCode::OK, json!({"items": [timed_event("b2")]})),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.limit = Some(10);
        let page = search(Arc::clone(&client), test_owner(), request.clone())
            .await
            .expect("first page");
        assert_eq!(page.items.len(), 5);
        request.page_cursor = page.next_cursor;
        let page = search(client, test_owner(), request)
            .await
            .expect("second page");
        assert_eq!(native_ids(&page), [join_event_id("b", "b2")]);
        assert_eq!(page.next_cursor, None);

        let requests = script.requests();
        assert_eq!(
            query_value(&requests[2], "maxResults").as_deref(),
            Some("6")
        );
        assert_eq!(
            query_value(&requests[4], "maxResults").as_deref(),
            Some("6")
        );
        assert_eq!(
            query_value(&requests[4], "pageToken").as_deref(),
            Some("b-next")
        );
    }

    /// A page holding more rows than the call has room for is resumed inside
    /// that page, by replaying its request, instead of dropping its tail; the
    /// replay's consumed prefix must still be the rows already returned.
    #[tokio::test]
    async fn cross_calendar_search_resumes_inside_a_page_and_checks_the_replay() {
        let list = json!({"items": [{"id": "a"}]});
        let first = json!({
            "items": [timed_event("a1"), timed_event("a2"), timed_event("a3")],
            "nextPageToken": "a-next"
        });
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, list.clone()),
            canned_json(StatusCode::OK, first.clone()),
            canned_json(StatusCode::OK, list.clone()),
            canned_json(StatusCode::OK, first),
            canned_json(StatusCode::OK, list),
            canned_json(
                StatusCode::OK,
                json!({"items": [timed_event("a0"), timed_event("a2"), timed_event("a3")]}),
            ),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.limit = Some(2);
        let page = search(Arc::clone(&client), test_owner(), request.clone())
            .await
            .expect("first page");
        assert_eq!(
            native_ids(&page),
            [join_event_id("a", "a1"), join_event_id("a", "a2")]
        );
        let replay = page.next_cursor;

        let mut resumed = request.clone();
        resumed.page_cursor = replay.clone();
        let page = search(Arc::clone(&client), test_owner(), resumed)
            .await
            .expect("resumed inside the page");
        assert_eq!(native_ids(&page), [join_event_id("a", "a3")]);
        assert!(
            page.next_cursor.is_some(),
            "the page's token is followed next"
        );

        // The same replay against a page whose consumed rows changed.
        let mut resumed = request;
        resumed.page_cursor = replay;
        let error = search(client, test_owner(), resumed)
            .await
            .expect_err("a changed prefix is a conflict");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );

        let requests = script.requests();
        for replayed in [&requests[3], &requests[5]] {
            assert_eq!(query_value(replayed, "maxResults").as_deref(), Some("2"));
            assert_eq!(query_value(replayed, "pageToken"), None);
        }
    }

    /// The walk order is the primary calendar, then ids, whatever order
    /// Google lists them in, so a reorder between pages neither skips nor
    /// repeats a calendar.
    #[tokio::test]
    async fn cross_calendar_search_survives_a_reordered_calendar_list() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "c"}, {"id": "b"}, {"id": "z", "primary": true}]}),
            ),
            canned_json(StatusCode::OK, json!({"items": [timed_event("z1")]})),
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "z", "primary": true}, {"id": "b"}, {"id": "c"}]}),
            ),
            canned_json(StatusCode::OK, json!({"items": [timed_event("b1")]})),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.limit = Some(1);
        let page = search(Arc::clone(&client), test_owner(), request.clone())
            .await
            .expect("first page");
        assert_eq!(native_ids(&page), [join_event_id("z", "z1")]);
        request.page_cursor = page.next_cursor;
        let page = search(client, test_owner(), request)
            .await
            .expect("second page");
        assert_eq!(native_ids(&page), [join_event_id("b", "b1")]);
        let requests = script.requests();
        assert!(requests[3].url.path().contains("/calendars/b/"));
    }

    /// An empty next token ends the calendar rather than minting a position
    /// the next call would refuse; a replayed row that failed to project and
    /// now projects is a changed page.
    #[tokio::test]
    async fn cross_calendar_search_reads_an_empty_token_and_a_recovered_row() {
        let list = json!({"items": [{"id": "a"}, {"id": "b"}]});
        let broken = json!({
            "items": [{"id": "a0", "summary": "No times"}, timed_event("a1"), timed_event("a2")],
            "nextPageToken": ""
        });
        let (client, _script) = scripted_client(vec![
            canned_json(StatusCode::OK, list.clone()),
            canned_json(StatusCode::OK, broken),
            canned_json(StatusCode::OK, list.clone()),
            canned_json(
                StatusCode::OK,
                json!({"items": [timed_event("a0"), timed_event("a1"), timed_event("a2")]}),
            ),
            canned_json(StatusCode::OK, list),
            canned_json(
                StatusCode::OK,
                json!({"items": [timed_event("a1")], "nextPageToken": ""}),
            ),
            canned_json(StatusCode::OK, json!({"items": [timed_event("b1")]})),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.limit = Some(1);
        let page = search(Arc::clone(&client), test_owner(), request.clone())
            .await
            .expect("first page");
        assert_eq!(native_ids(&page), [join_event_id("a", "a1")]);
        assert_eq!(page.failed_ids, [join_event_id("a", "a0")]);
        let mut resumed = request.clone();
        resumed.page_cursor = page.next_cursor;
        let error = search(Arc::clone(&client), test_owner(), resumed)
            .await
            .expect_err("a recovered row changes the replayed prefix");
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );

        request.limit = Some(5);
        let page = search(client, test_owner(), request)
            .await
            .expect("an empty token ends the calendar");
        assert_eq!(
            native_ids(&page),
            [join_event_id("a", "a1"), join_event_id("b", "b1")]
        );
        assert_eq!(page.next_cursor, None);
    }

    /// A token returned unchanged would mint a cursor that never advances.
    #[tokio::test]
    async fn cross_calendar_search_refuses_a_repeated_token() {
        let (client, _script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"items": [{"id": "a"}]})),
            canned_json(
                StatusCode::OK,
                json!({"items": [], "nextPageToken": "same"}),
            ),
        ]);
        let mut request = EventSearchRequest::new("planning");
        request.page_cursor = Some(cross_cursor(
            &test_owner(),
            &event_search_criteria(&request),
            "a",
            "same",
        ));
        search(client, test_owner(), request)
            .await
            .expect_err("a repeated token is refused");
    }

    /// A zero limit is the empty terminal page in both search modes, with no
    /// request; the range read, a coverage read, refuses it instead.
    #[tokio::test]
    async fn a_zero_limit_ends_a_search_and_refuses_a_range() {
        let (client, script) = scripted_client(Vec::new());
        for calendar_id in [None, Some(CalendarId("primary".to_string()))] {
            let mut request = EventSearchRequest::new("planning");
            request.calendar_id = calendar_id;
            request.limit = Some(0);
            let page = search(Arc::clone(&client), test_owner(), request)
                .await
                .expect("zero limit");
            assert!(page.items.is_empty());
            assert_eq!(page.next_cursor, None);
        }
        let mut range = EventRange::new(
            CalendarId("primary".into()),
            EventTime::from_observed("2026-09-29T10:00:00Z", None),
            EventTime::from_observed("2026-09-30T10:00:00Z", None),
            bifrost_types::calendar::ViewerZone::utc(),
        );
        range.limit = Some(0);
        let error = events_in_range(client, test_owner(), range)
            .await
            .expect_err("a zero-limit range read is refused");
        assert!(matches!(error.recovery(), RecoveryClass::ClientBug));
        assert!(script.requests().is_empty());
    }

    #[tokio::test]
    async fn calendars_list_walks_every_page_and_encodes_page_tokens() {
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({
                    "items": [{"id": "first", "summary": "First"}],
                    "nextPageToken": "next+page&owner=me"
                }),
            ),
            canned_json(
                StatusCode::OK,
                json!({"items": [{"id": "second", "summary": "Second"}]}),
            ),
        ]);

        let calendars = calendars_list(client).await.expect("all pages load");

        assert_eq!(
            calendars
                .iter()
                .map(|calendar| calendar.id.0.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[0]
                .url
                .as_str()
                .ends_with("calendarList?maxResults=250")
        );
        assert!(
            requests[1]
                .url
                .as_str()
                .ends_with("calendarList?maxResults=250&pageToken=next%2Bpage%26owner%3Dme")
        );
    }

    #[tokio::test]
    async fn calendars_list_rejects_a_repeated_page_token() {
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"nextPageToken": "stalled"})),
            canned_json(StatusCode::OK, json!({"nextPageToken": "stalled"})),
        ]);

        let error = calendars_list(client)
            .await
            .expect_err("repeated token must terminate");

        assert_eq!(error.operation(), Some(AccountOperation::CalendarsList));
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Protocol(ProtocolErrorKind::ContractViolation)
        ));
        assert_eq!(script.requests().len(), 2);
    }

    /// A server handing out a fresh token every page slips past the
    /// repeated-token guard, so the page budget is the only thing left
    /// stopping an unbounded walk. Observe it firing rather than
    /// asserting the constant exists.
    #[tokio::test]
    async fn calendars_list_stops_at_the_page_budget() {
        let steps = (0..MAX_CALENDAR_LIST_PAGES)
            .map(|page| canned_json(StatusCode::OK, json!({"nextPageToken": format!("p{page}")})))
            .collect();
        let (client, script) = scripted_client(steps);

        let error = calendars_list(client)
            .await
            .expect_err("the page budget must terminate the walk");

        // The budget is this crate's own limit (an honestly huge calendar
        // list looks the same), so it is `Internal(LimitExceeded)`, not the
        // provider contract violation the repeated-token arm above is.
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Internal(bifrost_types::InternalErrorKind::LimitExceeded)
        );
        assert_eq!(script.requests().len(), MAX_CALENDAR_LIST_PAGES);
    }

    #[tokio::test]
    async fn event_update_uses_the_native_id_returned_by_the_move() {
        for with_edit in [false, true] {
            let mut steps = vec![canned_json(StatusCode::OK, json!({"id": "renamed"}))];
            if with_edit {
                steps.push(canned_json(StatusCode::OK, json!({})));
            }
            let (client, script) = scripted_client(steps);
            let updated = update(
                client,
                EventId(join_event_id("source", "original")),
                EventPatch {
                    calendar_id: Some(CalendarId("destination".into())),
                    title: with_edit.then(|| Some("New title".into())),
                    ..Default::default()
                },
            )
            .await
            .expect("event updated");
            assert_eq!(
                updated.id(),
                Some(&EventId(join_event_id("destination", "renamed")))
            );
            let requests = script.requests();
            assert_eq!(requests.len(), if with_edit { 2 } else { 1 });
            if with_edit {
                assert_eq!(requests[1].method, reqwest::Method::PATCH);
                assert!(
                    requests[1]
                        .url
                        .as_str()
                        .ends_with("/calendars/destination/events/renamed")
                );
            }
        }
    }

    #[tokio::test]
    async fn event_update_acknowledges_an_unidentified_move_without_guessing_a_patch_target() {
        for with_edit in [false, true] {
            let (client, script) =
                scripted_client(vec![canned_json(StatusCode::OK, json!({"id": 42}))]);
            let outcome = update(
                client,
                EventId(join_event_id("source", "original")),
                EventPatch {
                    calendar_id: Some(CalendarId("destination".into())),
                    title: with_edit.then(|| Some("New title".into())),
                    ..Default::default()
                },
            )
            .await;
            if with_edit {
                let error = outcome.expect_err("the field edit could not be sent");
                let record = error.partial_commit().expect("the move committed");
                assert_eq!(record.steps()[0].effect(), Some(StepEffect::Moved));
                assert_eq!(record.steps()[0].replay(), StepReplay::Blocking);
            } else {
                let updated = outcome.expect("the move committed");
                assert!(updated.id().is_none());
                assert_eq!(
                    updated.warnings()[0].kind,
                    bifrost_types::WarningKind::UpdatedWithoutIdentity
                );
            }
            assert_eq!(script.requests().len(), 1);
        }
    }

    #[tokio::test]
    async fn failed_patch_after_move_keeps_its_classification_and_records_the_move() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::HeaderName::from_static("x-goog-request-id"),
            reqwest::header::HeaderValue::from_static("req-77"),
        );
        let denied_body = Bytes::from(
            serde_json::to_vec(&json!({
                "error": {
                    "code": 403,
                    "message": "denied",
                    "errors": [{"reason": "forbidden", "message": "denied"}]
                }
            }))
            .expect("fixture serializes"),
        );
        let denied = || Canned::Response {
            status: StatusCode::FORBIDDEN,
            headers: headers.clone(),
            body: denied_body.clone(),
        };
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"id": "event-1"})),
            denied(),
        ]);
        let (direct_client, direct_script) = scripted_client(vec![denied()]);
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            title: Some(Some("Updated".to_string())),
            ..EventPatch::default()
        };
        let direct_patch = EventPatch {
            title: Some(Some("Updated".to_string())),
            ..EventPatch::default()
        };

        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("destination patch fails");
        let direct_error = update(
            direct_client,
            EventId(join_event_id("destination", "event-1")),
            direct_patch,
        )
        .await
        .expect_err("the same patch fails without a move");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Authorization(bifrost_types::AccessErrorKind::PermissionDenied)
        ));
        assert_eq!(error.kind(), direct_error.kind());
        assert_eq!(error.recovery(), direct_error.recovery());
        assert_eq!(error.message_key(), direct_error.message_key());
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            Cause::Attempt(attempt)
                if attempt.transmission_state == TransmissionState::Acknowledged
        )));

        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Calendar {
                id: (join_event_id("destination", "event-1")).into()
            })
        );
        assert_eq!(error.scope(), direct_error.scope());

        let telemetry = error.telemetry_fields();
        assert_eq!(telemetry.status, Some(403));
        assert_eq!(telemetry.request_id, Some("req-77"));
        // A Calendar failure must not claim Gmail as provider or wire: the
        // user would be sent to grant mail permissions for a calendar fault.
        assert_eq!(telemetry.provider, Some(bifrost_types::Provider::Google));
        assert_eq!(telemetry.protocol, Some(Protocol::GoogleCalendar));
        assert!(telemetry.native_code.is_some());
        assert!(
            !error
                .support_consented()
                .support_text
                .iter()
                .any(|text| text.contains("denied")),
            "decoration must not export provider prose that can echo credentials"
        );
        assert_eq!(
            error.partial_commit().unwrap().steps()[0].effect(),
            Some(StepEffect::Moved)
        );

        assert!(
            error
                .chain()
                .iter()
                .any(|cause| matches!(cause.wire(), Some(WireCause::GoogleCalendar(_))))
        );

        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, reqwest::Method::POST);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert_eq!(direct_script.requests().len(), 1);
    }

    #[tokio::test]
    async fn rate_limit_after_move_continues_at_destination_without_repeating_move() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("42"),
        );
        let rate_limited = Canned::Response {
            status: StatusCode::TOO_MANY_REQUESTS,
            headers,
            body: Bytes::from(
                serde_json::to_vec(&json!({
                    "error": {
                        "code": 429,
                        "message": "rate limited",
                        "errors": [{"reason": "rateLimitExceeded", "message": "slow down"}]
                    }
                }))
                .expect("fixture serializes"),
            ),
        };
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"id": "event-1"})),
            rate_limited,
            canned_json(StatusCode::OK, json!({"id": "event-1"})),
        ]);
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            title: Some(Some("Updated".to_string())),
            ..EventPatch::default()
        };

        let error = update(
            std::sync::Arc::clone(&client),
            EventId("source::event-1".to_string()),
            patch.clone(),
        )
        .await
        .expect_err("destination patch is rate limited");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Server(bifrost_types::ServerErrorKind::RateLimited)
        ));
        let RecoveryClass::Reconcile(advice) = error.recovery() else {
            panic!("the operation protects the committed move");
        };
        assert_eq!(
            advice.guidance.actions,
            [
                bifrost_types::ReconcileAction::CheckTarget,
                bifrost_types::ReconcileAction::ObserveOnly
            ]
        );
        // A delta `Retry-After`, anchored when the 429 arrived.
        assert!(matches!(
            advice.retry_hint,
            Some(bifrost_types::RetryHint::Until(_))
        ));
        assert!(
            matches!(error.leg_recovery(), RecoveryClass::Retry(a) if a.disposition == bifrost_types::RetryDisposition::SameRequest)
        );
        let Some(bifrost_types::ErrorScope::Calendar { id }) = error.scope() else {
            panic!("continuation must name the destination event");
        };
        assert_eq!(id.0, join_event_id("destination", "event-1"));
        // Follow the public continuation with the ORIGINAL patch, including
        // calendar_id. This must send only PATCH, never another events.move.
        let _ = update(client, EventId(id.0.clone()), patch)
            .await
            .expect("destination continuation succeeds");
        let requests = script.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].method, reqwest::Method::POST);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert_eq!(requests[2].method, reqwest::Method::PATCH);
        assert_eq!(requests[1].url, requests[2].url);
        assert_eq!(requests[1].body, requests[2].body);
    }

    #[tokio::test]
    async fn auth_failure_after_move_keeps_auth_recovery_and_public_continuation() {
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, json!({"id": "event-1"})),
            canned_json(
                StatusCode::UNAUTHORIZED,
                json!({"error": {"code": 401, "message": "authentication required"}}),
            ),
            canned_json(
                StatusCode::UNAUTHORIZED,
                json!({"error": {"code": 401, "message": "authentication required"}}),
            ),
        ]);
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            title: Some(Some("Updated".to_string())),
            ..EventPatch::default()
        };
        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("destination patch requires authentication");
        assert!(
            matches!(error.recovery(), RecoveryClass::AuthLost),
            "expected terminal auth recovery, got {:?} for {:?} with {:?}",
            error.recovery(),
            error.kind(),
            error.chain()
        );
        assert!(error.partial_commit().is_some());
        assert_eq!(script.requests().len(), 3);
    }

    /// Patch validation, local and against the source snapshot a partial
    /// time patch is checked on, runs before the move. Doing so keeps a patch that could never
    /// be valid from stranding the event in a new calendar: the cheap
    /// prevention, as opposed to the `TransmissionState` evidence that
    /// covers second-leg failures which genuinely cannot be prevented.
    #[tokio::test]
    async fn an_unexpressible_patch_is_rejected_before_the_move() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({"etag": "\"v1\"", "start": {"dateTime": "2026-06-02T09:00:00Z"}}),
        )]);
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            is_all_day: Some(true),
            ..EventPatch::default()
        };

        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("an all-day flip with no bounds is unexpressible");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        ));
        let requests = script.requests();
        assert_eq!(
            requests.len(),
            1,
            "no move may be issued for a patch that can never be applied"
        );
        assert_eq!(requests[0].method, reqwest::Method::GET);
    }

    #[tokio::test]
    async fn failed_patch_without_a_move_keeps_its_own_classification() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::FORBIDDEN,
            json!({"error": {"code": 403, "message": "denied"}}),
        )]);
        let patch = EventPatch {
            title: Some(Some("Updated".to_string())),
            ..EventPatch::default()
        };

        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("patch fails");

        assert!(
            !matches!(
                error.kind(),
                AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
            ),
            "a patch that was never preceded by a move is not a partial write"
        );
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Calendar {
                id: ("source::event-1".to_string()).into()
            })
        );
        assert_eq!(script.requests().len(), 1);
    }

    #[test]
    fn event_patch_detects_non_move_fields() {
        assert!(!event_patch_has_non_move_fields(&EventPatch {
            calendar_id: Some(CalendarId("work".to_string())),
            ..EventPatch::default()
        }));
        assert!(event_patch_has_non_move_fields(&EventPatch {
            title: Some(Some("Planning".to_string())),
            ..EventPatch::default()
        }));
    }

    #[test]
    fn google_attendee_maps_resource_role() {
        let attendee = attendee_from_google(GoogleAttendee {
            email: Some("room@example.test".to_string()),
            display_name: None,
            response_status: Some("accepted".to_string()),
            optional: Some(false),
            resource: Some(true),
            extra: Map::new(),
        })
        .expect("attendee");

        assert_eq!(attendee.role, AttendeeRole::Resource);
        assert_eq!(attendee.status, RsvpStatus::Accepted);

        let google = google_attendee(
            &EventAttendee {
                address: CalendarAddress::Email("room@example.test".to_string()),
                name: None,
                role: AttendeeRole::Resource,
                status: RsvpStatus::Accepted,
            },
            AccountOperation::EventCreate,
        )
        .expect("accepted is a representable attendee status");
        assert_eq!(google.resource, Some(true));
        assert_eq!(google.optional, Some(false));
    }

    #[test]
    fn informational_attendee_is_optional_on_create_and_refused_on_edit() {
        let fyi = EventAttendee {
            address: CalendarAddress::Email("fyi@example.test".to_string()),
            name: None,
            role: AttendeeRole::Informational,
            status: RsvpStatus::NeedsAction,
        };
        let created = google_attendee(&fyi, AccountOperation::EventCreate).expect("create");
        assert_eq!(created.optional, Some(true));
        assert_eq!(created.resource, None);
        let error = google_attendee(&fyi, AccountOperation::EventUpdate).expect_err("edit");
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            ),
            "{error:?}"
        );
    }

    #[test]
    fn rsvp_updates_matching_google_attendee_without_dropping_extra_fields() {
        let mut extra = Map::new();
        extra.insert("comment".to_string(), serde_json::json!("bring notes"));
        extra.insert("self".to_string(), serde_json::json!(true));
        let mut attendees = Some(vec![
            GoogleAttendee {
                email: Some("other@example.test".to_string()),
                display_name: None,
                response_status: Some("needsAction".to_string()),
                optional: None,
                resource: None,
                extra: Map::new(),
            },
            GoogleAttendee {
                email: Some("account-alias@example.test".to_string()),
                display_name: None,
                response_status: Some("needsAction".to_string()),
                optional: None,
                resource: None,
                extra,
            },
        ]);

        rsvp_google_attendees_for_self(&mut attendees, "self@example.test", "accepted")
            .expect("matching attendee");
        let attendees = attendees.expect("attendees");
        assert_eq!(attendees[0].response_status.as_deref(), Some("needsAction"));
        assert_eq!(attendees[1].response_status.as_deref(), Some("accepted"));
        assert_eq!(attendees[1].extra["comment"].as_str(), Some("bring notes"));
        assert_eq!(attendees[1].extra["self"].as_bool(), Some(true));

        assert!(
            rsvp_google_attendees_for_self(&mut None, "self@example.test", "accepted").is_err()
        );
    }

    #[tokio::test]
    async fn unsupported_rsvp_statuses_are_refused_before_any_request() {
        for status in [RsvpStatus::Delegated, RsvpStatus::Unknown] {
            let (client, script) = scripted_client(Vec::new());
            let error = rsvp(
                client,
                "self@example.test".to_string(),
                EventId(join_event_id("primary", "event-1")),
                status,
            )
            .await
            .expect_err("Google cannot represent this RSVP status");

            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventRsvp)
            ));
            assert!(script.requests().is_empty());
        }
    }

    #[tokio::test]
    async fn unrepresentable_attendee_statuses_are_refused_before_create_or_move() {
        for status in [RsvpStatus::Delegated, RsvpStatus::Unknown] {
            let (client, script) = scripted_client(Vec::new());
            let mut event = create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z");
            event.attendees.push(EventAttendee {
                address: CalendarAddress::Email("person@example.test".to_string()),
                name: None,
                role: AttendeeRole::Required,
                status,
            });
            let error = create(client, event)
                .await
                .expect_err("Google cannot represent this attendee status");
            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventCreate)
            ));
            assert!(script.requests().is_empty());

            let (client, script) = scripted_client(Vec::new());
            let patch = EventPatch {
                calendar_id: Some(CalendarId("destination".to_string())),
                attendees: Some(vec![EventAttendee {
                    address: CalendarAddress::Email("person@example.test".to_string()),
                    name: None,
                    role: AttendeeRole::Required,
                    status,
                }]),
                ..EventPatch::default()
            };
            let error = update(client, EventId("source::event-1".to_string()), patch)
                .await
                .expect_err("Google cannot represent this attendee status");
            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            ));
            assert!(
                script.requests().is_empty(),
                "unsupported attendee state must be refused before moving the event"
            );
        }
    }

    #[tokio::test]
    async fn uri_attendees_are_refused_before_create_or_move() {
        let attendee = EventAttendee {
            address: CalendarAddress::Uri("urn:uuid:room-1".to_string()),
            name: Some("Room 1".to_string()),
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        };
        let (client, script) = scripted_client(Vec::new());
        let mut event = create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z");
        event.attendees.push(attendee.clone());
        let error = create(client, event)
            .await
            .expect_err("Google cannot invite a URI");
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        ));
        assert!(script.requests().is_empty());

        let (client, script) = scripted_client(Vec::new());
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            attendees: Some(vec![attendee]),
            ..EventPatch::default()
        };
        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("Google cannot invite a URI");
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        ));
        assert!(script.requests().is_empty());
    }

    #[test]
    fn an_event_without_the_account_attendee_is_not_a_caller_input_error() {
        let mut attendees = Some(vec![GoogleAttendee {
            email: Some("other@example.test".to_string()),
            display_name: None,
            response_status: Some("needsAction".to_string()),
            optional: None,
            resource: None,
            extra: Map::new(),
        }]);
        let error = rsvp_google_attendees_for_self(&mut attendees, "self@example.test", "accepted")
            .expect_err("the event has no attendee to answer for this account");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventRsvp)
        ));
    }

    #[test]
    fn google_event_create_writes_transparency() {
        let patch = google_event_from_create(&EventCreate {
            calendar_id: CalendarId("primary".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed("2026-06-02T12:00:00Z".to_string(), None),
            end: EventTime::from_observed("2026-06-02T13:00:00Z".to_string(), None),
            status: EventStatus::Tentative,
            availability: EventAvailability::Free,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        })
        .expect("event without attendees is expressible");

        assert_eq!(patch.transparency.as_deref(), Some("transparent"));
        assert_eq!(patch.status.as_deref(), Some("tentative"));
    }

    /// A created event with no id is an unidentified success. Its warning's
    /// leaf names the field Google left out, `id`, not the unrelated
    /// `calendar` the shared helper once hard-coded.
    #[tokio::test]
    async fn a_created_event_without_an_id_is_unidentified_and_names_the_missing_id_field() {
        let (client, _script) = scripted_client(vec![canned_json(StatusCode::OK, json!({}))]);
        let created = create(
            client,
            EventCreate {
                calendar_id: CalendarId("primary".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed("2026-06-02T12:00:00Z".to_string(), None),
                end: EventTime::from_observed("2026-06-02T13:00:00Z".to_string(), None),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
        )
        .await
        .expect("an acknowledged create is a success");

        assert!(created.id().is_none());
        let [warning] = created.warnings() else {
            panic!("one warning explains the missing identity");
        };
        assert_eq!(
            warning.kind,
            bifrost_types::WarningKind::CreatedWithoutIdentity
        );
        let error = warning
            .error
            .as_ref()
            .expect("the contract violation is kept");
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::MissingField
            )
        );
        let support_text = error.support_consented().support_text;
        assert!(
            support_text
                .iter()
                .any(|text| text.contains("missing field `id`")),
            "the missing field must be named `id`, got {support_text:?}"
        );
        assert!(
            !support_text
                .iter()
                .any(|text| text.contains("missing field `calendar`")),
            "got {support_text:?}"
        );
    }

    #[test]
    fn google_event_create_organizer_is_rejected() {
        let error = reject_create_organizer(&EventCreate {
            calendar_id: CalendarId("primary".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed("2026-06-02T12:00:00Z".to_string(), None),
            end: EventTime::from_observed("2026-06-02T13:00:00Z".to_string(), None),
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

    #[test]
    fn google_event_patch_serializes_clears_as_null_and_omits_absent_fields() {
        let patch = google_event_from_patch(
            &EventPatch {
                title: Some(None),
                description: None,
                location: Some(Some("Room 1".to_string())),
                status: Some(EventStatus::Cancelled),
                ..EventPatch::default()
            },
            None,
        )
        .expect("patch is expressible");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert!(value.get("summary").is_some_and(serde_json::Value::is_null));
        assert!(value.get("description").is_none());
        assert_eq!(
            value.get("location").and_then(serde_json::Value::as_str),
            Some("Room 1")
        );
        assert_eq!(
            value.get("status").and_then(serde_json::Value::as_str),
            Some("cancelled")
        );
    }

    #[test]
    fn google_event_patch_keeps_all_day_date_shape() {
        let patch = google_event_from_patch(
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-06-02".to_string(),
                    Some("UTC".to_string()),
                )),
                end: Some(EventTime::from_observed(
                    "2026-06-03".to_string(),
                    Some("UTC".to_string()),
                )),
                ..EventPatch::default()
            },
            None,
        )
        .expect("patch is expressible");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert_eq!(
            value
                .get("start")
                .and_then(|start| start.get("date"))
                .and_then(serde_json::Value::as_str),
            Some("2026-06-02")
        );
        assert!(
            value
                .get("start")
                .and_then(|start| start.get("dateTime"))
                .is_none()
        );
    }

    #[test]
    fn google_event_patch_clears_recurrence_with_empty_array() {
        let patch = google_event_from_patch(
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Clear),
                ..EventPatch::default()
            },
            None,
        )
        .expect("patch is expressible");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert_eq!(
            value
                .get("recurrence")
                .and_then(serde_json::Value::as_array),
            Some(&Vec::new())
        );
    }

    /// A recurrence read back with no rule and no dates (a one-off, an
    /// occurrence, a series whose dates were all unreadable) and copied into a
    /// title edit writes no schedule: the key is left out, never `[]`.
    #[test]
    fn google_event_patch_omits_a_copied_recurrence_with_no_schedule() {
        for copied in [
            EventRecurrence::default(),
            EventRecurrence {
                recurrence_id: Some(OccurrenceKey::DateTime(
                    "2026-06-09T09:00:00".parse().unwrap(),
                )),
                ..EventRecurrence::default()
            },
            EventRecurrence {
                incomplete: true,
                ..EventRecurrence::default()
            },
        ] {
            let patch = google_event_from_patch(
                &EventPatch {
                    title: Some(Some("Planning".to_string())),
                    recurrence: Some(RecurrenceEdit::Set(copied.clone())),
                    ..EventPatch::default()
                },
                None,
            )
            .expect("patch is expressible");
            let value = serde_json::to_value(&patch).expect("patch json");
            assert!(value.get("recurrence").is_none(), "{copied:?}");
        }
    }

    #[test]
    fn google_event_patch_omits_recurrence_when_absent() {
        let patch = google_event_from_patch(
            &EventPatch {
                title: Some(Some("Planning".to_string())),
                ..EventPatch::default()
            },
            None,
        )
        .expect("patch is expressible");
        let value = serde_json::to_value(&patch).expect("patch json");

        assert!(value.get("recurrence").is_none());
    }

    #[test]
    fn google_event_patch_emits_recurrence_lines_when_present() {
        let patch = google_event_from_patch(
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=WEEKLY".to_string()),
                    ..EventRecurrence::default()
                })),
                ..EventPatch::default()
            },
            None,
        )
        .expect("patch is expressible");

        assert_eq!(
            patch.recurrence.as_deref(),
            Some(["RRULE:FREQ=WEEKLY".to_string()].as_slice())
        );
    }

    /// Recurrence dates are keyed on the series clock: with the start in the
    /// patch they are written on it, and without one they wait for the stored
    /// start (`update` fills them from its snapshot read).
    #[test]
    fn google_patch_recurrence_dates_are_written_on_the_series_clock() {
        let recurrence = EventRecurrence {
            rrule: Some("FREQ=DAILY".to_string()),
            exdate: vec![OccurrenceKey::DateTime(
                "2026-06-03T09:00:00".parse().unwrap(),
            )],
            ..EventRecurrence::default()
        };
        let stored = EventTime::from_observed(
            "2026-06-02T09:00:00+02:00".to_string(),
            Some("Europe/Oslo".to_string()),
        );
        let lines = |patch: &EventPatch, stored: Option<&EventTime>| {
            google_event_from_patch(patch, stored)
                .expect("patch is expressible")
                .recurrence
        };
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(recurrence.clone())),
            ..EventPatch::default()
        };
        assert_eq!(lines(&patch, None), None);
        assert_eq!(
            lines(&patch, Some(&stored)),
            Some(vec![
                "RRULE:FREQ=DAILY".to_string(),
                "EXDATE;TZID=Europe/Oslo:20260603T090000".to_string(),
            ])
        );
        // A start with no zone is written with its offset; its keys go in UTC.
        let moved = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-06-02T09:00:00+01:00".to_string(),
                None,
            )),
            end: Some(EventTime::from_observed(
                "2026-06-02T10:00:00+01:00".to_string(),
                None,
            )),
            recurrence: Some(RecurrenceEdit::Set(recurrence)),
            ..EventPatch::default()
        };
        assert_eq!(
            lines(&moved, Some(&stored)),
            Some(vec![
                "RRULE:FREQ=DAILY".to_string(),
                "EXDATE:20260603T080000Z".to_string(),
            ])
        );
    }

    #[test]
    fn a_partial_patch_requests_the_mode_of_its_flag_or_its_bound() {
        let date = || Some(write_time("2026-06-02"));
        let timed = || Some(write_time("2026-06-02T09:00:00Z"));
        let blank = || Some(write_time(""));
        let cases = [
            (
                EventPatch {
                    is_all_day: Some(true),
                    ..EventPatch::default()
                },
                Some(true),
            ),
            (
                EventPatch {
                    end: date(),
                    ..EventPatch::default()
                },
                Some(true),
            ),
            (
                EventPatch {
                    start: timed(),
                    ..EventPatch::default()
                },
                Some(false),
            ),
            (
                EventPatch {
                    start: timed(),
                    end: blank(),
                    ..EventPatch::default()
                },
                Some(false),
            ),
            (
                EventPatch {
                    end: blank(),
                    ..EventPatch::default()
                },
                None,
            ),
            (
                EventPatch {
                    start: date(),
                    end: date(),
                    is_all_day: Some(true),
                    ..EventPatch::default()
                },
                None,
            ),
            (
                EventPatch {
                    title: Some(Some("t".to_string())),
                    ..EventPatch::default()
                },
                None,
            ),
        ];
        for (patch, expected) in cases {
            assert_eq!(partial_mode_request(&patch), expected, "{patch:?}");
        }
    }

    fn stored_event(start: Value) -> Value {
        json!({"etag": "\"v1\"", "start": start, "end": start})
    }

    #[tokio::test]
    async fn a_one_bound_patch_changing_the_stored_mode_is_refused_unsent() {
        let cases = [
            (
                json!({"dateTime": "2026-06-02T09:00:00Z"}),
                EventPatch {
                    end: Some(write_time("2026-06-04")),
                    ..EventPatch::default()
                },
            ),
            (
                json!({"date": "2026-06-02"}),
                EventPatch {
                    start: Some(write_time("2026-06-02T09:00:00Z")),
                    ..EventPatch::default()
                },
            ),
            (
                json!({"dateTime": "2026-06-02T09:00:00Z"}),
                EventPatch {
                    is_all_day: Some(true),
                    ..EventPatch::default()
                },
            ),
            // A start that does not say its mode is not read as timed.
            (
                json!({}),
                EventPatch {
                    start: Some(write_time("2026-06-02T09:00:00Z")),
                    ..EventPatch::default()
                },
            ),
        ];
        for (start, patch) in cases {
            let (client, script) =
                scripted_client(vec![canned_json(StatusCode::OK, stored_event(start))]);
            let error = update(client, EventId(join_event_id("primary", "e1")), patch)
                .await
                .unwrap_err();
            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            ));
            let requests = script.requests();
            assert_eq!(requests.len(), 1, "only the read went out");
            assert_eq!(requests[0].method, reqwest::Method::GET);
        }
    }

    #[tokio::test]
    async fn a_one_bound_patch_in_the_stored_mode_is_conditioned_on_the_read() {
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, stored_event(json!({"date": "2026-06-02"}))),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                end: Some(write_time("2026-06-05")),
                ..EventPatch::default()
            },
        )
        .await
        .unwrap();
        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].method, reqwest::Method::PATCH);
        assert_eq!(requests[1].headers.get("If-Match").unwrap(), "\"v1\"");
        let body: Value = serde_json::from_slice(requests[1].body.as_deref().unwrap()).unwrap();
        assert_eq!(body, json!({"end": {"date": "2026-06-05"}}));
    }

    #[tokio::test]
    async fn one_bound_ordering_uses_certain_wire_instants() {
        let oslo = |value: &str| {
            EventTime::from_observed(value.to_string(), Some("Europe/Oslo".to_string()))
        };
        let stored = |start: &str, end: &str, unspecified: bool| {
            json!({
                "etag": "\"v1\"",
                "start": {"dateTime": start},
                "end": {"dateTime": end},
                "endTimeUnspecified": unspecified,
            })
        };
        let july =
            |unspecified| stored("2026-07-01T14:00:00Z", "2026-07-01T15:00:00Z", unspecified);
        let fold = stored("2026-10-25T01:00:00Z", "2026-10-25T02:00:00Z", false);
        let cases = [
            (july(false), None, Some(oslo("2026-07-01T15:30:00")), false),
            (july(false), Some(oslo("2026-07-01T17:30:00")), None, false),
            (july(false), None, Some(oslo("2026-07-01T16:00:00")), true),
            (july(true), Some(oslo("2026-07-01T17:30:00")), None, true),
            (fold.clone(), None, Some(oslo("2026-10-25T02:30:00")), true),
            (
                fold,
                None,
                Some(EventTime::zoned_at(
                    "2026-10-25T02:30:00".parse().unwrap(),
                    "Europe/Oslo",
                    "2026-10-25T00:30:00Z".parse().unwrap(),
                )),
                false,
            ),
        ];
        for (snapshot, start, end, accepted) in cases {
            let (client, script) = scripted_client(vec![
                canned_json(StatusCode::OK, snapshot),
                canned_json(StatusCode::OK, json!({})),
            ]);
            let result = update(
                client,
                EventId(join_event_id("primary", "e1")),
                EventPatch {
                    start,
                    end,
                    ..EventPatch::default()
                },
            )
            .await;
            let requests = script.requests();
            assert_eq!(requests[0].method, reqwest::Method::GET);
            if accepted {
                let _ = result.expect("ordered or indeterminate bounds are writable");
                assert_eq!(requests.len(), 2);
                assert_eq!(requests[1].method, reqwest::Method::PATCH);
                assert_eq!(requests[1].headers.get("If-Match").unwrap(), "\"v1\"");
            } else {
                let error = result.expect_err("an inverted bound must be refused");
                assert_eq!(
                    error.kind(),
                    &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
                );
                assert_eq!(requests.len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn one_bound_ordering_refuses_an_empty_all_day_range_before_move() {
        let snapshot = json!({
            "etag": "\"v1\"",
            "start": {"date": "2026-06-02"},
            "end": {"date": "2026-06-03"},
        });
        let (client, script) = scripted_client(vec![
            canned_json(StatusCode::OK, snapshot.clone()),
            canned_json(StatusCode::OK, snapshot),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let error = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                calendar_id: Some(CalendarId("destination".to_string())),
                end: Some(write_time("2026-06-02")),
                ..EventPatch::default()
            },
        )
        .await
        .expect_err("an exclusive end cannot equal the start");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        let requests = script.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, reqwest::Method::GET);
    }

    #[tokio::test]
    async fn a_flag_only_patch_in_the_stored_mode_writes_nothing() {
        let (client, script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            stored_event(json!({"date": "2026-06-02"})),
        )]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                is_all_day: Some(true),
                ..EventPatch::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(script.requests().len(), 1, "no empty PATCH");
    }

    fn write_time(value: &str) -> EventTime {
        EventTime::from_observed(value.to_string(), None)
    }

    fn create_with(start: &str, end: &str) -> EventCreate {
        EventCreate {
            calendar_id: CalendarId("primary".to_string()),
            title: None,
            description: None,
            location: None,
            start: write_time(start),
            end: write_time(end),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        }
    }

    /// An echoed empty end leaves the stored end alone: neither an empty
    /// `dateTime` nor the non-writable `endTimeUnspecified` goes out. Fails if
    /// the blank-end filter in `google_event_from_patch` is removed.
    #[test]
    fn patch_echoing_an_empty_end_omits_it() {
        let value = serde_json::to_value(
            google_event_from_patch(
                &EventPatch {
                    end: Some(write_time("")),
                    ..EventPatch::default()
                },
                None,
            )
            .expect("patch is expressible"),
        )
        .expect("patch json");

        assert!(value.get("end").is_none(), "no empty dateTime is sent");
        assert!(value.get("endTimeUnspecified").is_none());
    }

    #[test]
    fn patch_with_a_real_end_sends_it() {
        let value = serde_json::to_value(
            google_event_from_patch(
                &EventPatch {
                    end: Some(write_time("2026-06-02T13:00:00Z")),
                    ..EventPatch::default()
                },
                None,
            )
            .expect("patch is expressible"),
        )
        .expect("patch json");

        assert_eq!(value["end"]["dateTime"], json!("2026-06-02T13:00:00Z"));
    }

    /// Google's insert needs an end and "no end" is not writable, so a create
    /// with an empty end is refused before any request. Fails if the blank-end
    /// arm of `reject_unusable_write_times` is removed.
    #[tokio::test]
    async fn create_with_an_empty_end_is_refused_before_any_request() {
        let (client, script) = scripted_client(Vec::new());

        let error = create(client, create_with("2026-06-02T12:00:00Z", ""))
            .await
            .expect_err("an empty end cannot be created");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        ));
        assert!(script.requests().is_empty());
    }

    /// A create copied from a read marked `incomplete` is refused before any
    /// request, with a rule or with nothing at all.
    #[tokio::test]
    async fn create_copied_from_an_incomplete_read_is_refused_before_any_request() {
        for rrule in [Some("FREQ=DAILY".to_string()), None] {
            let (client, script) = scripted_client(Vec::new());
            let mut event = create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z");
            event.recurrence = EventRecurrence {
                rrule,
                incomplete: true,
                ..EventRecurrence::default()
            };

            let error = create(client, event)
                .await
                .expect_err("a marked create is refused");

            assert!(matches!(
                error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventCreate)
            ));
            assert!(script.requests().is_empty());
        }
    }

    /// A consumer echoing the whole event sends its unchanged start back with
    /// the empty end. That must not be refused: the start goes out, the end is
    /// omitted. Fails if the empty-end refusal is widened to any patch that
    /// carries `start`.
    #[tokio::test]
    async fn update_echoing_start_with_an_empty_end_sends_start_and_omits_end() {
        // The start alone is a one-bound patch, checked against the stored
        // mode first.
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "start": {"dateTime": "2026-06-02T11:00:00Z"}, "endTimeUnspecified": true}),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let patch = EventPatch {
            title: Some(Some("Renamed".to_string())),
            start: Some(write_time("2026-06-02T12:00:00Z")),
            end: Some(write_time("")),
            ..EventPatch::default()
        };

        let _ = update(client, EventId(join_event_id("primary", "event-1")), patch)
            .await
            .expect("an echoed start with an empty end is written");

        let requests = script.requests();
        assert_eq!(requests.len(), 2);
        let body: serde_json::Value =
            serde_json::from_slice(requests[1].body.as_ref().expect("body")).expect("json");
        assert_eq!(body["start"]["dateTime"], json!("2026-06-02T12:00:00Z"));
        assert!(body.get("end").is_none());
        assert!(body.get("endTimeUnspecified").is_none());
    }

    /// A rule or a clear sent on an instance is refused on the snapshot that
    /// names its series, before any write; the same rule on the master is
    /// written.
    #[tokio::test]
    async fn update_refuses_a_recurrence_write_on_an_instance() {
        let rule = || EventRecurrence {
            rrule: Some("FREQ=DAILY".to_string()),
            ..EventRecurrence::default()
        };
        for (snapshot, edit) in [
            (
                json!({"etag": "\"v1\"", "recurringEventId": "series",
                    "start": {"dateTime": "2026-06-02T11:00:00Z"}}),
                RecurrenceEdit::Set(rule()),
            ),
            (
                json!({"etag": "\"v1\"", "originalStartTime": {"dateTime": "2026-06-02T11:00:00Z"},
                    "start": {"dateTime": "2026-06-02T11:00:00Z"}}),
                RecurrenceEdit::Clear,
            ),
        ] {
            let (client, script) = scripted_client(vec![canned_json(StatusCode::OK, snapshot)]);
            let patch = EventPatch {
                recurrence: Some(edit),
                ..EventPatch::default()
            };
            let error = update(client, EventId(join_event_id("primary", "series_x")), patch)
                .await
                .expect_err("an instance's schedule is the series'");
            assert_eq!(
                *error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
            assert_eq!(script.requests().len(), 1, "only the snapshot read");
        }
        let (client, script) = scripted_client(vec![
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "start": {"dateTime": "2026-06-02T11:00:00Z"}}),
            ),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(rule())),
            ..EventPatch::default()
        };
        let _ = update(client, EventId(join_event_id("primary", "series")), patch)
            .await
            .expect("the master's rule is written");
        assert_eq!(script.requests().len(), 2);
    }

    /// A written rule must generate the series start Google holds: the
    /// stored start when the patch moves none (judged on the snapshot, before
    /// any write), the created start on create.
    #[tokio::test]
    async fn a_rule_that_does_not_generate_the_start_is_refused() {
        let tuesday = || "FREQ=WEEKLY;BYDAY=TU".parse().expect("rule");
        // 2026-06-01 is a Monday on the Oslo clock, a Sunday in UTC.
        let snapshot = || {
            canned_json(
                StatusCode::OK,
                json!({"etag": "\"v1\"", "start": {
                    "dateTime": "2026-06-01T00:30:00+02:00", "timeZone": "Europe/Oslo"
                }}),
            )
        };
        for edit in [
            RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY;BYDAY=TU".to_string()),
                ..EventRecurrence::default()
            }),
            RecurrenceEdit::Rule(tuesday()),
        ] {
            let (client, script) = scripted_client(vec![snapshot()]);
            let patch = EventPatch {
                recurrence: Some(edit),
                ..EventPatch::default()
            };
            let error = update(client, EventId(join_event_id("primary", "series")), patch)
                .await
                .expect_err("a Tuesday rule over a Monday start");
            assert!(matches!(error.kind(), AccountErrorKind::Request(_)));
            assert_eq!(script.requests().len(), 1, "only the snapshot read");
        }
        let (client, script) =
            scripted_client(vec![snapshot(), canned_json(StatusCode::OK, json!({}))]);
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Rule(
                "FREQ=WEEKLY;BYDAY=MO".parse().expect("rule"),
            )),
            ..EventPatch::default()
        };
        let _ = update(client, EventId(join_event_id("primary", "series")), patch)
            .await
            .expect("Monday on the series clock");
        assert_eq!(script.requests().len(), 2);

        let mut event = create_with("2026-06-01T09:00:00+02:00", "2026-06-01T10:00:00+02:00");
        event.recurrence = EventRecurrence {
            rrule: Some("FREQ=WEEKLY;BYDAY=TU".to_string()),
            ..EventRecurrence::default()
        };
        assert!(matches!(
            google_event_from_create(&event).expect_err("create").kind(),
            AccountErrorKind::Request(_)
        ));
    }

    /// A start moved under the stored rule onto a date it does not select
    /// is refused after the snapshot read, with no PATCH; one moved along
    /// the pattern is written under the snapshot's etag.
    #[tokio::test]
    async fn a_start_moved_off_the_kept_rule_is_refused() {
        let snapshot = || {
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "start": {"dateTime": "2026-06-01T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "end": {"dateTime": "2026-06-01T10:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "recurrence": ["RRULE:FREQ=WEEKLY;BYDAY=MO"],
                }),
            )
        };
        let moved = |day: &str| EventPatch {
            start: Some(EventTime::from_observed(
                format!("{day}T09:00:00+02:00"),
                Some("Europe/Oslo".to_string()),
            )),
            end: Some(EventTime::from_observed(
                format!("{day}T10:00:00+02:00"),
                Some("Europe/Oslo".to_string()),
            )),
            ..EventPatch::default()
        };
        let (client, script) = scripted_client(vec![snapshot()]);
        let error = update(
            client,
            EventId(join_event_id("primary", "series")),
            moved("2026-06-02"),
        )
        .await
        .expect_err("a Tuesday start under a Monday rule");
        assert!(
            matches!(error.kind(), AccountErrorKind::Request(_)),
            "{error:?}"
        );
        assert_eq!(script.requests().len(), 1, "only the snapshot read");

        let (client, script) =
            scripted_client(vec![snapshot(), canned_json(StatusCode::OK, json!({}))]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "series")),
            moved("2026-06-08"),
        )
        .await
        .expect("the next Monday");
        assert_eq!(script.requests().len(), 2);
    }

    /// A start move over values keyed on the old clock is refused before
    /// any write; the same start echoed in another spelling, or a move over
    /// a bare rule, is written.
    #[tokio::test]
    async fn a_start_move_over_old_clock_keys_is_refused() {
        let snapshot = |line: &str| {
            canned_json(
                StatusCode::OK,
                json!({
                    "etag": "\"v1\"",
                    "start": {"dateTime": "2026-06-01T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "end": {"dateTime": "2026-06-01T10:00:00+02:00", "timeZone": "Europe/Oslo"},
                    "recurrence": ["RRULE:FREQ=DAILY", line],
                }),
            )
        };
        let at = |start: &str, end: &str| EventPatch {
            start: Some(EventTime::from_observed(
                start,
                Some("Europe/Oslo".to_string()),
            )),
            end: Some(EventTime::from_observed(
                end,
                Some("Europe/Oslo".to_string()),
            )),
            ..EventPatch::default()
        };
        let moved = || at("2026-06-01T10:00:00+02:00", "2026-06-01T11:00:00+02:00");
        for line in [
            "EXDATE;TZID=Europe/Oslo:20260603T090000",
            "RDATE;TZID=Europe/Oslo:20260610T090000",
        ] {
            let (client, script) = scripted_client(vec![snapshot(line)]);
            let error = update(client, EventId(join_event_id("primary", "series")), moved())
                .await
                .expect_err("a 10:00 move keeps a 09:00 key");
            assert!(
                matches!(error.kind(), AccountErrorKind::Unsupported(_)),
                "{error:?}"
            );
            assert_eq!(script.requests().len(), 1, "only the snapshot read");
        }

        let until = canned_json(
            StatusCode::OK,
            json!({
                "etag": "\"v1\"",
                "start": {"dateTime": "2026-06-01T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                "end": {"dateTime": "2026-06-01T10:00:00+02:00", "timeZone": "Europe/Oslo"},
                "recurrence": ["RRULE:FREQ=DAILY;UNTIL=20260605T070000Z"],
            }),
        );
        let (client, _) = scripted_client(vec![until]);
        let error = update(client, EventId(join_event_id("primary", "series")), moved())
            .await
            .expect_err("a 09:00 cutoff would drop the last 10:00 meeting");
        assert!(
            matches!(error.kind(), AccountErrorKind::Unsupported(_)),
            "{error:?}"
        );

        // The stored start in UTC spelling under the same zone is no move.
        let (client, script) = scripted_client(vec![
            snapshot("EXDATE;TZID=Europe/Oslo:20260603T090000"),
            canned_json(StatusCode::OK, json!({})),
        ]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "series")),
            at("2026-06-01T07:00:00Z", "2026-06-01T08:00:00Z"),
        )
        .await
        .expect("an echoed start");
        assert_eq!(script.requests().len(), 2);

        let bare = canned_json(
            StatusCode::OK,
            json!({
                "etag": "\"v1\"",
                "start": {"dateTime": "2026-06-01T09:00:00+02:00", "timeZone": "Europe/Oslo"},
                "end": {"dateTime": "2026-06-01T10:00:00+02:00", "timeZone": "Europe/Oslo"},
                "recurrence": ["RRULE:FREQ=DAILY;COUNT=5"],
            }),
        );
        let (client, script) = scripted_client(vec![bare, canned_json(StatusCode::OK, json!({}))]);
        let _ = update(client, EventId(join_event_id("primary", "series")), moved())
            .await
            .expect("nothing keyed on the old clock");
        assert_eq!(script.requests().len(), 2);
    }

    /// A create or `Set` cutoff goes through the checks a `Rule` cutoff
    /// does: a form the start's clock cannot hold is refused, a zoned local
    /// cutoff is written in UTC, and one before the start is malformed.
    #[test]
    fn a_set_or_create_until_is_judged_against_the_start() {
        let start =
            EventTime::from_observed("2026-06-01T09:00:00+02:00", Some("Europe/Oslo".to_string()));
        let lines = |rrule: &str| {
            recurrence_lines(
                &EventRecurrence {
                    rrule: Some(rrule.to_string()),
                    ..EventRecurrence::default()
                },
                &start,
                AccountOperation::EventCreate,
            )
        };
        assert!(matches!(
            lines("FREQ=DAILY;UNTIL=20260610")
                .expect_err("a date on a timed start")
                .kind(),
            AccountErrorKind::Unsupported(_)
        ));
        assert_eq!(
            lines("FREQ=DAILY;UNTIL=20260610T090000").expect("zoned local"),
            Some(vec!["RRULE:FREQ=DAILY;UNTIL=20260610T070000Z".to_string()])
        );
        assert!(matches!(
            lines("FREQ=DAILY;UNTIL=20260531T070000Z")
                .expect_err("before the start")
                .kind(),
            AccountErrorKind::Request(_)
        ));
        // `UNTIL` is inclusive: a cutoff at the start is a one-meeting series.
        lines("FREQ=DAILY;UNTIL=20260601T070000Z").expect("at the start");
    }

    /// A recurrence copied from an incomplete read is refused before any
    /// request: its dates are what the read kept, not what the series holds.
    #[tokio::test]
    async fn update_refuses_an_incomplete_recurrence_before_any_request() {
        let (client, script) = scripted_client(Vec::new());
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY".to_string()),
                incomplete: true,
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let error = update(client, EventId(join_event_id("primary", "series")), patch)
            .await
            .expect_err("a partial copy is no schedule to write");
        assert_eq!(
            *error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert!(script.requests().is_empty());
    }

    /// Fails if `reject_unusable_write_times` is removed from `create`: the
    /// request would be sent with `dateTime: ""` (the scripted client has no
    /// response, so the call would fail differently and the request list
    /// would be non-empty).
    #[tokio::test]
    async fn create_with_an_empty_start_is_refused_before_any_request() {
        let (client, script) = scripted_client(Vec::new());

        let error = create(client, create_with("", "2026-06-02T13:00:00Z"))
            .await
            .expect_err("an empty start is malformed");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(script.requests().is_empty());
    }

    /// Fails if `reject_unusable_write_times` is removed from `update`, or
    /// moved after the calendar move: a whitespace-only start must not issue
    /// the move nor the patch.
    #[tokio::test]
    async fn update_with_a_blank_start_is_refused_before_the_move() {
        let (client, script) = scripted_client(Vec::new());
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            start: Some(write_time("  ")),
            ..EventPatch::default()
        };

        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("a blank start is malformed");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(script.requests().is_empty());
    }

    /// Malformed non-empty times are refused locally, as the caller's input,
    /// before any request. Fails if the shape check in
    /// `reject_unusable_write_times` is removed: each case would reach the
    /// (empty) script instead.
    #[tokio::test]
    async fn create_with_malformed_times_is_refused_before_any_request() {
        let cases = [
            // Timed, no offset and no timezone.
            (
                create_with("2026-06-02T12:00:00", "2026-06-02T13:00:00Z"),
                "floating start",
            ),
            // Garbage.
            (
                create_with("tomorrow", "2026-06-02T13:00:00Z"),
                "garbage start",
            ),
            (create_with("2026-06-02T12:00:00Z", "later"), "garbage end"),
            // Typed bounds cannot disagree through a separate bool; mixed
            // bound domains and impossible dates are still caller faults.
            (
                create_with("2026-06-02", "2026-06-03T12:00:00Z"),
                "mixed date and timestamp",
            ),
            (
                create_with("2026-06-02T12:00:00Z", "2026-06-03"),
                "mixed timestamp and date",
            ),
            (
                create_with("2026-13-45", "2026-06-03"),
                "impossible all-day date",
            ),
        ];
        for (event, label) in cases {
            let (client, script) = scripted_client(Vec::new());
            let error = create(client, event).await.expect_err(label);
            assert!(
                matches!(
                    error.kind(),
                    AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
                ),
                "{label}: {:?}",
                error.kind()
            );
            assert!(script.requests().is_empty(), "{label}");
        }
    }

    /// The forms the guard must keep accepting: offset, `Z`, local plus a
    /// timezone, and an all-day date.
    #[test]
    fn well_formed_times_pass_the_shape_check() {
        let op = AccountOperation::EventCreate;
        let ok = |value: &str, timezone: Option<&str>, all_day: Option<bool>| {
            reject_unusable_write_times(
                op,
                Some(&EventTime::from_observed(
                    value.to_string(),
                    timezone.map(ToString::to_string),
                )),
                None,
                all_day,
            )
            .unwrap_or_else(|error| panic!("{value}: {:?}", error.kind()));
        };
        ok("2026-06-02T12:00:00Z", None, Some(false));
        ok("2026-06-02T12:00:00+02:00", None, None);
        ok(
            "2026-06-02T12:00:00-05:00",
            Some("America/Chicago"),
            Some(false),
        );
        ok("2026-06-02T12:00:00", Some("Europe/Oslo"), Some(false));
        ok("2026-06-02T12:00:00.500", Some("Europe/Oslo"), None);
        ok("2026-06-02", None, Some(true));
        ok("2026-06-02", None, None);
    }

    /// The reason the shape check exists: with a calendar move in the same
    /// update, Google's own 400 would arrive AFTER `events.move` succeeded.
    /// Fails if the shape check is removed: the move request would be issued.
    #[tokio::test]
    async fn update_with_a_malformed_end_and_a_move_is_refused_before_the_move() {
        let (client, script) = scripted_client(Vec::new());
        let patch = EventPatch {
            calendar_id: Some(CalendarId("destination".to_string())),
            start: Some(write_time("2026-06-02T12:00:00Z")),
            end: Some(write_time("2026-06-02T13:00:00")),
            ..EventPatch::default()
        };

        let error = update(client, EventId("source::event-1".to_string()), patch)
            .await
            .expect_err("a floating end without a timezone is malformed");

        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert!(script.requests().is_empty());
    }

    /// End to end: the read-modify-write of an unspecified-end event. Read
    /// projects no end, and the echoed patch goes out without an end at all,
    /// so the stored one is untouched. Fails if the read side projects the
    /// placeholder again, which the echo would then write back as a real end.
    #[tokio::test]
    async fn round_tripping_an_unspecified_end_event_neither_fails_nor_invents_an_end() {
        let read = event_from_google(
            "primary".to_string(),
            GoogleEvent {
                id: Some("e1".to_string()),
                start: Some(timed("2026-06-02T12:00:00Z")),
                end: Some(timed("2026-06-02T12:00:00Z")),
                end_time_unspecified: Some(true),
                ..GoogleEvent::default()
            },
            AccountOperation::EventGet,
        )
        .expect("unspecified end projects");
        assert_eq!(read.end, None);

        let (client, script) = scripted_client(vec![canned_json(StatusCode::OK, json!({}))]);
        let _ = update(
            client,
            EventId(join_event_id("primary", "e1")),
            EventPatch {
                title: Some(Some("Renamed".to_string())),
                end: read.end,
                ..EventPatch::default()
            },
        )
        .await
        .expect("the echoed empty end is accepted");

        let requests = script.requests();
        assert_eq!(requests.len(), 1);
        let body: serde_json::Value =
            serde_json::from_slice(requests[0].body.as_ref().expect("body")).expect("json");
        assert!(body.get("endTimeUnspecified").is_none());
        assert!(body.get("end").is_none());
        assert_eq!(body["summary"], json!("Renamed"));
    }

    fn viewer_range(start: &str, end: &str, zone: &str, start_zone: Option<&str>) -> EventRange {
        EventRange::new(
            CalendarId("primary".to_string()),
            EventTime::from_observed(start, start_zone.map(str::to_owned)),
            EventTime::from_observed(end, None),
            bifrost_types::calendar::ViewerZone::new(zone).unwrap(),
        )
    }

    #[test]
    fn google_range_bounds_reject_malformed_observations_even_with_utc() {
        for value in ["tomorrow", "2026-02-30", "2026-06-02T99:00:00Z", ""] {
            let error = google_range_window(&viewer_range(
                value,
                "2026-06-03T00:00:00Z",
                "Etc/UTC",
                Some("UTC"),
            ))
            .unwrap_err();
            assert!(
                matches!(error.kind(), AccountErrorKind::Request(_)),
                "{value}"
            );
        }
    }

    /// Floating and date bounds are the viewer's, and a zoned bound is its
    /// own zone's: none is refused or read as UTC any more.
    #[test]
    fn google_range_bounds_are_placed_on_the_viewers_clock() {
        let floating = google_range_window(&viewer_range(
            "2026-06-02T09:00:00",
            "2026-06-02T10:00:00",
            "Europe/Oslo",
            None,
        ))
        .unwrap();
        assert_eq!(floating.start(), "2026-06-02T07:00:00Z".parse().unwrap());
        let zoned = google_range_window(&viewer_range(
            "2026-06-02T12:00:00",
            "2026-06-02T13:00:00Z",
            "Etc/UTC",
            Some("Europe/Oslo"),
        ))
        .unwrap();
        assert_eq!(zoned.start(), "2026-06-02T10:00:00Z".parse().unwrap());
        assert!(
            google_range_window(&viewer_range(
                "2026-06-02T12:00:00",
                "2026-06-02T13:00:00Z",
                "Etc/UTC",
                Some("Not/AZone"),
            ))
            .is_err()
        );
    }

    /// The cover reaches every calendar zone's midnights for the viewer's
    /// dates, and sits strictly below a timed window's start.
    #[test]
    fn google_range_cover_reaches_every_calendar_zones_dates() {
        let days = google_range_window(&viewer_range(
            "2026-06-02",
            "2026-06-03",
            "Pacific/Kiritimati",
            None,
        ))
        .unwrap();
        assert_eq!(
            google_range_cover(&days),
            (
                "2026-06-01T09:59:59Z".to_owned(),
                "2026-06-03T14:00:00Z".to_owned()
            )
        );
        let narrow = google_range_window(&viewer_range(
            "2026-06-02T09:00:00Z",
            "2026-06-02T10:00:00.5Z",
            "Etc/UTC",
            None,
        ))
        .unwrap();
        let (min, max) = google_range_cover(&narrow);
        assert_eq!(min, "2026-06-01T10:00:00Z");
        assert_eq!(max, "2026-06-03T14:00:00Z");
    }

    /// The rows the cover lets in are pruned by the viewer's window; a
    /// cancelled row never is.
    #[tokio::test]
    async fn a_covered_range_prunes_rows_outside_the_viewers_window() {
        let (client, _script) = scripted_client(vec![canned_json(
            StatusCode::OK,
            json!({
                "items": [
                    {"id": "inside", "status": "confirmed",
                     "start": {"dateTime": "2026-06-02T09:00:00Z"},
                     "end": {"dateTime": "2026-06-02T10:00:00Z"}},
                    {"id": "day-before", "status": "confirmed",
                     "start": {"date": "2026-06-01"}, "end": {"date": "2026-06-02"}},
                    {"id": "early", "status": "confirmed",
                     "start": {"dateTime": "2026-06-01T20:00:00Z"},
                     "end": {"dateTime": "2026-06-01T21:00:00Z"}},
                    {"id": "gone", "status": "cancelled",
                     "originalStartTime": {"dateTime": "2026-06-01T20:00:00Z"}}
                ]
            }),
        )]);
        let range = viewer_range("2026-06-02", "2026-06-03", "Etc/UTC", None);
        let page = events_in_range(client, test_owner(), range)
            .await
            .expect("range loads");
        let ids: Vec<String> = page
            .items
            .iter()
            .map(|event| event.native_id.clone())
            .collect();
        assert_eq!(
            ids,
            [
                join_event_id("primary", "inside"),
                join_event_id("primary", "gone")
            ]
        );
    }
}
