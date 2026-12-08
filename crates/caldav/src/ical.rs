pub(crate) use bifrost_dav_core::content_line::WriteError;
#[cfg(test)]
use bifrost_dav_core::content_line::escape_text;
use bifrost_dav_core::content_line::{
    escape_param, fold_lines as fold_ical_lines, param_value, text_value, unescape_text,
};

use bifrost_types::calendar::recurrence_dates as shared_dates;
use bifrost_types::calendar::{
    OccurrenceKey, RecurrenceDate, RecurrenceRule, RecurrenceUntil, SeriesClock,
};
use bifrost_types::{
    AttendeeRole, CalendarAddress, CalendarEvent, CalendarId, CalendarProvenance, EventAttendee,
    EventAvailability, EventCreate, EventId, EventOrganizer, EventPatch, EventRecurrence,
    EventReminder, EventStatus, EventTime, EventTimeKind, EventVisibility, ProtocolKind,
    ReminderRelativeTo, ReminderTrigger, RsvpStatus,
};
use caldata::{ContentLineParser, LineReader};
use jiff::tz::{Offset, TimeZone};
use jiff::{Timestamp, civil};
use uuid::Uuid;

mod recurrence_dates;
mod vtimezone;

/// Projection failed because the resource body could not be tokenized into
/// content lines (unclosed quoted parameter, missing property name/value,
/// invalid UTF-8). The caller degrades a single bad `.ics` to a per-resource
/// skip routed through `failed_hrefs` rather than failing the whole sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IcalParseError(pub(crate) String);

/// Direct-resource projection can distinguish an invalid iCalendar body from
/// a valid resource that simply does not contain an event component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EventProjectionError {
    Parse(IcalParseError),
    NoVevent,
    /// The event id named a recurrence instance and no VEVENT of the resource
    /// carries that `RECURRENCE-ID` (an override removed since the listing).
    NoInstance,
    /// The event id named the whole resource, which holds several overrides
    /// and no master, so it addresses none of them in particular.
    AmbiguousResource,
    /// An override's `RECURRENCE-ID` cannot be put on the series clock (a
    /// malformed value, a zone that must be converted through and cannot be
    /// resolved, the second pass of a fall-back hour), or two overrides name
    /// the same occurrence. The resource fails whole: projecting the master
    /// without that override would let it generate the slot the override
    /// moved or cancelled, and an Outlook user would see a meeting that is
    /// not happening.
    UnrepresentableInstance,
}

impl From<IcalParseError> for EventProjectionError {
    fn from(error: IcalParseError) -> Self {
        Self::Parse(error)
    }
}

/// Split an event id into the resource it lives in and, for a
/// recurrence-qualified id (`{uri}#{recurrence_id}`, the id the listing lanes
/// mint for an override), the recurrence key it names.
///
/// The first `#` is the separator, and that is correct because no resource URL
/// holds one. A `#` in an href would be a fragment delimiter, so a conforming
/// server percent-encodes a literal one (`%23`), which passes through here
/// untouched. A server that sends one raw is normalized to `%23` where hrefs are
/// resolved (`parse::resolve_href`), so the ids this crate mints hold exactly
/// one `#` at most; a recurrence key never holds one.
pub(crate) fn split_event_id(id: &str) -> (&str, Option<&str>) {
    match id.split_once('#') {
        Some((resource, instance)) => (resource, Some(instance)),
        None => (id, None),
    }
}

/// The id a VEVENT is listed under: the resource URL for a master, the
/// recurrence-qualified form for an override. `events_from_ical` and
/// `event_from_ical` both mint through this, so an id a listing produced is
/// the id a direct read of the same VEVENT produces.
///
/// The instance half is the override's shared recurrence key
/// (`OccurrenceKey`'s spelling, `2026-06-09T14:00:00` or `2026-06-09`) on the
/// master's clock, not the raw `RECURRENCE-ID` text: an override written
/// `;TZID=Europe/Oslo:20260609T140000` and one written as the same instant in
/// UTC get the same id, and selection compares keys, not strings. This
/// changed the id of every override once (`{uri}#20260609T120000Z` became
/// `{uri}#2026-06-09T14:00:00`), a change the owner accepted when ruling the
/// shared key form.
fn event_id_for(uri: &str, recurrence_id: Option<OccurrenceKey>) -> EventId {
    match recurrence_id {
        Some(recurrence_id) => EventId(format!("{uri}#{recurrence_id}")),
        None => EventId(uri.to_string()),
    }
}

/// Project the one VEVENT an event id addresses (see `select_block_index`):
/// with `instance` the override carrying that recurrence key, without it the
/// resource's master. Used by the direct `event_get` / `event_update` paths,
/// and the patch writer splices into the same VEVENT. An instance half that is
/// no key names no VEVENT.
pub(crate) fn event_from_ical(
    uri: String,
    calendar_id: CalendarId,
    etag: Option<String>,
    data: &str,
    instance: Option<&str>,
) -> Result<CalendarEvent, EventProjectionError> {
    let instance = instance
        .map(|instance| {
            instance
                .parse::<OccurrenceKey>()
                .map_err(|_| EventProjectionError::NoInstance)
        })
        .transpose()?;
    let mut blocks = parse_vevents(data)?;
    let zones = vtimezone::Zones::of(data);
    let keys = block_keys(&blocks, &zones)?;
    let index = select_block_index(&blocks, &keys, instance)?;
    let key = keys[index];
    let block = blocks.swap_remove(index);
    Ok(project_event(
        event_id_for(&uri, key),
        uri,
        calendar_id,
        etag,
        (data, &zones),
        block,
        key,
    ))
}

/// Project *every* VEVENT in a resource: the master plus each
/// recurrence override / cancellation. Each projected event carries its
/// own `RECURRENCE-ID` (in `recurrence.recurrence_id`) and `STATUS`, so
/// a `CANCELLED` override or a moved instance survives the range/search
/// listing instead of being discarded with the rest of the resource.
///
/// Override instances share the resource's native id but take a
/// recurrence-qualified `EventId` so they do not collide with the master
/// in a consumer index; `native_id` / provenance stay the resource uri.
///
/// A tokenizable resource that holds no VEVENT at all (a VTODO or
/// VJOURNAL sharing the collection, which is legal) yields no events
/// rather than a fabricated empty one: it is not a projection failure -
/// nothing is wrong with the resource and a retry cannot change the
/// outcome - so it belongs in neither the item lane nor `failed_ids`.
pub(crate) fn events_from_ical(
    uri: String,
    calendar_id: CalendarId,
    etag: Option<String>,
    data: &str,
) -> Result<Vec<CalendarEvent>, EventProjectionError> {
    let blocks = parse_vevents(data)?;
    let zones = vtimezone::Zones::of(data);
    let keys = block_keys(&blocks, &zones)?;
    Ok(blocks
        .into_iter()
        .zip(keys)
        .map(|(block, key)| {
            project_event(
                event_id_for(&uri, key),
                uri.clone(),
                calendar_id.clone(),
                etag.clone(),
                (data, &zones),
                block,
                key,
            )
        })
        .collect())
}

/// Give each event of one resource the end RFC 5545 section 3.6.1 implies when
/// its VEVENT states neither `DTEND` nor `DURATION`: a timed event ends at its
/// start, a DATE one a day later. For the range guard's comparison only.
/// `CalendarEvent::end` stays `None` for such a body in the projection, as its
/// shared contract says, so a patch echoing it leaves the stored end alone and
/// an all-day flip does not turn it into an end equal to the start. An end
/// that is present but unusable (an unresolvable `DURATION`, a malformed
/// `DTEND`) stays unknown. The events must come from one body
/// (`events_from_ical` of one resource); one from another is left alone.
pub(crate) fn fill_implied_ends(events: &mut [CalendarEvent]) {
    let Some(raw) = events.iter().find_map(|event| event.raw_ical.clone()) else {
        return;
    };
    let Ok(blocks) = parse_vevents(&raw) else {
        return;
    };
    let Ok(keys) = block_keys(&blocks, &vtimezone::Zones::of(&raw)) else {
        return;
    };
    for event in events.iter_mut().filter(|event| event.end.is_none()) {
        if event.raw_ical.as_deref() != Some(raw.as_str()) {
            continue;
        }
        let Ok(index) = select_block_index(&blocks, &keys, event.recurrence.recurrence_id) else {
            continue;
        };
        let states = |name: &str| blocks[index].props.iter().any(|prop| prop.name == name);
        if !states("DTSTART") || states("DTEND") || states("DURATION") {
            continue;
        }
        event.end = match event.start.kind() {
            bifrost_types::EventTimeKind::Date(date) => date.tomorrow().ok().map(|next| {
                EventTime::from_observed(
                    next.to_string(),
                    event.start.timezone().map(str::to_owned),
                )
            }),
            bifrost_types::EventTimeKind::Floating(_)
            | bifrost_types::EventTimeKind::Zoned(_)
            | bifrost_types::EventTimeKind::Offset(_) => Some(event.start.clone()),
            _ => None,
        };
    }
}

/// Put back the TZID label of every bound the projection handed out as a
/// resource-local offset (`resource_local_offset`), for the REPORT lane's
/// range guard only. That guard defers to the server's match for a TZID wall
/// clock, and a server may read an unknown TZID by something other than the
/// VTIMEZONE beside it (as floating, say); the offset spelling would turn the
/// meeting into an explicit instant the guard drops on. Run before
/// `fill_implied_ends`, so an implied end is the labelled start. The events
/// must come from one body, as for `fill_implied_ends`.
pub(crate) fn restore_resource_local_labels(events: &mut [CalendarEvent]) {
    let Some(raw) = events.iter().find_map(|event| event.raw_ical.clone()) else {
        return;
    };
    let Ok(blocks) = parse_vevents(&raw) else {
        return;
    };
    let zones = vtimezone::Zones::of(&raw);
    let Ok(keys) = block_keys(&blocks, &zones) else {
        return;
    };
    for event in events.iter_mut() {
        if event.raw_ical.as_deref() != Some(raw.as_str()) {
            continue;
        }
        let Ok(index) = select_block_index(&blocks, &keys, event.recurrence.recurrence_id) else {
            continue;
        };
        let block = &blocks[index];
        let start = block_start(block, &zones);
        let named = |name: &str| {
            block
                .props
                .iter()
                .filter(|prop| prop.name == name)
                .collect::<Vec<_>>()
        };
        let end = pick_datetime(&named("DTEND"))
            .map(|prop| event_time_from_property(prop, &zones))
            .or_else(|| {
                block
                    .props
                    .iter()
                    .find(|prop| prop.name == "DURATION")
                    .and_then(|prop| event_end_from_duration(&start, &prop.value, &zones))
            });
        if resource_local_offset(&start, &zones).is_some() {
            event.start = canonical_label(start);
        }
        if let Some(end) = end.filter(|end| resource_local_offset(end, &zones).is_some()) {
            event.end = Some(canonical_label(end));
        }
    }
}

/// Resolve every bound through the resource's own zone context under the
/// stored TZID. The consumer projection preserves that instant and carries
/// an offset or the definition itself when the name cannot preserve the
/// schedule (`consumer_bound`).
fn project_event(
    id: EventId,
    uri: String,
    calendar_id: CalendarId,
    etag: Option<String>,
    (data, zones): (&str, &vtimezone::Zones),
    block: VeventBlock,
    recurrence_id: Option<OccurrenceKey>,
) -> CalendarEvent {
    let reminders = reminders_from_valarms(&block.alarms);
    let props = Props(block.props);
    let uid = props.first("UID").map(ToString::to_string);
    let title = props.first("SUMMARY").map(unescape_text);
    let description = props.first("DESCRIPTION").map(unescape_text);
    let location = props.first("LOCATION").map(unescape_text);
    // A real-world emitter (Outlook bridges, some CalDAV servers) can send a
    // TZID DTSTART paired with a floating fallback DTSTART. caldata's typed
    // builder would reject that as a singleton conflict; tokenizing instead
    // lets us keep the event and pick the most specific candidate (VALUE=DATE
    // > TZID > UTC > floating) rather than blindly taking document order.
    let dtstart = pick_datetime(&props.all_with_name("DTSTART"));
    let dtend = pick_datetime(&props.all_with_name("DTEND"));
    let start = dtstart
        .map(|prop| event_time_from_property(prop, zones))
        .unwrap_or_else(default_time);
    let end = dtend
        .map(|prop| event_time_from_property(prop, zones))
        .or_else(|| {
            props
                .first("DURATION")
                .and_then(|duration| event_end_from_duration(&start, duration, zones))
        })
        .filter(|end| !end.value().is_empty());
    let organizer = props
        .first_with_name("ORGANIZER")
        .and_then(organizer_from_property);
    let attendees = props
        .all_with_name("ATTENDEE")
        .into_iter()
        .filter_map(attendee_from_property)
        .collect::<Vec<_>>();
    // The block's own DTSTART is the series clock its RDATE / EXDATE are put
    // on: those lines live on the master, whose start it is.
    let series = series_clock(&start, zones);
    let rdate = recurrence_dates::read(
        &props.0,
        recurrence_dates::DateProperty::Rdate,
        &series,
        zones,
    );
    let exdate = recurrence_dates::read(
        &props.0,
        recurrence_dates::DateProperty::Exdate,
        &series,
        zones,
    );
    let exdate_keys = exdate
        .values
        .into_iter()
        .filter_map(|value| match value {
            RecurrenceDate::Occurrence(key) => Some(key),
            _ => None,
        })
        .collect::<Vec<_>>();
    let aliased = shared_dates::aliased_keys(
        &series,
        shared_dates::rdate_keys(&rdate.values)
            .collect::<Vec<_>>()
            .iter()
            .chain(&exdate_keys),
    );
    // The shared model holds one rule and no exclusion rule. A second RRULE
    // (RFC 5545 leaves the set several make undefined, but other clients
    // still write them) or an EXRULE (deprecated, still met) means the rule
    // shown is not the series' whole schedule, so the read is marked and a
    // copy of it is refused as write input rather than written as the series.
    let unshown_rule =
        props.all_with_name("RRULE").len() > 1 || !props.all_with_name("EXRULE").is_empty();
    let recurrence = EventRecurrence {
        rrule: props.first("RRULE").map(ToString::to_string),
        incomplete: rdate.lost || exdate.lost || aliased || unshown_rule,
        rdate: rdate.values,
        exdate: exdate_keys,
        recurrence_id,
    };
    CalendarEvent {
        id,
        calendar_id: calendar_id.clone(),
        native_id: uri.clone(),
        uid,
        version: etag.map(|tag| {
            bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::CalDav,
                bifrost_types::ObjectType::CalendarEvent,
                tag,
            )
        }),
        provenance: CalendarProvenance {
            provider: ProtocolKind::CalDav,
            native: uri,
            calendar_native: Some(calendar_id.0),
        },
        title,
        description,
        location,
        start: consumer_bound(start, zones),
        end: end.map(|end| consumer_bound(end, zones)),
        status: event_status(props.first("STATUS")),
        availability: event_availability(props.first("TRANSP")),
        visibility: event_visibility(props.first("CLASS")),
        self_response: RsvpStatus::Unknown,
        organizer,
        attendees,
        reminders,
        recurrence,
        html_link: None,
        raw_ical: Some(data.to_string()),
    }
}

const CONTROL_CHARACTER: &str = "contains a control character";
const EMPTY_VALUE: &str = "is empty";

/// A value type with no escaping (RECUR, DATE-TIME, CAL-ADDRESS URI): any ASCII
/// control character, tab included, is refused, as is an empty value (`NAME:`
/// is not a valid content line for any of them).
fn plain_value<'a>(field: &'static str, value: &'a str) -> Result<&'a str, WriteError> {
    if value.is_empty() {
        return Err(WriteError {
            field,
            reason: EMPTY_VALUE,
        });
    }
    if value.chars().any(|ch| ch.is_ascii_control()) {
        return Err(WriteError {
            field,
            reason: CONTROL_CHARACTER,
        });
    }
    Ok(value)
}

pub(crate) fn create_to_ical(event: &EventCreate, uid: &str) -> Result<String, WriteError> {
    let mut lines = vec![
        "BEGIN:VCALENDAR".to_string(),
        "VERSION:2.0".to_string(),
        "PRODID:-//folknor//bifrost//EN".to_string(),
    ];
    // The VEVENT is built first so a zone the parameter writers refuse is
    // named by its parameter field ("start timezone") before the VTIMEZONE
    // block, which spells the same value as TEXT, sees it.
    let mut vevent = vec![
        "BEGIN:VEVENT".to_string(),
        format!("UID:{}", text_value("uid", uid)?),
    ];
    push_optional(&mut vevent, "SUMMARY", "title", event.title.as_deref())?;
    push_optional(
        &mut vevent,
        "DESCRIPTION",
        "description",
        event.description.as_deref(),
    )?;
    push_optional(
        &mut vevent,
        "LOCATION",
        "location",
        event.location.as_deref(),
    )?;
    let (zones, [start_name, end_name]) =
        vtimezone::Zones::for_create([event.start.timezone(), event.end.timezone()]).ok_or(
            WriteError {
                field: "timezone",
                reason: ZONE_DEFINITION,
            },
        )?;
    let bind = |time: &EventTime, name: Option<String>| {
        let time = name.map_or_else(|| time.clone(), |name| relabel(time.clone(), Some(name)));
        resolve_in(time, &zones)
    };
    let start = bind(&event.start, start_name);
    let end = bind(&event.end, end_name);
    let rule = parsed_write_rule(&event.recurrence)?;
    let wire = wire_clock(&start, &zones);
    let fixed = fallback_offset(&start, &wire, &zones)
        .filter(|_| {
            rule.as_ref().is_some_and(|rule| {
                !shared_dates::rule_survives_rekey(
                    rule,
                    &start,
                    &series_clock(&start, &zones),
                    &wire,
                )
            })
        })
        .map(|offset| FixedStart::allocate(offset, "", &zones, end.timezone()));
    push_written_start(&mut vevent, &start, &zones, fixed.as_ref())?;
    push_end_after(&mut vevent, &start, &end, &zones)?;
    vevent.push(format!("STATUS:{}", ical_event_status(event.status)));
    vevent.push(format!("TRANSP:{}", transparency(event.availability)));
    if let Some(classification) = classification(event.visibility) {
        vevent.push(format!("CLASS:{classification}"));
    }
    if let Some(organizer) = &event.organizer {
        vevent.push(organizer_to_line(organizer)?);
    }
    push_recurrence_on(
        &mut vevent,
        &event.recurrence,
        &start,
        &wire,
        &zones,
        fixed.as_ref(),
    )?;
    for attendee in &event.attendees {
        vevent.push(attendee_to_line(attendee)?);
    }
    push_vtimezones(&mut lines, event, [&start, &end], &zones, fixed.as_ref())?;
    lines.extend(vevent);
    lines.extend(["END:VEVENT".to_string(), "END:VCALENDAR".to_string()]);
    let body = fold_ical_lines(lines);
    // Checked on the body as the server will read it, through the VTIMEZONE
    // written beside the bounds. Resolved zones order by instant. A bare
    // component for an unknown zone orders by the wall clocks written.
    let end_written = (!end.value().is_empty()).then_some(&end);
    let written_start = fixed.as_ref().map(|fixed| fixed.label(&start));
    check_written_bounds(
        &body,
        0,
        Some(written_start.as_ref().unwrap_or(&start)),
        end_written,
        (&start, &end),
    )
    .map_err(|refusal| match refusal {
        BoundsRefusal::Write(error) => error,
        BoundsRefusal::Unreadable => UNORDERED,
    })
}

/// Why a patch could not be spliced into the resource the server returned.
///
/// The causes blame different parties, so they are kept apart rather than
/// collapsed into one message: the caller maps each to its own kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PatchError {
    /// A recurrence replacement on a resource carrying override VEVENTs. The
    /// shared recurrence model cannot rewrite those instances losslessly, so
    /// this is a request this client cannot express - `Unsupported`.
    RecurrenceOverride,
    /// A recurrence replacement on a resource whose recurrence did not all
    /// project: an RDATE / EXDATE value was dropped (an unresolvable TZID, a
    /// value type the property does not allow, a malformed member), or the
    /// master carries more than one RRULE where the shared model holds one, or
    /// any EXRULE. The replacement would delete or keep what was not read.
    /// Also used for a start move over kept recurrence values, and when a
    /// rule-only or end-only edit cannot safely express the requested change.
    /// `Unsupported`.
    UnrepresentableRecurrence,
    /// The body holds no complete VEVENT to splice into, or will not tokenize.
    ///
    /// Unreachable through `event_update` / `event_rsvp`, and so an internal
    /// invariant rather than the provider's fault: the event being patched was
    /// projected from this very body by `parse_vevents`, and the splice works
    /// from that same parse (see `BlockSpan`), so a body that projected an
    /// event always has the VEVENT it came from. It was reachable while the
    /// writer re-read the body with rules of its own, and every way it was
    /// reachable was the two readers disagreeing, not the server erring.
    NoSpliceableVevent,
    /// The event carries no source body to splice into. Unreachable: every
    /// event this crate patches came out of `project_event`, which always sets
    /// `raw_ical`. An internal invariant, never the server's fault or the
    /// caller's.
    MissingSourceBody,
    /// A value the patch would write cannot be put on the wire (see
    /// `WriteError`): a request fault, `Request(Malformed)`.
    Write(WriteError),
    /// The recurrence to write was copied from a read marked `incomplete`
    /// (see `refuse_partial_recurrence`; `event_create` refuses a marked
    /// create the same way). `Unsupported`, like the two
    /// recurrence refusals above, but about the input rather than the
    /// resource written over.
    PartialRecurrenceInput,
}

/// A recurrence write marked `incomplete` is refused before any I/O. Its
/// RRULE and RDATE / EXDATE lists are what a read could carry, not what the
/// series holds, and a replacement writes the master's whole recurrence from
/// them. The resource guard in `patch_to_ical` inspects the body being written
/// over, which may be complete: the copy replayed onto that series after its
/// dates were repaired, or onto another series, would delete the dates the
/// read lost, and an Outlook user would see cancelled meetings come back.
/// Google and JMAP refuse the same write. A caller changing the schedule sends
/// a recurrence it built, which is not marked incomplete; a caller changing
/// anything else leaves the recurrence out. A copied read with no rule and no
/// dates is no edit (`EventPatch::recurrence_write`) and never reaches here,
/// and `RecurrenceEdit::Clear` is never incomplete.
///
/// No echo is inferred, unlike Graph: two resources can project the same
/// incomplete recurrence over different hidden dates, so equal projections do
/// not prove the caller asked for the schedule already stored.
pub(crate) fn refuse_partial_recurrence(patch: &EventPatch) -> Result<(), PatchError> {
    if patch
        .recurrence_write()
        .is_some_and(|recurrence| recurrence.incomplete)
    {
        return Err(PatchError::PartialRecurrenceInput);
    }
    Ok(())
}

impl From<WriteError> for PatchError {
    fn from(error: WriteError) -> Self {
        Self::Write(error)
    }
}

pub(crate) fn patch_to_ical(
    current: &CalendarEvent,
    patch: &EventPatch,
) -> Result<String, PatchError> {
    let mut merged = patch_event(current, patch);
    // Every event this crate patches was projected by `project_event`, which
    // always sets `raw_ical`: the only callers hand in `current` straight from
    // `fetch_event_from_url`. The branch this replaces rebuilt the whole
    // resource from the model with `create_to_ical`, which would have silently
    // dropped every property, VALARM, VTIMEZONE and override VEVENT the model
    // does not carry, and PUT the result as a successful edit. It never ran;
    // if it ever could, refusing is the only safe answer.
    let Some(raw_ical) = current.raw_ical.as_deref() else {
        return Err(PatchError::MissingSourceBody);
    };
    // The same parse the projection ran, so the writer reads exactly the
    // VEVENTs, properties and lines the event was built from.
    let blocks = parse_vevents(raw_ical).map_err(|_| PatchError::NoSpliceableVevent)?;
    // The splice keeps every VTIMEZONE, so the body written is read by the same
    // definitions: the writer encodes through them too.
    let zones = vtimezone::Zones::of(raw_ical);
    // An override is a VEVENT carrying a top-level `RECURRENCE-ID`, the same
    // test `events_from_ical` applies when it mints an override's id - so one
    // nested inside a VALARM or a skipped component is not an override here
    // either.
    if patch.changes_recurrence() && blocks.iter().any(is_override_block) {
        return Err(PatchError::RecurrenceOverride);
    }
    // The VEVENT `event_from_ical` projected, by the same selection: the event
    // carries the `RECURRENCE-ID` of the override it was read from, and none
    // when it is the master.
    let keys = block_keys(&blocks, &zones).map_err(|_| PatchError::NoSpliceableVevent)?;
    let target = select_block_index(&blocks, &keys, current.recurrence.recurrence_id)
        .map_err(|_| PatchError::NoSpliceableVevent)?;
    let master = blocks.get(target).ok_or(PatchError::NoSpliceableVevent)?;
    let rule_edit = patch.rule_edit();
    let end_edit = patch.end_edit();
    let stored_rule = if rule_edit.is_some() || end_edit.is_some() {
        let first = master
            .props
            .iter()
            .zip(&master.span.prop_lines)
            .find(|(prop, _)| prop.name.eq_ignore_ascii_case("RRULE"));
        // A user editing a repeat rule or cutoff expects existing exceptions
        // to survive. Inspect the stored lines even when projection lost them.
        if holds_unmodelled_rule(master) {
            return Err(PatchError::UnrepresentableRecurrence);
        }
        let touches_start = patch.start.is_some() || patch.is_all_day.is_some();
        if (end_edit.is_some() && (touches_start || first.is_none()))
            || (touches_start
                && master
                    .props
                    .iter()
                    .any(|prop| matches!(prop.name.as_str(), "RDATE" | "EXDATE")))
        {
            return Err(PatchError::UnrepresentableRecurrence);
        }
        first
    } else {
        None
    };
    let master_start = block_start(master, &zones);
    let master_series = series_clock(&master_start, &zones);
    // Each bound is bound to the clock its own stored line spells (see
    // `bind_to_stored`): a start to `DTSTART`'s TZID, an end to `DTEND`'s, or
    // to `DTSTART`'s when the end is a `DURATION` from it. The stored event and
    // the merged one are bound alike, so echo checks and series clocks compare
    // the clocks the wire carries. A caller's fresh bound then gets the
    // instant the resource's definition gives it, as a projected one already
    // carries, so the pair orders by instant and an unchanged end compares
    // equal to the stored one.
    let stored_start_tzid = master_start.timezone().map(str::to_owned);
    let stored_end_tzid = match pick_datetime(
        &master
            .props
            .iter()
            .filter(|prop| prop.name == "DTEND")
            .collect::<Vec<_>>(),
    ) {
        Some(dtend) => dtend.text_param("TZID"),
        None => stored_start_tzid.clone(),
    };
    let bind_start = |time| {
        resolve_in(
            bind_to_stored(time, stored_start_tzid.as_deref(), current.start.timezone()),
            &zones,
        )
    };
    let bind_end = |time| {
        resolve_in(
            bind_to_stored(
                time,
                stored_end_tzid.as_deref(),
                current.end.as_ref().and_then(EventTime::timezone),
            ),
            &zones,
        )
    };
    // The stored start is the line itself, not its projection: a
    // resource-local fixed zone is handed out as an offset time
    // (`resource_local_offset`), and an echo or a kept-start recurrence write
    // is judged against the clock the line spells. The projection compared
    // as an explicit instant would take a same-instant UTC restatement for
    // an echo and keep the old line.
    let current_start = master_start.clone();
    let current_end = current.end.clone().map(bind_end);
    merged.start = bind_start(merged.start);
    merged.end = bind_end(merged.end);
    // A projected definition is safe to echo on its own resource. Copying it
    // into a different resource uses create, where the zone can be installed
    // without changing the meaning of any retained TZID references.
    for (field, bound) in [("start", &merged.start), ("end", &merged.end)] {
        if bound.timezone().is_some_and(vtimezone::is_copy_label) {
            return Err(PatchError::Write(WriteError {
                field,
                reason: ZONE_DEFINITION,
            }));
        }
    }
    // A replacement is built from the projected RRULE and RDATE / EXDATE
    // lists, so a value the reader had to drop, or an RRULE past the first
    // (the shared model holds one; RFC 5545 deprecates several and leaves the
    // set they make undefined, but other clients still write them), would be
    // deleted by it. See `recurrence_dates` for why that is refused rather
    // than written. An EXRULE is refused too: the splice does not name it, so
    // a `Set` would silently inherit another client's exclusion rule and a
    // `Clear` would leave it on a one-off meeting, and deleting it instead
    // would make it the one unmodelled schedule line a whole-schedule write
    // drops while a second RRULE is refused. An Outlook user gets the honest
    // "cannot edit this series here" rather than a schedule they did not set.
    // This guards the body the writer inspected, and both write
    // paths replace only that body: in place under its validator, and after a
    // MOVE only when the destination still reads byte-identical to it.
    if patch.recurrence_write().is_some()
        && (holds_unmodelled_rule(master)
            || [
                recurrence_dates::DateProperty::Rdate,
                recurrence_dates::DateProperty::Exdate,
            ]
            .into_iter()
            .any(|property| {
                recurrence_dates::read(&master.props, property, &master_series, &zones).dropped
            }))
    {
        return Err(PatchError::UnrepresentableRecurrence);
    }

    let mut replacements = Vec::new();
    let mut replace_names = Vec::new();
    if patch.title.is_some() {
        push_optional(
            &mut replacements,
            "SUMMARY",
            "title",
            merged.title.as_deref(),
        )?;
        replace_names.push("SUMMARY");
    }
    if patch.description.is_some() {
        push_optional(
            &mut replacements,
            "DESCRIPTION",
            "description",
            merged.description.as_deref(),
        )?;
        replace_names.push("DESCRIPTION");
    }
    if patch.location.is_some() {
        push_optional(
            &mut replacements,
            "LOCATION",
            "location",
            merged.location.as_deref(),
        )?;
        replace_names.push("LOCATION");
    }
    // A start restated as stored keeps its line (see `start_is_echo`), and an
    // `is_all_day` naming the mode the event already has changes neither
    // bound, so neither is re-encoded.
    let start_echo = start_is_echo(&current_start, &merged.start, &zones);
    let mode_flip = patch
        .is_all_day
        .is_some_and(|all_day| all_day != current.start.is_all_day());
    // An absent start on a mode-only patch is a stored omission. An explicit
    // empty start still goes through the writer's validation.
    let start_written = (patch.start.is_some() || patch.is_all_day.is_some())
        && !start_echo
        && (patch.start.is_some() || !merged.start.value().is_empty());
    let wire = wire_clock(&merged.start, &zones);
    let fixed = if let Some(offset) = start_written
        .then(|| fallback_offset(&merged.start, &wire, &zones))
        .flatten()
    {
        let keys = series_clock(&merged.start, &zones);
        let fails_utc = |rule: &RecurrenceRule| {
            !shared_dates::rule_survives_rekey(rule, &merged.start, &keys, &wire)
        };
        let needs_fixed = if let Some(rule) = rule_edit {
            fails_utc(rule)
        } else if patch.recurrence_write().is_some() {
            parsed_write_rule(&merged.recurrence)?
                .as_ref()
                .is_some_and(fails_utc)
        } else if master_series.same_clock(&wire)
            && current_start.instant() == merged.start.instant()
            && current_start.is_all_day() == merged.start.is_all_day()
        {
            // This spelling writes the stored UTC basis at the same instant.
            false
        } else {
            let mut needs_fixed = false;
            let mut non_utc_cutoff = false;
            for prop in master.props.iter().filter(|prop| prop.name == "RRULE") {
                let rule = prop
                    .value
                    .parse::<RecurrenceRule>()
                    .map_err(|_| PatchError::UnrepresentableRecurrence)?;
                needs_fixed |= fails_utc(&rule);
                non_utc_cutoff |= rule.until().is_some_and(|until| {
                    !matches!(until, RecurrenceUntil::DateTime { utc: true, .. })
                });
            }
            // A kept cutoff belongs to the old schedule. A local cutoff
            // also cannot be carried unchanged under the new TZID.
            if needs_fixed && non_utc_cutoff {
                return Err(PatchError::UnrepresentableRecurrence);
            }
            needs_fixed
        };
        needs_fixed.then(|| FixedStart::allocate(offset, raw_ical, &zones, merged.end.timezone()))
    } else {
        None
    };
    if start_written {
        push_written_start(&mut replacements, &merged.start, &zones, fixed.as_ref())?;
        replace_names.push("DTSTART");
    }
    // An end echoed back unchanged over an unchanged start, on a body that
    // states its end as a DURATION, is left as the DURATION: rewriting it as
    // DTEND would stop a nominal day following DST in later occurrences of a
    // series.
    let states_duration = !master
        .props
        .iter()
        .any(|prop| prop.name.eq_ignore_ascii_case("DTEND"))
        && master
            .props
            .iter()
            .any(|prop| prop.name.eq_ignore_ascii_case("DURATION"));
    let duration_kept = states_duration
        && current_end.as_ref() == Some(&merged.end)
        && (current_start == merged.start || start_echo);
    let mut end_written = false;
    if patch.end.is_some() || mode_flip {
        // An empty end is "not stated", and it leaves the stored DTEND and
        // DURATION exactly as they are: the projection yields no end for a
        // body with no DTEND and no DURATION, and ALSO for a DURATION it
        // cannot resolve, so neither an echoed `None` (merged here as the
        // empty time) nor an explicit empty end may delete either.
        if !merged.end.value().is_empty() && !duration_kept {
            push_end_after(&mut replacements, &merged.start, &merged.end, &zones)?;
            replace_names.extend(["DTEND", "DURATION"]);
            end_written = true;
        }
    }
    if let Some(status) = patch.status {
        replacements.push(format!("STATUS:{}", ical_event_status(status)));
        replace_names.push("STATUS");
    }
    if patch.availability.is_some() {
        replacements.push(format!("TRANSP:{}", transparency(merged.availability)));
        replace_names.push("TRANSP");
    }
    if patch.visibility.is_some() {
        if let Some(classification) = classification(merged.visibility) {
            replacements.push(format!("CLASS:{classification}"));
        }
        replace_names.push("CLASS");
    }
    if patch.changes_recurrence() {
        // The recurrence lines are written on the clock of the `DTSTART` the
        // body will carry. A patch that does not rewrite it keeps the stored
        // line, so its clock is the stored start's: a legacy
        // `DTSTART:20260601T003000+0100` stays on +01:00, and checking the
        // rule against the UTC clock this writer would put a NEW start on
        // refused a `BYDAY=MO` rule that expands exactly as written.
        // An echoed start keeps the stored line, so the rule is anchored on
        // the stored start too, not on the echo's spelling of it (a legacy
        // Monday 00:30+01:00 echoed as Sunday 23:30Z).
        let (written_clock, anchor) = if start_written {
            (&wire, &merged.start)
        } else {
            (&master_series, &current_start)
        };
        if let Some(rule) = rule_edit {
            let fixed_clock = fixed.as_ref().map(FixedStart::clock);
            let keys = fixed_clock
                .clone()
                .unwrap_or_else(|| series_clock(anchor, &zones));
            let clock = fixed_clock.as_ref().unwrap_or(written_clock);
            refuse_unsynchronized_rule(rule, anchor, clock)?;
            let text = rule_text_on_clock(rule, anchor, &keys, clock, true)?;
            replacements.push(format!("RRULE:{}", plain_value("recurrence rrule", &text)?));
            replace_names.push("RRULE");
        } else if let Some(end) = end_edit {
            let (prop, &line_number) = stored_rule.ok_or(PatchError::UnrepresentableRecurrence)?;
            let rule = end
                .applied_to(&prop.value)
                .map_err(|_| PatchError::UnrepresentableRecurrence)?;
            let text = rule_text_on_clock(&rule, anchor, written_clock, written_clock, true)?;
            let line = LineReader::from_slice(raw_ical.as_bytes())
                .flatten()
                .find(|line| line.number() == line_number)
                .ok_or(PatchError::NoSpliceableVevent)?;
            let header = line
                .as_str()
                .strip_suffix(&prop.value)
                .filter(|header| header.ends_with(':'))
                .ok_or(PatchError::NoSpliceableVevent)?;
            replacements.push(format!("{header}{text}"));
            replace_names.push("RRULE");
        } else {
            push_recurrence_on(
                &mut replacements,
                &merged.recurrence,
                anchor,
                written_clock,
                &zones,
                fixed.as_ref(),
            )?;
            replace_names.extend(["RRULE", "RDATE", "EXDATE", "RECURRENCE-ID"]);
        }
    }
    let mut removed = master
        .props
        .iter()
        .zip(&master.span.prop_lines)
        .filter(|(prop, _)| {
            replace_names
                .iter()
                .any(|replace| prop.name.eq_ignore_ascii_case(replace))
        })
        .map(|(_, line)| *line)
        .collect::<Vec<_>>();
    let mut edited = Vec::new();
    if patch.attendees.is_some() {
        let mut pending = merged.attendees.iter().map(Some).collect::<Vec<_>>();
        let mut raw_lines = LineReader::from_slice(raw_ical.as_bytes()).flatten();
        for (prop, &number) in master.props.iter().zip(&master.span.prop_lines) {
            if prop.name != "ATTENDEE" {
                continue;
            }
            // A row that never projected was outside the caller's edit.
            let Some(stored) = attendee_from_property(prop) else {
                continue;
            };
            let Some(slot) = pending
                .iter_mut()
                .find(|slot| slot.is_some_and(|attendee| attendee.address == stored.address))
            else {
                removed.push(number);
                continue;
            };
            let attendee = slot.take().expect("matched attendee");
            if *attendee != stored {
                let raw = raw_lines
                    .find(|line| line.number() == number)
                    .ok_or(PatchError::NoSpliceableVevent)?;
                edited.push((
                    number,
                    attendee_edit(raw.as_str(), &prop.value, &stored, attendee)?,
                ));
            }
        }
        for attendee in pending.into_iter().flatten() {
            replacements.push(attendee_to_line(attendee)?);
        }
    }

    let insert_at = master.span.first_nested.unwrap_or(master.span.end);
    let mut body = splice_lines(raw_ical, insert_at, &removed, replacements, &edited)
        .ok_or(PatchError::NoSpliceableVevent)?;
    // Both the move and bounds checks must read the generated clock from
    // the resource itself, including a local label absent from the tz database.
    if let Some(component) = fixed.as_ref().and_then(FixedStart::component) {
        let insert_at = calendar_child_line(&body).ok_or(PatchError::NoSpliceableVevent)?;
        body = splice_lines(&body, insert_at, &[], component, &[])
            .ok_or(PatchError::NoSpliceableVevent)?;
    }
    // Overrides and RDATE / EXDATE lines are kept verbatim, but they are read
    // on the master's `DTSTART` clock and in its date-or-time mode, so an edit
    // that changes either changes what every kept value means: an exclusion
    // written `20260609T090000Z` names 09:00 of a UTC series and 11:00 once
    // the series is on Oslo time, so the excluded meeting comes back; an
    // override can land on no key, on another override's, or on a key a held
    // id no longer selects; a timed identifier never matches a date slot.
    // Rewriting them is a recurrence replacement this patch does not carry,
    // so such an edit is refused while any of them is kept, rather than
    // written. A move on the same clock is refused too: the kept values still
    // name the old time, so a 09:00 exclusion on a series moved to 10:00 names
    // no meeting and the cancelled one comes back, and a 09:00 override is
    // orphaned. Shifting them by the move's delta would be a guess (keys are
    // not all occurrence-aligned, and override ids are held by consumers); an
    // Outlook user moving a series expects its exceptions to stay on the
    // meetings they were made on, which only the caller can say, so the
    // caller restates the recurrence with the move, as on JMAP (a resource
    // with override VEVENTs refuses a recurrence replacement outright, so
    // such a series cannot be moved through a patch at all). A kept rule
    // `UNTIL` is an inclusive cutoff written for the old start, so a later
    // start can drop the last meeting, and a kept EXRULE is refused for the
    // same reason as an EXDATE. Only a start that lands where it
    // stood, however spelled, passes this guard. This deliberately refuses some harmless
    // moves too (a weekly series advanced by exactly a week, an RDATE that
    // still adds its own meeting): proving a kept value still does its job
    // needs an expansion this writer does not do.
    if start_written {
        let after = parse_vevents(&body).map_err(|_| PatchError::NoSpliceableVevent)?;
        let written_zones = fixed.as_ref().map(|_| vtimezone::Zones::of(&body));
        let written_zones = written_zones.as_ref().unwrap_or(&zones);
        if !master_unmoved((&blocks, &zones), (&after, written_zones))
            && (keeps_recurrence_values(&after, patch) || keeps_rule_until(&after, patch))
        {
            return Err(PatchError::UnrepresentableRecurrence);
        }
    }
    // A start moved under a kept RRULE onto a date the rule does not select
    // (a `BYDAY=MO` series moved to a Tuesday) leaves an RRULE / DTSTART
    // pair RFC 5545 leaves undefined, so the move is refused on `start` as
    // the caller's malformed request, as every provider refuses it; an
    // Outlook user moving a series onto another weekday restates the
    // pattern. Judged on the clock each DTSTART is written in, and only
    // where the stored start was itself on the pattern, so a series already
    // held unsynchronized is not refused for what it held. After the
    // kept-values guard above, which refuses any move over kept data first.
    if start_written && !patch.changes_recurrence() {
        let written_clock = fixed.as_ref().map(FixedStart::clock);
        let written_clock = written_clock.as_ref().unwrap_or(&wire);
        for prop in master.props.iter().filter(|prop| prop.name == "RRULE") {
            let Ok(rule) = prop.value.parse::<RecurrenceRule>() else {
                continue;
            };
            if rule_misses_start(&rule, &merged.start, written_clock)
                && !rule_misses_start(&rule, &current_start, &master_series)
            {
                return Err(PatchError::Write(START_OFF_PATTERN));
            }
        }
    }
    // Only an edit that wrote a bound is checked: a rename or an attendee
    // change on an invitation whose zone definition this crate cannot
    // evaluate, or whose stored bounds are already odd, is not refused or
    // rewritten for what it never touched. A kept DURATION runs from the
    // start as written, so a moved 12:00 + PT1H meeting is not ordered against
    // its stale projected end.
    let body = if !start_written && !end_written {
        body
    } else {
        let written_start = fixed.as_ref().map(|fixed| fixed.label(&merged.start));
        check_written_bounds(
            &body,
            target,
            start_written.then_some(written_start.as_ref().unwrap_or(&merged.start)),
            end_written.then_some(&merged.end),
            (&merged.start, &merged.end),
        )
        .map_err(|refusal| match refusal {
            BoundsRefusal::Write(error) => PatchError::Write(error),
            BoundsRefusal::Unreadable => PatchError::NoSpliceableVevent,
        })?
    };
    define_written_zones(body, target, &replace_names)
}

/// Give every zone this patch wrote a bound or recurrence value under a
/// VTIMEZONE when the body has none of that spelling, as RFC 5545 section
/// 3.2.19 requires: a start dragged from Oslo to `America/New_York` must not
/// leave a server that does not know the name reading it by a guess.
///
/// Only names on properties this patch emitted and that survived the
/// written-bounds check count (a `DTEND` it removed defines nothing), so an
/// attendee-only edit or an RSVP never touches the zone context. Every guard
/// above ran under the source context, where an undefined name already falls
/// through to the tz database; the component added here carries exactly the
/// tz database's transitions over every date ANY property of the resource
/// spells under that name (overrides, recurrence lists, period and duration
/// ends), with a hundred years past the latest of them (and any `UNTIL`), so
/// the body reads the same instants with it as without it. That is verified,
/// not assumed: the resource is projected before and after, and a change is
/// refused `ZONE_DEFINITION`. Past the reach a server trusting the component
/// reads its last offset, the approximation create records too.
///
/// A name the tz database does not know gets the bare component create writes:
/// it names the zone for a server that resolves it itself. That is a
/// compatibility choice, not a portable definition; refusing it would let an
/// event be created in a zone no bound could later be moved into. A VTIMEZONE
/// the body already carries for the name, bare or not, is left as it is: it is
/// what the server reads every existing reference by.
fn define_written_zones(
    body: String,
    target: usize,
    replace_names: &[&str],
) -> Result<String, PatchError> {
    let blocks = parse_vevents(&body).map_err(|_| PatchError::NoSpliceableVevent)?;
    let block = blocks.get(target).ok_or(PatchError::NoSpliceableVevent)?;
    let zones = vtimezone::Zones::of(&body);
    let mut names: Vec<String> = Vec::new();
    // Every property of these names in the target VEVENT is one this patch
    // wrote: the splice removed each stored one it replaced.
    for prop in block.props.iter().filter(|prop| {
        ["DTSTART", "DTEND", "RDATE", "EXDATE"]
            .iter()
            .any(|name| prop.name == *name && replace_names.contains(name))
    }) {
        if let Some(tzid) = prop.text_param("TZID").filter(|tzid| !tzid.is_empty())
            && !zones.defines(&tzid)
            && !names.contains(&tzid)
        {
            names.push(tzid);
        }
    }
    if names.is_empty() {
        return Ok(body);
    }
    let mut components = Vec::new();
    for name in &names {
        let text = text_value("vtimezone tzid", name).map_err(PatchError::Write)?;
        match known_zone(Some(name)) {
            Some(zone) => {
                let (floor, ceiling) = zone_reference_coverage(&blocks, name);
                components.extend(vtimezone_component(&text, &zone, floor, ceiling));
            }
            None => components.extend([
                "BEGIN:VTIMEZONE".to_string(),
                format!("TZID:{text}"),
                "END:VTIMEZONE".to_string(),
            ]),
        }
    }
    let insert_at = calendar_child_line(&body).ok_or(PatchError::NoSpliceableVevent)?;
    let defined = splice_lines(&body, insert_at, &[], components, &[])
        .ok_or(PatchError::NoSpliceableVevent)?;
    if projected_times(&body) != projected_times(&defined) {
        return Err(PatchError::Write(WriteError {
            field: "start",
            reason: ZONE_DEFINITION,
        }));
    }
    Ok(defined)
}

/// One VEVENT's id (its recurrence key), bounds and recurrence values.
type ProjectedTimes = (EventId, EventTime, Option<EventTime>, EventRecurrence);

/// What a zone definition can change about a resource's projection: each
/// VEVENT's id (its recurrence key), bounds and recurrence values.
fn projected_times(body: &str) -> Option<Vec<ProjectedTimes>> {
    let events = events_from_ical(String::new(), CalendarId(String::new()), None, body).ok()?;
    Some(
        events
            .into_iter()
            .map(|event| (event.id, event.start, event.end, event.recurrence))
            .collect(),
    )
}

/// The instants a VTIMEZONE added for `tzid` must cover: from before the
/// earliest date any VEVENT property spells under it (a `DTSTART` with a
/// `DURATION` reaching to the end that duration names, a period to its end)
/// to a hundred years past the latest of those and of any rule's `UNTIL`.
fn zone_reference_coverage(blocks: &[VeventBlock], tzid: &str) -> (Timestamp, Timestamp) {
    let date_of = |text: &str| {
        text.get(..8)
            .and_then(|digits| civil::Date::strptime("%Y%m%d", digits).ok())
    };
    let past = |date: civil::Date, duration: &str| {
        let duration = shared_dates::RfcDuration::parse(duration.trim_start_matches('+'))?;
        let days = duration
            .days
            .saturating_add(duration.exact.as_secs().abs() / 86_400)
            .saturating_add(1);
        // An end past what a date holds saturates: the definition then runs
        // to the end of time rather than stopping short of a real end.
        Some(
            days.checked_mul(86_400)
                .and_then(|seconds| {
                    date.checked_add(jiff::SignedDuration::from_secs(seconds))
                        .ok()
                })
                .unwrap_or(civil::Date::MAX),
        )
    };
    let mut dates: Vec<civil::Date> = Vec::new();
    // Recurrence values and override keys are converted onto the clock of the
    // series start whatever their own line names (a UTC `RDATE` beside a New
    // York start is a New York key), so once a start is on this zone every
    // date-valued line of the resource counts.
    let series_on_zone = blocks.iter().any(|block| {
        block
            .props
            .iter()
            .any(|prop| prop.name == "DTSTART" && prop.text_param("TZID").as_deref() == Some(tzid))
    });
    for block in blocks {
        let duration = block
            .props
            .iter()
            .find(|prop| prop.name == "DURATION")
            .map(|prop| prop.value.as_str());
        for prop in &block.props {
            if prop.name == "RRULE" {
                // The shared parser, so a lowercase `until` is read too. The
                // last occurrence ends a `DURATION` past it.
                let until = prop
                    .value
                    .parse::<bifrost_types::calendar::RecurrenceRule>()
                    .ok()
                    .and_then(|rule| rule.until())
                    .and_then(until_date);
                if let Some(until) = until {
                    dates.push(until);
                    dates.extend(duration.and_then(|duration| past(until, duration)));
                }
                continue;
            }
            let converted = series_on_zone
                && ["DTSTART", "DTEND", "RDATE", "EXDATE", "RECURRENCE-ID"]
                    .contains(&prop.name.as_str());
            if !converted && prop.text_param("TZID").as_deref() != Some(tzid) {
                continue;
            }
            // Trimmed as the recurrence reader trims each member.
            for item in prop.value.split(',').map(str::trim) {
                let (start, end) = match item.split_once('/') {
                    Some((start, end)) => (start.trim(), Some(end.trim())),
                    None => (item, None),
                };
                let Some(start) = date_of(start) else {
                    continue;
                };
                dates.push(start);
                match end {
                    Some(end) => dates.extend(date_of(end).or_else(|| past(start, end))),
                    None if prop.name == "DTSTART" => {
                        dates.extend(duration.and_then(|duration| past(start, duration)));
                    }
                    None => {}
                }
            }
        }
    }
    let at_midnight = |date: civil::Date| {
        Offset::UTC
            .to_timestamp(date.to_datetime(civil::Time::midnight()))
            .ok()
    };
    let floor = dates
        .iter()
        .min()
        .copied()
        .and_then(at_midnight)
        .and_then(|at| at.checked_sub(VTIMEZONE_MARGIN).ok())
        .unwrap_or(Timestamp::MIN);
    let ceiling = dates
        .iter()
        .max()
        .copied()
        .and_then(at_midnight)
        .and_then(|at| at.checked_add(VTIMEZONE_OPEN_SERIES).ok())
        .unwrap_or(Timestamp::MAX);
    (floor, ceiling)
}

/// The line of the first component directly inside the top-level VCALENDAR,
/// where a VTIMEZONE is added: before it, at the level RFC 5545 puts it.
fn calendar_child_line(body: &str) -> Option<usize> {
    let mut depth = 0_usize;
    for line in LineReader::from_slice(body.as_bytes()) {
        let line = line.ok()?;
        let number = line.number();
        let mut parser = ContentLineParser::from_slice(line.as_str().as_bytes());
        let Some(Ok(content)) = parser.next() else {
            continue;
        };
        if content.name == "BEGIN" {
            if depth == 1 {
                return Some(number);
            }
            depth += 1;
        } else if content.name == "END" {
            depth = depth.checked_sub(1)?;
        }
    }
    None
}

/// Whether the master's start in `after` stands where it stood in `before`:
/// the same reading of its `DTSTART`, or the same wall clock on the same
/// series clock in the same date-or-time mode at the same resolved instant
/// (a tolerated `TZID=...:...Z` line reads its wall clock at another
/// instant), however it is spelled. A named `Etc/UTC` and a bare `Z` are
/// different clocks here, so restating one as the other is refused over kept
/// values: the resource's own definition of the name could differ. A start
/// whose wall clock cannot be read is never proven unmoved unless it reads
/// identically, and a resource with no master in either body has no series
/// to move.
fn master_unmoved(
    (before, old_zones): (&[VeventBlock], &vtimezone::Zones),
    (after, new_zones): (&[VeventBlock], &vtimezone::Zones),
) -> bool {
    let master = |blocks: &[VeventBlock], zones: &vtimezone::Zones| {
        blocks
            .iter()
            .find(|block| !is_override_block(block))
            .map(|block| block_start(block, zones))
    };
    match (master(before, old_zones), master(after, new_zones)) {
        (None, None) => true,
        (Some(old), Some(new)) => {
            old == new
                || (old.is_all_day() == new.is_all_day()
                    && old.local_datetime().is_some()
                    && old.local_datetime() == new.local_datetime()
                    && old.resolved_instant() == new.resolved_instant()
                    && series_clock(&old, old_zones).same_clock(&series_clock(&new, new_zones)))
        }
        _ => false,
    }
}

/// Whether the master keeps an `RRULE` with an `UNTIL` the patch does not
/// restate. The cutoff is a value written for the old start: a weekly 09:00Z
/// series moved to 10:00Z under `UNTIL=...T090000Z` silently loses its last
/// meeting.
fn keeps_rule_until(blocks: &[VeventBlock], patch: &EventPatch) -> bool {
    !patch.changes_recurrence()
        && blocks
            .iter()
            .filter(|block| !is_override_block(block))
            .flat_map(|block| &block.props)
            .filter(|prop| prop.name.eq_ignore_ascii_case("RRULE"))
            .any(|prop| {
                prop.value.split(';').any(|part| {
                    part.split_once('=')
                        .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case("UNTIL"))
                })
            })
}

/// `time` named by the TZID its stored line spells, when its own label is
/// that line's canonical name: the label the projection handed out. A patch
/// naming the canonical label of the event's own clock is read as keeping that
/// clock, because the projection gives the consumer exactly that label for
/// it, and an Outlook user editing a meeting's time does not mean to change
/// its zone; a resource storing `W. Europe Standard Time` therefore keeps it,
/// and its VTIMEZONE of that name, rather than gaining a `TZID=Europe/Berlin`
/// nothing in the body defines. Any other label is written as given. The
/// consequence is that a patch cannot switch such a bound to the tz
/// database's `Europe/Berlin` under the same label; a different label is
/// needed to say that. The attached instant, if any, is kept: the projected
/// one was read through the stored line's definition.
fn bind_to_stored(time: EventTime, stored: Option<&str>, projected: Option<&str>) -> EventTime {
    let (Some(label), Some(stored)) = (time.timezone(), stored) else {
        return time;
    };
    // Only the projected label itself: a caller naming another spelling the
    // body defines (`W. Europe Standard Time` beside a stored
    // `Europe/Berlin`) names that definition, however it canonicalises.
    if label == stored || (Some(label) != projected && label != canonical_tzid(stored)) {
        return time;
    }
    let stored = stored.to_owned();
    relabel(time, Some(stored))
}

/// `time` under another zone label, keeping the instant a zoned wall clock
/// carries (`EventTime::with_timezone` drops it, since a changed label
/// reinterprets the wall clock; here the label is a spelling of one clock).
fn relabel(time: EventTime, timezone: Option<String>) -> EventTime {
    if time.timezone() == timezone.as_deref() {
        return time;
    }
    match (time.kind(), time.resolved_instant(), timezone.as_deref()) {
        (bifrost_types::EventTimeKind::Zoned(local), Some(at), Some(name)) if !name.is_empty() => {
            EventTime::zoned_at(local, name, at)
        }
        _ => time.with_timezone(timezone),
    }
}

/// Present a resource-local fixed zone as an offset and a redefined changing
/// zone with its portable CalDAV definition. Other labels are canonicalized.
fn consumer_bound(time: EventTime, zones: &vtimezone::Zones) -> EventTime {
    match resource_local_offset(&time, zones) {
        Some(offset) => offset,
        None => {
            let label = time
                .timezone()
                .zip(time.resolved_instant())
                .and_then(|(name, at)| zones.copy_label(name, at));
            match label {
                Some(label) => relabel(time, Some(label)),
                None => canonical_label(time),
            }
        }
    }
}

/// A zoned bound whose TZID the tz database does not know, read through a
/// definition of the resource's own that keeps one constant offset, as the
/// zoneless offset time of the same wall clock (`00:30` under a `+0530`
/// `Bifrost-Fixed-1` is `00:30+05:30`).
///
/// Such a label means something only inside the resource that defines it: the
/// `Bifrost-Fixed-N` name this crate allocates for a fractional or colliding
/// offset, or another client's custom fixed zone. Handed out by name, it could
/// not be copied: a create from the read-back fields has no definition for it,
/// writes the bare component an unknown name gets, and no reader can place the
/// start (beside a UTC end it is refused as unordered). An Outlook user
/// copying a meeting expects the copy at the same times on the same days, so
/// the bound is projected as the offset the definition states, which every
/// writer here takes as it is: a create puts it on UTC when its rule keeps its
/// days there and on a generated fixed zone otherwise, and a patch of this
/// same resource echoes it against the stored line (`start_is_echo`). The
/// recurrence keys stay on the same wall clock, since the offset is constant.
///
/// A tz-database name the resource redefines with one constant offset is
/// handed out the same way unless the tz database keeps that offset from the
/// bound onward (`tzdb_keeps_offset_from`). The label is an input to every
/// reading of the event, not just a display name: a consumer expanding the
/// rule under `Europe/Oslo`, and a create copying the series (which reads the
/// name by the tz database, `create_to_ical`), would put the summer
/// occurrences of a series the resource defines at a fixed `+0100` an hour
/// from where the server puts them. An Outlook user expects the meetings at
/// their scheduled times, so the exact offset wins over the name; the stored
/// line keeps the TZID, and a patch echo of the offset keeps it
/// (`start_is_echo`). The test is from the bound onward, not over all time,
/// so a definition this crate wrote itself (a finite transition table, which
/// reads as constant for `Asia/Kolkata`, whose tz-database history is not)
/// keeps its label and a zone insertion does not see the bound change.
///
/// Changing definitions need the whole clock. The consumer bound can carry
/// it in a CalDAV copy label instead (see `vtimezone::Zones::copy_label`).
///
/// The time-range REPORT lane's guard judges the labelled form
/// (`restore_resource_local_labels`), deferring to the server's match as for
/// any TZID wall clock.
fn resource_local_offset(time: &EventTime, zones: &vtimezone::Zones) -> Option<EventTime> {
    let bifrost_types::EventTimeKind::Zoned(_) = time.kind() else {
        return None;
    };
    let name = time.timezone().filter(|name| !name.is_empty())?;
    let offset = constant_offset(&zones.zone(name)?)?;
    let at = time.resolved_instant()?;
    if let Some(tzdb) = known_zone(Some(name))
        && tzdb_keeps_offset_from(&tzdb, offset, at)
    {
        return None;
    }
    // A timestamp's display spells the offset `+HH:MM` but rounds a seconds
    // part to the minute, which would move the bound; `Offset`'s own display
    // keeps it (`+05:30:15`).
    let value = if offset.seconds() % 60 == 0 {
        at.display_with_offset(offset).to_string()
    } else {
        format!("{}{offset}", offset.to_datetime(at))
    };
    EventTime::parse(value, None)
        .ok()
        .filter(|parsed| parsed.instant() == Some(at))
}

/// Whether the tz database's `zone` is at `offset` at `at` and at every
/// transition after it: a resource's constant redefinition of the name then
/// means what the name means for this bound and everything a series anchored
/// on it reaches. A transition that changes nothing (an abbreviation) does not
/// count.
fn tzdb_keeps_offset_from(zone: &TimeZone, offset: Offset, at: Timestamp) -> bool {
    zone.to_offset(at) == offset
        && zone
            .following(at)
            .all(|transition| transition.offset() == offset)
}

/// A projected bound with its TZID label canonicalised for the consumer
/// (Windows names to IANA through caldata's alias table).
fn canonical_label(time: EventTime) -> EventTime {
    match time.timezone().map(canonical_tzid) {
        Some(canonical) => relabel(time, Some(canonical)),
        None => time,
    }
}

/// Whether a VEVENT carries a schedule line the shared model has no room
/// for: an `RRULE` past the first, or any `EXRULE`. The reader marks such a
/// read `incomplete`, and every recurrence write refuses it, since no write
/// here can carry the line and none may silently keep or drop it.
fn holds_unmodelled_rule(block: &VeventBlock) -> bool {
    block
        .props
        .iter()
        .filter(|prop| prop.name.eq_ignore_ascii_case("RRULE"))
        .count()
        > 1
        || block
            .props
            .iter()
            .any(|prop| prop.name.eq_ignore_ascii_case("EXRULE"))
}

/// Whether the body keeps values read on the master's clock that the patch
/// does not rewrite: any override, any `EXRULE` (its `BYHOUR`, `BYDAY` or
/// `UNTIL` can stop matching the meetings it excluded once the start moves,
/// and no write here replaces it), or RDATE / EXDATE lines the patch carries
/// no recurrence replacement for.
fn keeps_recurrence_values(blocks: &[VeventBlock], patch: &EventPatch) -> bool {
    blocks.iter().any(is_override_block)
        || blocks
            .iter()
            .filter(|block| !is_override_block(block))
            .flat_map(|block| &block.props)
            .any(|prop| prop.name.eq_ignore_ascii_case("EXRULE"))
        || (patch.recurrence_write().is_none()
            && blocks
                .iter()
                .filter(|block| !is_override_block(block))
                .flat_map(|block| &block.props)
                .any(|prop| {
                    prop.name.eq_ignore_ascii_case("RDATE")
                        || prop.name.eq_ignore_ascii_case("EXDATE")
                }))
}

pub(crate) fn patch_event(current: &CalendarEvent, patch: &EventPatch) -> EventCreate {
    EventCreate {
        calendar_id: patch
            .calendar_id
            .clone()
            .unwrap_or_else(|| current.calendar_id.clone()),
        title: patch.title.clone().unwrap_or_else(|| current.title.clone()),
        description: patch
            .description
            .clone()
            .unwrap_or_else(|| current.description.clone()),
        location: patch
            .location
            .clone()
            .unwrap_or_else(|| current.location.clone()),
        start: {
            let time = patch.start.clone().unwrap_or_else(|| current.start.clone());
            patch
                .is_all_day
                .map_or_else(|| time.clone(), |all_day| time.converted(all_day))
        },
        // An `EventCreate` end is not optional, so no end merges as the empty
        // time, which every writer here reads as "write no DTEND".
        end: patch
            .end
            .clone()
            .or_else(|| current.end.clone())
            .map(|time| {
                patch
                    .is_all_day
                    .map_or_else(|| time.clone(), |all_day| time.converted(all_day))
            })
            .unwrap_or_else(default_time),
        status: patch.status.unwrap_or(current.status),
        availability: patch.availability.unwrap_or(current.availability),
        visibility: patch.visibility.unwrap_or(current.visibility),
        organizer: current.organizer.clone(),
        attendees: patch
            .attendees
            .clone()
            .unwrap_or_else(|| current.attendees.clone()),
        recurrence: patch
            .recurrence_write()
            .unwrap_or(&current.recurrence)
            .clone(),
    }
}

pub(crate) fn rsvp_attendee(
    current: &CalendarEvent,
    addresses: &[CalendarAddress],
) -> Result<usize, &'static str> {
    let mut matching = current
        .attendees
        .iter()
        .enumerate()
        .filter(|(_, attendee)| {
            addresses
                .iter()
                .any(|address| same_cal_address(address, &attendee.address))
        });
    let (index, _) = matching.next().ok_or("authenticated attendee not found")?;
    // An Outlook user expects to answer only for the invited identity. Two
    // invited aliases (or duplicate rows) leave that identity ambiguous.
    if matching.next().is_some() {
        return Err("authenticated attendee is ambiguous");
    }
    Ok(index)
}

pub(crate) fn rsvp_patch(
    current: &CalendarEvent,
    status: RsvpStatus,
    attendee_index: usize,
) -> EventPatch {
    let mut attendees = current.attendees.clone();
    attendees[attendee_index].status = status;
    EventPatch {
        attendees: Some(attendees),
        ..EventPatch::default()
    }
}

/// Why an iTIP reply could not be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyError {
    /// The event lacks something a reply needs (attendee, organizer, uid):
    /// this account cannot answer for it, `Unsupported`.
    Missing(&'static str),
    /// A value of the event cannot be written (see `WriteError`).
    Write(WriteError),
}

impl From<WriteError> for ReplyError {
    fn from(error: WriteError) -> Self {
        Self::Write(error)
    }
}

fn reply_sequence(current: &CalendarEvent) -> Option<String> {
    // CalendarEvent does not project SEQUENCE. Read it from the selected
    // source VEVENT with the same parser and selection rules as the projection.
    let raw_ical = current.raw_ical.as_deref()?;
    let blocks = parse_vevents(raw_ical).ok()?;
    let keys = block_keys(&blocks, &vtimezone::Zones::of(raw_ical)).ok()?;
    let index = select_block_index(&blocks, &keys, current.recurrence.recurrence_id).ok()?;
    let value = blocks[index]
        .props
        .iter()
        .find(|prop| prop.name == "SEQUENCE")?
        .value
        .trim();
    let digits = value.strip_prefix('+').unwrap_or(value);
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || digits.bytes().all(|byte| byte == b'0')
    {
        return None;
    }
    Some(digits.to_string())
}

pub(crate) fn rsvp_reply_ical(
    current: &CalendarEvent,
    status: RsvpStatus,
    attendee_index: usize,
    organizer: &EventOrganizer,
) -> Result<String, ReplyError> {
    let mut attendee = current.attendees[attendee_index].clone();
    attendee.status = status;
    let uid = current
        .uid
        .as_deref()
        .ok_or(ReplyError::Missing("event uid not found"))?;
    // A reply states who answered what to which invitation, and nothing of
    // its schedule: RFC 5546 section 3.2.3 makes DTSTART, DTEND and DURATION
    // optional in a REPLY and requires any included to match the request. The
    // reply used to restate them, with TZID values and no VTIMEZONE (RFC 5545
    // section 3.2.19 wants one per TZID) and a DURATION end turned into
    // DTEND; leaving them out sends nothing the organizer could read
    // differently, as an Outlook Accept does. The organizer matches the answer
    // by UID (and SEQUENCE). PRODID is required on every iCalendar object
    // (section 3.7.3).
    let mut lines = vec![
        "BEGIN:VCALENDAR".to_string(),
        "VERSION:2.0".to_string(),
        "PRODID:-//folknor//bifrost//EN".to_string(),
        "METHOD:REPLY".to_string(),
        "BEGIN:VEVENT".to_string(),
        format!("UID:{}", text_value("uid", uid)?),
    ];
    if let Some(sequence) = reply_sequence(current) {
        lines.push(format!("SEQUENCE:{sequence}"));
    }
    lines.push(format!(
        "DTSTAMP:{}",
        Offset::UTC
            .to_datetime(Timestamp::now())
            .strftime("%Y%m%dT%H%M%SZ")
    ));
    lines.push(organizer_to_line(organizer)?);
    lines.push(attendee_to_line(&attendee)?);
    lines.push("END:VEVENT".to_string());
    lines.push("END:VCALENDAR".to_string());
    Ok(fold_ical_lines(lines))
}

pub(crate) fn new_uid() -> String {
    Uuid::new_v4().to_string()
}

/// One VEVENT component: its top-level properties plus each nested
/// VALARM's properties. RFC 5545 permits only VALARM sub-components
/// inside a VEVENT, so any other nested `BEGIN` line stays a top-level
/// property (harmless - nothing reads it).
#[derive(Debug, Default)]
struct VeventBlock {
    props: Vec<Prop>,
    alarms: Vec<Vec<Prop>>,
    span: BlockSpan,
}

/// An override is a VEVENT carrying a top-level `RECURRENCE-ID`.
fn is_override_block(block: &VeventBlock) -> bool {
    block.props.iter().any(|prop| prop.name == "RECURRENCE-ID")
}

/// The top-level `RECURRENCE-ID` property of a VEVENT, the same first-property
/// read that mints an override's listing id.
fn block_recurrence_id(block: &VeventBlock) -> Option<&Prop> {
    block.props.iter().find(|prop| prop.name == "RECURRENCE-ID")
}

/// The `DTSTART` of a VEVENT, by the projection's own pick, under the TZID
/// its line spells and resolved through the resource's zones.
fn block_start(block: &VeventBlock, zones: &vtimezone::Zones) -> EventTime {
    let starts = block
        .props
        .iter()
        .filter(|prop| prop.name == "DTSTART")
        .collect::<Vec<_>>();
    pick_datetime(&starts)
        .map(|prop| event_time_from_property(prop, zones))
        .unwrap_or_else(default_time)
}

/// The clock a series' recurrence keys are on: its start's. A clock's
/// identity is the TZID exactly as the wire spells it, so a Berlin `EXDATE`
/// beside a master on a `W. Europe Standard Time` definition of its own is
/// converted through instants rather than read as the same wall clock; its
/// rules are the resource's (`vtimezone::Zones`).
fn series_clock(start: &EventTime, zones: &vtimezone::Zones) -> SeriesClock {
    SeriesClock::of_start(start, |name| zones.zone(name))
}

/// The clock `push_time` writes a start in: its `TZID` when it names one, UTC
/// for a zoneless explicit instant (written with `Z`), floating otherwise. It
/// differs from `series_clock` only for a zoneless offset start
/// (`09:00+01:00`), whose keys are rekeyed onto UTC with it.
fn wire_clock(start: &EventTime, zones: &vtimezone::Zones) -> SeriesClock {
    match start.timezone().filter(|zone| !zone.is_empty()) {
        Some(name) => SeriesClock::named(name, zones.zone(name)),
        None if start.instant().is_some() => SeriesClock::fixed(Offset::UTC),
        None => SeriesClock::floating(),
    }
}

fn fallback_offset(
    start: &EventTime,
    wire: &SeriesClock,
    zones: &vtimezone::Zones,
) -> Option<Offset> {
    if !wire.is_unnamed_utc() || start.is_all_day() {
        return None;
    }
    series_clock(start, zones)
        .zone()?
        .to_fixed_offset()
        .ok()
        .filter(|offset| *offset != Offset::UTC)
}

/// The fixed clock chosen for a start that UTC cannot represent with its rule.
struct FixedStart {
    name: String,
    offset: Offset,
    defined: bool,
}

impl FixedStart {
    fn allocate(
        offset: Offset,
        body: &str,
        zones: &vtimezone::Zones,
        end_zone: Option<&str>,
    ) -> Self {
        if let Some(name) = shared_dates::fixed_offset_iana_name(offset) {
            if !zones.defines(&name) {
                return Self {
                    name,
                    offset,
                    defined: false,
                };
            }
            if zones.defines_fixed(&name, offset) {
                return Self {
                    name,
                    offset,
                    defined: true,
                };
            }
        }

        // Reserve labels wherever they occur, including nested properties
        // and an end the caller is writing. Adding a definition must not
        // change how a property outside this series resolves.
        let mut occupied = std::collections::HashSet::new();
        occupied.extend(end_zone.map(str::to_owned));
        for line in LineReader::from_slice(body.as_bytes()).flatten() {
            let normalized = normalize_exchange_cn_param(line.as_str());
            let Some(Ok(line)) = ContentLineParser::from_slice(normalized.as_bytes()).next() else {
                continue;
            };
            if line.name == "TZID" {
                occupied.insert(unescape_text(&line.value));
            }
            occupied.extend(line.params.get_tzid().map(str::to_owned));
        }
        let name = (1..)
            .map(|suffix| format!("Bifrost-Fixed-{suffix}"))
            .find(|name| !occupied.contains(name) && !zones.defines(name))
            .expect("a finite resource cannot occupy every name");
        Self {
            name,
            offset,
            defined: false,
        }
    }

    fn label(&self, start: &EventTime) -> EventTime {
        relabel(start.clone(), Some(self.name.clone()))
    }

    fn clock(&self) -> SeriesClock {
        SeriesClock::named(&self.name, Some(TimeZone::fixed(self.offset)))
    }

    fn component(&self) -> Option<Vec<String>> {
        let offset = format_utc_offset(self.offset);
        (!self.defined).then(|| {
            vec![
                "BEGIN:VTIMEZONE".to_string(),
                format!("TZID:{}", self.name),
                "BEGIN:STANDARD".to_string(),
                "DTSTART:00010101T000000".to_string(),
                format!("TZOFFSETFROM:{offset}"),
                format!("TZOFFSETTO:{offset}"),
                "END:STANDARD".to_string(),
                "END:VTIMEZONE".to_string(),
            ]
        })
    }
}

fn constant_offset(zone: &TimeZone) -> Option<Offset> {
    (zone.to_fixed_offset().is_ok() || zone.following(Timestamp::MIN).next().is_none())
        .then(|| zone.to_offset(Timestamp::MIN))
}

fn rule_on_fixed_clock(rule: &RecurrenceRule, offset: Offset) -> Result<String, WriteError> {
    let Some(until) = rule.until() else {
        return Ok(rule.as_str().to_owned());
    };
    let RecurrenceUntil::DateTime {
        date,
        hour,
        minute,
        second,
        utc,
    } = until
    else {
        return Err(RULE_REPRESENTATION);
    };
    if utc {
        return Ok(rule.as_str().to_owned());
    }
    if second == 60 {
        return Err(RULE_REPRESENTATION);
    }
    let time = civil::Time::new(
        hour.cast_signed(),
        minute.cast_signed(),
        second.cast_signed(),
        0,
    )
    .map_err(|_| RULE_REPRESENTATION)?;
    let at = offset
        .to_timestamp(date.to_datetime(time))
        .map_err(|_| RULE_REPRESENTATION)?;
    let utc = Offset::UTC.to_datetime(at);
    if !(0..=9999).contains(&utc.year()) {
        return Err(RULE_REPRESENTATION);
    }
    let cutoff = utc.strftime("%Y%m%dT%H%M%SZ");
    Ok(rule
        .as_str()
        .split(';')
        .map(|part| {
            if let Some((name, _)) = part.split_once('=')
                && name.eq_ignore_ascii_case("UNTIL")
            {
                format!("{name}={cutoff}")
            } else {
                part.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join(";"))
}

fn push_written_start(
    lines: &mut Vec<String>,
    start: &EventTime,
    zones: &vtimezone::Zones,
    fixed: Option<&FixedStart>,
) -> Result<(), WriteError> {
    if let Some(fixed) = fixed {
        let wall = start.local_datetime().ok_or(RULE_REPRESENTATION)?;
        lines.push(format!(
            "DTSTART;TZID={}:{}",
            fixed.name,
            wall.strftime("%Y%m%dT%H%M%S")
        ));
        Ok(())
    } else {
        push_start(lines, start, zones)
    }
}

/// Every VEVENT's recurrence key, in block order: `None` for a master, the
/// override's `RECURRENCE-ID` on the master's clock otherwise (on the basis
/// every override states when the resource holds no master, the basis RFC 5545
/// has them share with the master's `DTSTART`). Listing ids, direct reads, the patch
/// writer and the reply all select through this one index, so a key a listing
/// minted is the key every later lookup compares. An override that will not
/// convert, or two on one key, fail the resource (see
/// `EventProjectionError::UnrepresentableInstance`).
fn block_keys(
    blocks: &[VeventBlock],
    zones: &vtimezone::Zones,
) -> Result<Vec<Option<OccurrenceKey>>, EventProjectionError> {
    let master = blocks
        .iter()
        .find(|block| !is_override_block(block))
        .map(|block| series_clock(&block_start(block, zones), zones));
    // With no master, the series clock is known only through the overrides,
    // which RFC 5545 has all spelled in the master `DTSTART`'s basis: one clock
    // and one value type. Overrides that disagree (one `TZID=Europe/Oslo`,
    // one `Z`; one `VALUE=DATE`, one date-time) leave the series clock
    // unknown, and keying each on its own would hand one occurrence two ids or
    // collide two, so the resource is not projected. `Etc/UTC` and `Z` count
    // as different spellings here: refused, not guessed equal.
    let basis = match &master {
        Some(master) => Some(master.clone()),
        None => {
            // The value type is the key each identifier reads as (a bare
            // `20260609` is a date without any `VALUE`), the clock the one it
            // states.
            let mut stated = blocks.iter().filter_map(block_recurrence_id).map(|prop| {
                let clock = recurrence_dates::own_clock(prop, zones);
                let date = matches!(
                    recurrence_dates::read_key(prop, &clock, zones),
                    Some(OccurrenceKey::Date(_))
                );
                (clock, date)
            });
            let first = stated.next();
            if let Some(first) = &first
                && stated.any(|other| !(other.0.same_clock(&first.0) && other.1 == first.1))
            {
                tracing::warn!(
                    "CalDAV overrides with no master state different RECURRENCE-ID bases; the resource is not projected"
                );
                return Err(EventProjectionError::UnrepresentableInstance);
            }
            first.map(|(clock, _)| clock)
        }
    };
    let mut keys = Vec::with_capacity(blocks.len());
    for block in blocks {
        let Some(prop) = block_recurrence_id(block) else {
            keys.push(None);
            continue;
        };
        let Some(key) = basis
            .as_ref()
            .and_then(|clock| recurrence_dates::read_key(prop, clock, zones))
        else {
            tracing::warn!(
                recurrence_id = prop.value,
                "CalDAV override RECURRENCE-ID cannot be put on the series clock; the resource is not projected"
            );
            return Err(EventProjectionError::UnrepresentableInstance);
        };
        if keys.contains(&Some(key)) {
            tracing::warn!(
                recurrence_id = prop.value,
                "two CalDAV overrides name one occurrence; the resource is not projected"
            );
            return Err(EventProjectionError::UnrepresentableInstance);
        }
        keys.push(Some(key));
    }
    // Two keys can also name one occurrence without being equal: a written
    // spring-forward gap time and the time after the gap resolve to one
    // instant on the series clock (the master's, or the one basis every
    // override of a masterless resource states).
    let aliased = basis
        .as_ref()
        .is_some_and(|clock| shared_dates::aliased_keys(clock, keys.iter().flatten()));
    if aliased {
        tracing::warn!("two CalDAV overrides name one instant; the resource is not projected");
        return Err(EventProjectionError::UnrepresentableInstance);
    }
    Ok(keys)
}

/// The VEVENT an event id addresses.
///
/// A recurrence-qualified id (`instance` is the recurrence key) names the
/// VEVENT whose key (`block_keys`) is that one - the key the listing lanes
/// minted the id from - and is `NoInstance` when none is. A bare resource id
/// names the master: the first VEVENT that is not an override, wherever it sits
/// in the body (servers do not promise document order). A resource holding only
/// overrides has no master; a lone one is the event (a single edited instance
/// stored alone), and several are `AmbiguousResource`, because answering with
/// the first would hand back a VEVENT the id does not name while the listing
/// showed each of them under its own id. Both the projection and the patch
/// writer select through this, so the VEVENT a patch splices into is the one
/// the event was read from.
fn select_block_index(
    blocks: &[VeventBlock],
    keys: &[Option<OccurrenceKey>],
    instance: Option<OccurrenceKey>,
) -> Result<usize, EventProjectionError> {
    if blocks.is_empty() {
        return Err(EventProjectionError::NoVevent);
    }
    if let Some(instance) = instance {
        return keys
            .iter()
            .position(|key| *key == Some(instance))
            .ok_or(EventProjectionError::NoInstance);
    }
    match blocks.iter().position(|block| !is_override_block(block)) {
        Some(index) => Ok(index),
        None if blocks.len() == 1 => Ok(0),
        None => Err(EventProjectionError::AmbiguousResource),
    }
}

/// Where a VEVENT block sits in the body, in caldata `LineReader` line
/// numbers: the physical line each logical line starts on, 1-based.
///
/// This is what the patch writer splices by. It used to re-read the body with
/// its own line grouping and its own `BEGIN`/`END` tracking, and every rule the
/// two readers disagreed on - a folded delimiter, a blank line inside a fold,
/// the case of a name, a trimmed name, a `RECURRENCE-ID` inside a nested
/// component - was a body the projection read one way and the writer another.
/// Recording the projection's own answer leaves nothing to disagree about.
#[derive(Debug, Default)]
struct BlockSpan {
    /// The `END:VEVENT` line.
    end: usize,
    /// The first nested component (`VALARM` or anything the projection skips)
    /// opened at the event's own level, which is where new properties go.
    first_nested: Option<usize>,
    /// The line of each entry in `props`, index for index.
    prop_lines: Vec<usize>,
}

/// Tokenize a resource into every VEVENT block using caldata's streaming
/// content line tokenizer. caldata unfolds (stripping exactly one WSP per
/// RFC 5545 sec 3.1, not the whole leading run the old hand-rolled
/// unfolder ate) and splits quoted parameter values that legally contain
/// `:`/`;`/`,` - both classes of bug the previous `split_once(':')` path
/// had. caldata decodes RFC 6868 parameter escapes and leaves property
/// values raw. TEXT values are unescaped when we read them into the model.
///
/// Every VEVENT is returned in document order (master first, then each
/// recurrence override / cancellation), and each block's nested VALARMs
/// are captured separately so reminders project without polluting the
/// event's own property list.
fn parse_vevents(data: &str) -> Result<Vec<VeventBlock>, IcalParseError> {
    let mut blocks = Vec::new();
    let mut current: Option<VeventBlock> = None;
    let mut alarm: Option<Vec<Prop>> = None;
    // How deep we are inside a nested component this parser does not model.
    let mut unknown_depth: usize = 0;
    for line in LineReader::from_slice(data.as_bytes()) {
        let line = line.map_err(|error| IcalParseError(error.to_string()))?;
        let number = line.number();
        let normalized = normalize_exchange_cn_param(line.as_str());
        let mut parser = ContentLineParser::from_slice(normalized.as_bytes());
        let line = parser
            .next()
            .expect("one logical line produces one content line")
            .map_err(|error| IcalParseError(error.to_string()))?;
        let name = line.name;
        // Inside a sub-component this VEVENT projection does not model
        // (vendor X-components exist in the wild, and VTODO/VJOURNAL can
        // nest), every line belongs to that component and NONE of it belongs
        // to the event. Feeding them into the master's prop list let
        // `pick_datetime`'s specificity ladder prefer a sub-component's
        // DTSTART over the event's own.
        if unknown_depth > 0 {
            if name == "BEGIN" {
                unknown_depth += 1;
            } else if name == "END" {
                unknown_depth -= 1;
            }
            continue;
        }
        if name == "BEGIN" && line.value.eq_ignore_ascii_case("VEVENT") {
            current = Some(VeventBlock::default());
            continue;
        }
        if name == "END" && line.value.eq_ignore_ascii_case("VEVENT") {
            if let Some(mut block) = current.take() {
                block.span.end = number;
                blocks.push(block);
            }
            alarm = None;
            unknown_depth = 0;
            continue;
        }
        let Some(block) = current.as_mut() else {
            // Content outside any VEVENT (VTIMEZONE, VCALENDAR props).
            continue;
        };
        if name == "BEGIN" && line.value.eq_ignore_ascii_case("VALARM") {
            block.span.first_nested.get_or_insert(number);
            alarm = Some(Vec::new());
            continue;
        }
        if name == "END" && line.value.eq_ignore_ascii_case("VALARM") {
            if let Some(alarm) = alarm.take() {
                block.alarms.push(alarm);
            }
            continue;
        }
        // Any other nested component - a vendor X-component, a nested
        // VTODO - is skipped whole, including a VALARM inside it, until its
        // END. A stray END with nothing open is ignored rather than treated
        // as a property.
        if name == "BEGIN" {
            block.span.first_nested.get_or_insert(number);
            unknown_depth = 1;
            continue;
        }
        if name == "END" {
            continue;
        }
        let prop = Prop {
            name,
            params: line.params,
            value: line.value,
        };
        match alarm.as_mut() {
            Some(alarm) => alarm.push(prop),
            None => {
                block.props.push(prop);
                block.span.prop_lines.push(number);
            }
        }
    }
    Ok(blocks)
}

/// Exchange sometimes emits an unquoted text-escaped CN (`CN=Doe\\, John`).
/// RFC 5545 requires a quoted parameter value here, and caldata correctly
/// treats an unquoted comma as a parameter-value separator, so the legacy
/// form has to be repaired before tokenization or the display name is
/// truncated at the comma.
///
/// The repair is deliberately narrow: only an unquoted CN value that
/// actually carries an RFC 5545 *text* escape (`\,`, `\;`, `\n`) is
/// rewritten, and the rewrite resolves those escapes here and re-encodes
/// the result with [`escape_param`]. Confining the tolerance to this one
/// legacy shape is what lets the CN read path stay a pure RFC 6868 decode:
/// a CN that merely contains a literal backslash is left alone and
/// round-trips verbatim, which a blanket `unescape_text` on every CN would
/// silently eat. RFC 6868 defines no escape for a backslash, so verbatim is
/// both the conformant encoding and the only one that survives a round trip.
fn normalize_exchange_cn_param(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut index = 0;
    let mut in_quotes = false;
    let mut escaped = false;

    while index < bytes.len() {
        match bytes[index] {
            b'\\' if !in_quotes => escaped = !escaped,
            b'"' if !escaped => in_quotes = !in_quotes,
            b';' if !in_quotes && !escaped => {
                let name_start = index + 1;
                let mut name_end = name_start;
                while name_end < bytes.len()
                    && bytes[name_end] != b'='
                    && bytes[name_end] != b';'
                    && bytes[name_end] != b':'
                {
                    name_end += 1;
                }
                if bytes.get(name_end) == Some(&b'=')
                    && line[name_start..name_end].eq_ignore_ascii_case("CN")
                    && bytes.get(name_end + 1) != Some(&b'"')
                {
                    let value_start = name_end + 1;
                    let mut value_end = value_start;
                    let mut value_escaped = false;
                    while value_end < bytes.len() {
                        match bytes[value_end] {
                            b'\\' => value_escaped = !value_escaped,
                            b';' | b':' if !value_escaped => break,
                            _ => value_escaped = false,
                        }
                        value_end += 1;
                    }
                    let value = &line[value_start..value_end];
                    // Only a separator escape marks the value as legacy: a
                    // bare `\` (or `\n`) in an unquoted value does not
                    // confuse the tokenizer, so it stays verbatim.
                    if value.contains("\\,") || value.contains("\\;") {
                        return format!(
                            "{}{}{}",
                            &line[..value_start],
                            escape_param(&unescape_text(value)),
                            &line[value_end..]
                        );
                    }
                }
            }
            b':' if !in_quotes && !escaped => break,
            _ => escaped = false,
        }
        index += 1;
    }
    line.to_string()
}

/// Project each VALARM into an `EventReminder`, dropping alarms with no
/// usable TRIGGER.
fn reminders_from_valarms(alarms: &[Vec<Prop>]) -> Vec<EventReminder> {
    alarms
        .iter()
        .filter_map(|alarm| reminder_from_valarm(alarm))
        .collect()
}

fn reminder_from_valarm(alarm: &[Prop]) -> Option<EventReminder> {
    let trigger_prop = alarm.iter().find(|prop| prop.name == "TRIGGER")?;
    let trigger = trigger_from_property(trigger_prop)?;
    let action = alarm
        .iter()
        .find(|prop| prop.name == "ACTION")
        .map(|prop| prop.value.to_ascii_uppercase());
    Some(EventReminder { trigger, action })
}

/// Read a VALARM TRIGGER. Default value type is DURATION (relative to
/// the event start, or end when `RELATED=END`); `VALUE=DATE-TIME`
/// (or a bare UTC date-time) is an absolute trigger.
fn trigger_from_property(prop: &Prop) -> Option<ReminderTrigger> {
    let value = prop.value.trim();
    if value.is_empty() {
        return None;
    }
    let looks_duration = value
        .strip_prefix(['-', '+'])
        .unwrap_or(value)
        .starts_with('P');
    let is_duration = match prop.param("VALUE") {
        Some(kind) if kind.eq_ignore_ascii_case("DATE-TIME") => false,
        Some(kind) if kind.eq_ignore_ascii_case("DURATION") => true,
        _ => looks_duration,
    };
    if is_duration {
        let relative_to = match prop.param("RELATED") {
            Some(related) if related.eq_ignore_ascii_case("END") => ReminderRelativeTo::End,
            _ => ReminderRelativeTo::Start,
        };
        Some(ReminderTrigger::relative(value, relative_to))
    } else {
        // RFC 5545 section 3.8.6.3: an absolute trigger is a UTC DATE-TIME.
        // A conforming value already carries `Z`; a bare one is read as UTC
        // rather than floating, since a trigger has no floating sense.
        let mut at = format_ical_time(value, false);
        if at.len() == 19 {
            at.push('Z');
        }
        Some(ReminderTrigger::absolute(&at))
    }
}

/// Order DTSTART/DTEND candidates by descending specificity so a duplicate
/// property does not silently project to document order. Mirrors ratatoskr's
/// precedence ladder: VALUE=DATE > TZID > UTC (`Z`) > floating.
fn pick_datetime<'a>(candidates: &[&'a Prop]) -> Option<&'a Prop> {
    candidates
        .iter()
        .copied()
        .max_by_key(|prop| datetime_specificity(prop))
}

fn datetime_specificity(prop: &Prop) -> u8 {
    if prop.value_type_date() {
        3
    } else if prop.param("TZID").is_some() {
        2
    } else if prop.value.ends_with('Z') {
        1
    } else {
        0
    }
}

/// Every parameter of a line as the tokenizer kept it, in order: its name and
/// its values, each still in the emitter's escaped spelling (which compares
/// as the decoded value does). caldata exposes no parameter iterator, so the
/// list is read back from its own emitter, which writes `NAME=v1,v2;...`,
/// quotes any value holding `;`, `:` or `,`, and escapes a quote inside one
/// as `^'`, so a quote only ever opens or closes a value. A name runs to its
/// first `=` (the tokenizer split it there). `None` when the text does not
/// have that shape.
fn param_list(params: &caldata::parser::ContentLineParams) -> Option<Vec<(String, Vec<String>)>> {
    use caldata::generator::Emitter;
    let text = params.generate_string();
    let mut rest = text.as_str();
    let mut out = Vec::new();
    while !rest.is_empty() {
        let (name, after) = rest.split_once('=')?;
        rest = after;
        let mut values = Vec::new();
        loop {
            let value;
            if let Some(quoted) = rest.strip_prefix('"') {
                (value, rest) = quoted.split_once('"')?;
            } else {
                let end = rest.find([',', ';']).unwrap_or(rest.len());
                (value, rest) = rest.split_at(end);
            }
            values.push(value.to_owned());
            match rest.chars().next() {
                Some(',') => rest = &rest[1..],
                Some(';') => {
                    rest = &rest[1..];
                    break;
                }
                None => break,
                Some(_) => return None,
            }
        }
        out.push((name.to_owned(), values));
    }
    Some(out)
}

#[derive(Debug)]
struct Props(Vec<Prop>);

impl Props {
    fn first(&self, name: &str) -> Option<&str> {
        self.first_with_name(name).map(|prop| prop.value.as_str())
    }

    fn first_with_name(&self, name: &str) -> Option<&Prop> {
        self.0.iter().find(|prop| prop.name == name)
    }

    fn all_with_name(&self, name: &str) -> Vec<&Prop> {
        self.0.iter().filter(|prop| prop.name == name).collect()
    }
}

#[derive(Debug)]
struct Prop {
    name: String,
    params: caldata::parser::ContentLineParams,
    value: String,
}

impl Prop {
    fn param(&self, name: &str) -> Option<&str> {
        self.params.get_param(name)
    }

    /// Whether the line carries no parameter outside `known` (names upper
    /// case, as the tokenizer stores them), each at most once and
    /// single-valued.
    fn has_only_params(&self, known: &[&str]) -> bool {
        let mut seen = Vec::new();
        param_list(&self.params).is_some_and(|params| {
            params.iter().all(|(name, values)| {
                let fresh = !seen.contains(name);
                seen.push(name.clone());
                fresh && values.len() == 1 && known.contains(&name.as_str())
            })
        })
    }

    /// Whether any of `names` is given more than one distinct value on this
    /// line, by repetition (`TZID=A;TZID=B`) or as a list (`TZID=A,B`): the
    /// line then has no one reading, and `param` reads only the first. The
    /// same value restated (`TZID=A;TZID=A`) is not a conflict. A parameter
    /// list this reader cannot take apart counts as a conflict.
    fn param_conflicts(&self, names: &[&str]) -> bool {
        let Some(params) = param_list(&self.params) else {
            return true;
        };
        names.iter().any(|name| {
            let mut values = params
                .iter()
                .filter(|(param, _)| param == name)
                .flat_map(|(_, values)| values);
            // `VALUE` is a case-insensitive grammar token; a `TZID` is a
            // name spelled exactly (a resource-local definition matches by
            // its exact spelling).
            let same = |a: &String, b: &String| {
                if *name == "VALUE" {
                    a.eq_ignore_ascii_case(b)
                } else {
                    a == b
                }
            };
            values
                .next()
                .is_some_and(|first| values.any(|value| !same(value, first)))
        })
    }

    /// Own a parameter value already decoded by caldata. Decoding it again
    /// would change literal caret sequences in saved names and could break
    /// a TZID's match against the resource's VTIMEZONE.
    fn text_param(&self, name: &str) -> Option<String> {
        self.param(name).map(str::to_owned)
    }

    fn value_type_date(&self) -> bool {
        self.param("VALUE")
            .is_some_and(|value| value.eq_ignore_ascii_case("DATE"))
    }
}

/// A DTSTART / DTEND read under the TZID exactly as the line spells it. A wall
/// clock under a zone the resource's context resolves (its own VTIMEZONE, else
/// the tz database) carries the instant it names (RFC 5545 section 3.3.5
/// resolution: a fold takes the earlier pass, a gap moves forward), so the
/// shared ordering check, a fall-back end and the range guard can tell instants
/// apart. Under a definition this crate cannot evaluate it carries none.
fn event_time_from_property(prop: &Prop, zones: &vtimezone::Zones) -> EventTime {
    resolve_in(
        EventTime::from_observed(
            format_ical_time(&prop.value, prop.value_type_date()),
            prop.text_param("TZID"),
        ),
        zones,
    )
}

/// A bound with the instant its TZID gives it in `zones`, when the zone
/// resolves and the bound carries none yet.
fn resolve_in(time: EventTime, zones: &vtimezone::Zones) -> EventTime {
    match time.timezone().and_then(|name| zones.zone(name)) {
        Some(zone) => time.resolved_in(&zone),
        None => time,
    }
}

/// A range-query bound with the instant its TZID gives it in the tz database:
/// the viewer's window belongs to no resource.
pub(crate) fn resolve_bound(time: EventTime) -> EventTime {
    resolve_in(time, &vtimezone::Zones::tzdb())
}

/// Resolve a raw TZID to its IANA name when it is a known Microsoft/Windows
/// zone alias, leaving already-IANA (or unknown) names untouched.
fn canonical_tzid(tzid: &str) -> String {
    caldata::types::get_proprietary_tzid(tzid)
        .map(|tz| tz.name().to_string())
        .unwrap_or_else(|| tzid.to_string())
}

fn format_ical_time(value: &str, is_date: bool) -> String {
    if !value.is_ascii() {
        return value.to_string();
    }
    if is_date && value.len() == 8 {
        // All-day dates project verbatim. The iCalendar all-day DTEND is
        // already exclusive and `EventTime`'s all-day contract is exclusive
        // too, so an end date is NOT decremented to an inclusive last day
        // (that would diverge from bifrost-google, which passes Google's
        // exclusive end through verbatim).
        return format!("{}-{}-{}", &value[0..4], &value[4..6], &value[6..8]);
    }
    if value.len() >= 15 {
        let suffix = ical_offset_suffix(value);
        let formatted = format!(
            "{}-{}-{}T{}:{}:{}{}",
            &value[0..4],
            &value[4..6],
            &value[6..8],
            &value[9..11],
            &value[11..13],
            &value[13..15],
            suffix
        );
        // A `Z` or offset value is an instant and keeps its suffix. A local
        // time stays bare: with a TZID the `timezone` field is the sole
        // source of the zone, and without one it is floating. A floating
        // 09:00 must show at 09:00 wherever the user is, as Outlook shows
        // it, so it is never anchored to UTC (or any zone) here.
        return formatted;
    }
    value.to_string()
}

fn ical_offset_suffix(value: &str) -> String {
    if !value.is_ascii() {
        return String::new();
    }
    if value.ends_with('Z') {
        return "Z".to_string();
    }
    if value.len() == 20 {
        let offset = &value[15..20];
        if matches!(&offset[0..1], "+" | "-") {
            return format!("{}:{}", &offset[0..3], &offset[3..5]);
        }
    }
    String::new()
}

/// The end a `DURATION` gives a VEVENT with no `DTEND`, or `None` when the
/// duration is malformed, negative, or carries a time part on an all-day
/// start (RFC 5545 allows only days and weeks there).
fn event_end_from_duration(
    start: &EventTime,
    duration: &str,
    zones: &vtimezone::Zones,
) -> Option<EventTime> {
    let duration = shared_dates::RfcDuration::parse(duration)?;
    if duration.negative {
        return None;
    }
    let value = if let Some(value) = start.instant() {
        // An instant start has no wall clock to keep, so a nominal day is 24
        // elapsed hours here.
        let end = Offset::UTC.to_datetime(value.checked_add(duration.as_exact()?).ok()?);
        if start.value().ends_with('Z') {
            end.strftime("%Y-%m-%dT%H:%M:%SZ").to_string()
        } else {
            end.strftime("%Y-%m-%dT%H:%M:%S+00:00").to_string()
        }
    } else if let bifrost_types::EventTimeKind::Floating(value)
    | bifrost_types::EventTimeKind::Zoned(value) = start.kind()
    {
        // RFC 5545 s3.3.6 splits a duration in two: the DAY and WEEK parts are
        // NOMINAL (a day is "the same wall time tomorrow", DST or not) while
        // the time parts are EXACT seconds. Under a known zone the days run on
        // the zone's wall clock from the resolved start and the time part is
        // then added as elapsed time, so `P1DT1H` from 01:30 the day before a
        // spring-forward ends at 03:30, not in the gap at 02:30. This is the
        // rule bifrost-jmap applies to a JMAP duration, so the same event
        // ends at the same time through either crate. A floating start, or a
        // zone neither the resource nor the tz database defines, has no
        // transitions to honour and adds both parts on the wall clock.
        //
        // Under a known zone the end carries the exact instant it lands on,
        // so one inside the SECOND pass of a fall-back hour stays the second
        // pass (its bare wall clock would resolve to the first).
        //
        // Under a zone whose definition this crate cannot evaluate the end
        // is unknown, not a wall-clock sum: across a fall-back the sum names
        // the wrong pass's hour, and a consumer echoing it as an explicit end
        // would move the appointment. A patch keeps the stored DURATION.
        let lookup = start
            .timezone()
            .filter(|name| !name.is_empty())
            .map(|name| zones.lookup(name));
        if matches!(lookup, Some(vtimezone::Lookup::Unevaluable)) {
            return None;
        }
        match lookup.and_then(|lookup| match lookup {
            vtimezone::Lookup::Zone(zone) => Some(zone),
            _ => None,
        }) {
            Some(zone) => {
                let start_at = shared_dates::resolve(&zone, value)?;
                let end_at = shared_dates::zoned_end(&zone, start_at, &duration)?;
                let wall = zone.to_datetime(end_at);
                return Some(EventTime::zoned_at(
                    wall.strftime("%Y-%m-%dT%H:%M:%S")
                        .to_string()
                        .parse()
                        .ok()?,
                    start.timezone()?.to_owned(),
                    end_at,
                ));
            }
            None => value
                .checked_add(duration.day_span()?)
                .ok()?
                .checked_add(duration.signed_exact())
                .ok()?,
        }
        .strftime("%Y-%m-%dT%H:%M:%S")
        .to_string()
    } else if let bifrost_types::EventTimeKind::Date(value) = start.kind() {
        if duration.has_time {
            return None;
        }
        value
            .checked_add(duration.day_span()?)
            .ok()?
            .strftime("%Y-%m-%d")
            .to_string()
    } else {
        return None;
    };
    Some(EventTime::from_observed(
        value,
        start.timezone().map(str::to_owned),
    ))
}

/// The `WriteError` reason for an explicit instant in the second pass of a
/// fall-back hour; `write_error` maps it to a data-representation refusal, not
/// a malformed request, because the instant is valid and only its zone cannot
/// carry it.
pub(crate) const REPEATED_HOUR: &str = "falls in the repeated hour of a daylight-saving change in its time zone, which iCalendar resolves to the earlier hour";

fn ical_time_from_event_time(
    time: &EventTime,
    field: &'static str,
    zones: &vtimezone::Zones,
) -> Result<String, WriteError> {
    if time.is_all_day() {
        // `EventTime`'s all-day end is exclusive, matching iCalendar's
        // exclusive DTEND, so the date serializes verbatim - no +1 day.
        return Ok(time.value().replace('-', ""));
    }
    let lookup = time
        .timezone()
        .filter(|name| !name.is_empty())
        .map(|name| zones.lookup(name));
    if let Some(instant) = time.instant() {
        if let Some(lookup) = lookup {
            // Under a TZID the wall clock is what belongs on the wire, and an
            // explicit instant (`Z` or a numeric offset) is written as its
            // wall clock in that zone, so the server resolves the instant the
            // caller gave: the value's own clock under the zone label would
            // move the meeting by the difference between the two offsets.
            //
            // A repeated wall clock resolves to its earlier instant (RFC 5545
            // section 3.3.5), so an instant in the second pass of a fall-back
            // hour cannot be written in its zone and is refused; rewriting it
            // in UTC would silently drop the zone the series recurs in. The
            // check runs at the emitted whole-second precision, so a
            // fractional instant is not mistaken for a fold.
            //
            // The zone is the resource's (`vtimezone::Zones`): the definition
            // the written body carries, so the wall clock is the one the server
            // reads back as this instant. Under a definition this crate cannot
            // evaluate no wall clock is known to name it, so the write is
            // refused rather than encoded through the tz database's guess.
            let wall = match lookup {
                vtimezone::Lookup::Zone(zone) => {
                    let wall = zone.to_datetime(instant);
                    if zone
                        .to_timestamp(wall)
                        .ok()
                        .is_none_or(|resolved| apart(instant, resolved))
                    {
                        return Err(WriteError {
                            field,
                            reason: REPEATED_HOUR,
                        });
                    }
                    wall
                }
                vtimezone::Lookup::Unevaluable => {
                    return Err(WriteError {
                        field,
                        reason: ZONE_DEFINITION,
                    });
                }
                vtimezone::Lookup::Unknown => unknown_zone_wall(time, instant),
            };
            return Ok(wall.strftime("%Y%m%dT%H%M%S").to_string());
        }
        return Ok(Offset::UTC
            .to_datetime(instant)
            .strftime("%Y%m%dT%H%M%SZ")
            .to_string());
    }
    // A zoned wall clock carrying an instant must name it under the
    // resource's definition. The second pass of a fall-back hour at that very
    // wall clock cannot be written under its TZID (`push_end_after` writes
    // such an end as a DURATION instead); any other disagreement is an
    // instant the definition does not give this wall clock at all.
    if let (bifrost_types::EventTimeKind::Zoned(local), Some(at)) =
        (time.kind(), time.resolved_instant())
        && let Some(vtimezone::Lookup::Zone(zone)) = lookup
        && zone
            .to_timestamp(local)
            .ok()
            .is_none_or(|resolved| apart(at, resolved))
    {
        let later_pass = matches!(
            zone.to_ambiguous_timestamp(local).offset(),
            jiff::tz::AmbiguousOffset::Fold { after, .. }
                if after.to_timestamp(local).is_ok_and(|later| !apart(at, later))
        );
        return Err(WriteError {
            field,
            reason: if later_pass {
                REPEATED_HOUR
            } else {
                ZONE_DEFINITION
            },
        });
    }
    let mut value = time.value().replace(['-', ':'], "");
    if time.timezone().is_some() {
        value = value.trim_end_matches('Z').to_string();
    }
    Ok(value)
}

/// The `WriteError` reason for a bound the written body's own VTIMEZONE cannot
/// be checked against (an observance form `vtimezone` does not evaluate), or
/// reads as a different instant than the caller gave. A data-representation
/// refusal, like `REPEATED_HOUR`: the request is valid, the resource's zone
/// definition is what cannot carry it or be trusted to.
pub(crate) const ZONE_DEFINITION: &str =
    "cannot be written so the time zone definition the event carries reads it as the time given";

const UNORDERED: WriteError = WriteError {
    field: "end",
    reason: "must follow start in the same time domain",
};

/// Why `check_written_bounds` refused a body.
#[derive(Debug)]
enum BoundsRefusal {
    Write(WriteError),
    /// The written body does not tokenize or lacks its target VEVENT: an
    /// internal invariant, since every caller has just parsed or built it.
    Unreadable,
}

impl From<WriteError> for BoundsRefusal {
    fn from(error: WriteError) -> Self {
        Self::Write(error)
    }
}

/// A written `DTSTART` / `DTEND`, read the way the server reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum WireTime {
    Date(civil::Date),
    Instant(Timestamp),
    /// A wall clock with no definition here: floating (`None`) or under a
    /// TZID neither the body nor the tz database defines.
    Wall(Option<String>, civil::DateTime),
    /// Under a VTIMEZONE whose observances `vtimezone` does not evaluate.
    Unevaluable,
}

/// How the server reads `prop`: a TZID by the body's own VTIMEZONE of that
/// exact spelling when it carries one with observances, by the tz database
/// when it carries none (or a bare one) and the zone is known; `Z` and a legacy
/// numeric offset as the instant they name.
fn wire_time(prop: &Prop, zones: &vtimezone::Zones) -> Option<WireTime> {
    if prop.value_type_date() {
        return civil::Date::strptime("%Y%m%d", &prop.value)
            .ok()
            .map(WireTime::Date);
    }
    let value = prop.value.as_str();
    if let Some(tzid) = prop.text_param("TZID").filter(|tzid| !tzid.is_empty()) {
        let wall = vtimezone::local(value)?;
        return Some(match zones.lookup(&tzid) {
            vtimezone::Lookup::Unevaluable => WireTime::Unevaluable,
            vtimezone::Lookup::Zone(zone) => zone
                .to_timestamp(wall)
                .map_or(WireTime::Unevaluable, WireTime::Instant),
            vtimezone::Lookup::Unknown => WireTime::Wall(Some(tzid), wall),
        });
    }
    if let Some(utc) = value.strip_suffix('Z') {
        return Offset::UTC
            .to_timestamp(vtimezone::local(utc)?)
            .ok()
            .map(WireTime::Instant);
    }
    if value.len() == 20 && value.is_ascii() {
        let offset = vtimezone::utc_offset(&value[15..])?;
        return offset
            .to_timestamp(vtimezone::local(&value[..15])?)
            .ok()
            .map(WireTime::Instant);
    }
    vtimezone::local(value).map(|wall| WireTime::Wall(None, wall))
}

/// The check every writer runs on the body it produced, against what the
/// server will read from it: the written VEVENT `target` (its index among the
/// body's VEVENTs) and the body's own VTIMEZONE components.
///
/// This replaced two checks on the caller's values: a create ordered a
/// same-TZID pair by tz-database instant (right, since it writes the tz
/// database's definition), and a patch by wall clock, because it keeps the
/// resource's VTIMEZONE and did not evaluate it, which let a bound edit on a
/// resource bifrost created accept Oslo 02:45 -> 03:15 on the spring-forward
/// day (read as 03:45 -> 03:15) and refuse the valid reverse. Reading the
/// written body answers both with the definition the server actually uses.
///
/// `start` / `end` are the values the writer wrote the bounds from, `None` for
/// a bound it kept. In order:
///
/// - A bound written from an explicit instant under a TZID must read back as
///   that instant; a body definition that reads it otherwise is refused
///   `ZONE_DEFINITION`, as is one that cannot be evaluated. The writers encode
///   through the same definitions (`vtimezone::Zones`), so this holds the
///   check to what the server reads rather than catching a disagreement. Under a zone nobody defines the written clock is
///   the documented compatibility choice and is not checked.
/// - An end written as a second-pass `DURATION` must land, from the written
///   start as read, on the instant asked for.
/// - The pair must then be ordered: two instants, two dates, or two wall
///   clocks under the same label. A pair involving an unevaluable definition
///   is refused `ZONE_DEFINITION` (no order can be established without it),
///   and any other mix is refused as unordered.
/// - A timed `DTEND` naming the same time as `DTSTART` is not valid iCalendar
///   (RFC 5545 section 3.8.2.2 wants it later), and a timed event with
///   neither `DTEND` nor `DURATION` ends at its start (section 3.6.1), so
///   every `DTEND` and `DURATION` of the VEVENT is removed and the event is
///   written as zero-length. An Outlook user can save a zero-length
///   appointment; it reads back with no end.
/// - A kept `DURATION` with no `DTEND` is not ordered against anything, only
///   checked for shape: a time part under a date start is no valid end.
fn check_written_bounds(
    body: &str,
    target: usize,
    start: Option<&EventTime>,
    end: Option<&EventTime>,
    asked: (&EventTime, &EventTime),
) -> Result<String, BoundsRefusal> {
    let blocks = parse_vevents(body).map_err(|_| BoundsRefusal::Unreadable)?;
    let block = blocks.get(target).ok_or(BoundsRefusal::Unreadable)?;
    let zones = vtimezone::Zones::of(body);
    let named = |name: &str| {
        block
            .props
            .iter()
            .filter(|prop| prop.name == name)
            .collect::<Vec<_>>()
    };
    let explicit_intent = |written: Option<&EventTime>,
                           wire: &WireTime,
                           field: &'static str|
     -> Result<(), WriteError> {
        let Some(time) = written else {
            return Ok(());
        };
        let (Some(instant), Some(_)) = (
            time.instant(),
            time.timezone().filter(|zone| !zone.is_empty()),
        ) else {
            return Ok(());
        };
        let refusal = WriteError {
            field,
            reason: ZONE_DEFINITION,
        };
        match wire {
            WireTime::Instant(read)
                if read.duration_since(instant).abs() < jiff::SignedDuration::from_secs(1) =>
            {
                Ok(())
            }
            WireTime::Wall(Some(_), _) => Ok(()),
            _ => Err(refusal),
        }
    };
    let Some(start_prop) = pick_datetime(&named("DTSTART")) else {
        // A body with no DTSTART (tolerated by the projection) has nothing
        // to order an end against, but an end written into it is still
        // checked against the definition it is written under.
        if end.is_some()
            && let Some(end_prop) = pick_datetime(&named("DTEND"))
        {
            let end_wire = wire_time(end_prop, &zones).ok_or(UNORDERED)?;
            if end_wire == WireTime::Unevaluable {
                return Err(WriteError {
                    field: "end",
                    reason: ZONE_DEFINITION,
                }
                .into());
            }
            explicit_intent(end, &end_wire, "end")?;
        }
        return Ok(body.to_string());
    };
    let start_wire = wire_time(start_prop, &zones).ok_or(UNORDERED)?;
    explicit_intent(start, &start_wire, "start")?;
    // A start written under a definition this crate cannot evaluate is
    // refused whether or not an end is there to order it against: the same
    // edit must not pass on a DURATION event and fail on a DTEND one.
    if start.is_some() && start_wire == WireTime::Unevaluable {
        return Err(WriteError {
            field: "start",
            reason: ZONE_DEFINITION,
        }
        .into());
    }
    let Some(end_prop) = pick_datetime(&named("DTEND")) else {
        let Some(duration) = block
            .props
            .iter()
            .find(|prop| prop.name == "DURATION")
            .and_then(|prop| shared_dates::RfcDuration::parse(&prop.value))
        else {
            return Ok(body.to_string());
        };
        if matches!(start_wire, WireTime::Date(_)) && duration.has_time {
            return Err(UNORDERED.into());
        }
        // An end the writer wrote with no DTEND is a second-pass end written
        // as an exact DURATION (attached or explicit instant alike), which
        // runs from the start as the server reads it, and a body definition
        // can move that start.
        if let Some(asked) = end.and_then(|end| end.instant().or(end.resolved_instant())) {
            let landed = match start_wire {
                WireTime::Instant(at) => duration
                    .as_exact()
                    .and_then(|exact| at.checked_add(exact).ok()),
                _ => None,
            };
            if landed.is_none_or(|landed| {
                landed.duration_since(asked).abs() >= jiff::SignedDuration::from_secs(1)
            }) {
                return Err(WriteError {
                    field: "end",
                    reason: ZONE_DEFINITION,
                }
                .into());
            }
        }
        return Ok(body.to_string());
    };
    let end_wire = wire_time(end_prop, &zones).ok_or(UNORDERED)?;
    explicit_intent(end, &end_wire, "end")?;
    let ordering = match (&start_wire, &end_wire) {
        (WireTime::Unevaluable, _) | (_, WireTime::Unevaluable) => {
            return Err(WriteError {
                field: "end",
                reason: ZONE_DEFINITION,
            }
            .into());
        }
        (WireTime::Instant(from), WireTime::Instant(to)) => to.cmp(from),
        (WireTime::Date(from), WireTime::Date(to)) => {
            if to > from {
                return Ok(body.to_string());
            }
            return Err(UNORDERED.into());
        }
        (WireTime::Wall(from_label, from), WireTime::Wall(to_label, to))
            if from_label == to_label =>
        {
            to.cmp(from)
        }
        _ => return Err(UNORDERED.into()),
    };
    match ordering {
        std::cmp::Ordering::Greater => Ok(body.to_string()),
        std::cmp::Ordering::Less => Err(UNORDERED.into()),
        std::cmp::Ordering::Equal => {
            // Equal on the wire at whole seconds, but asked for in reverse
            // (09:00:00.900 -> 09:00:00.100): unordered, not zero-length.
            // Only explicit instants count: the body's definition just read
            // the pair as equal, and that reading is the one the server makes.
            if let (Some(from), Some(to)) = (asked.0.instant(), asked.1.instant())
                && to < from
            {
                return Err(UNORDERED.into());
            }
            // A reminder relative to the end needs a DTEND or DURATION
            // (RFC 5545 section 3.6.6), and the zero-length form has neither:
            // refused rather than written with a reminder the server drops.
            let end_relative = block.alarms.iter().flatten().any(|prop| {
                prop.name == "TRIGGER"
                    && prop
                        .param("RELATED")
                        .is_some_and(|related| related.eq_ignore_ascii_case("END"))
            });
            if end_relative {
                return Err(WriteError {
                    field: "end",
                    reason: "must follow start while a reminder is relative to the end",
                }
                .into());
            }
            let removed = block
                .props
                .iter()
                .zip(&block.span.prop_lines)
                .filter(|(prop, _)| prop.name == "DTEND" || prop.name == "DURATION")
                .map(|(_, line)| *line)
                .collect::<Vec<_>>();
            splice_lines(body, block.span.end, &removed, Vec::new(), &[])
                .ok_or(BoundsRefusal::Unreadable)
        }
    }
}

/// Whether `merged` restates the stored start `stored`, so a patch keeps the
/// stored `DTSTART` line as it is rather than rewriting it.
///
/// Per clock: a zoneless explicit instant (`Z`, or a legacy offset such as
/// `DTSTART:20260601T003000+0100`) is echoed by the same instant supplied
/// without a zone, however spelled; a zoned start by the same TZID spelling,
/// wall clock and instant (a second pass differs by instant alone); a floating
/// time or a date by the same value in the same mode. An Outlook user who
/// saves an untouched start changes nothing, so neither the stored spelling
/// nor the rule kept beside it is put at risk: before this, the legacy offset
/// echo was rewritten in UTC and, with a kept `RRULE` not proven alike there,
/// refused as a move.
fn start_is_echo(stored: &EventTime, merged: &EventTime, zones: &vtimezone::Zones) -> bool {
    if stored.value().is_empty() || stored.is_all_day() != merged.is_all_day() {
        return false;
    }
    if stored.is_all_day() {
        return stored.value() == merged.value();
    }
    let zone = |time: &EventTime| {
        time.timezone()
            .filter(|zone| !zone.is_empty())
            .map(str::to_owned)
    };
    match (zone(stored), zone(merged)) {
        // A zoned start given as an explicit instant is not an echo even when
        // it matches the tz-database projection: the resource's own
        // definition may read the stored line as another instant, so it is
        // written and checked against that definition.
        (Some(from), Some(to)) => {
            from == to
                && merged.instant().is_none()
                && event_naive_local(stored, zones).is_some()
                && event_naive_local(stored, zones) == event_naive_local(merged, zones)
                && stored.resolved_instant() == merged.resolved_instant()
        }
        (None, None) => match (stored.instant(), merged.instant()) {
            (Some(from), Some(to)) => from == to,
            (None, None) => {
                stored.local_datetime().is_some()
                    && stored.local_datetime() == merged.local_datetime()
            }
            _ => false,
        },
        // A start stored under a zone this resource resolves to one constant
        // offset (`Etc/GMT-1`, or a fixed definition of its own) is echoed by
        // the zoneless offset spelling of the same wall clock and instant on
        // that same offset: a caller that sent `00:30+01:00`, saw the series
        // stored on a fixed-offset zone, and saves the start untouched has not
        // moved it, and rewriting it in UTC would put a kept rule on another
        // clock. A DST zone never matches, since its offset is not constant.
        (Some(from), None) => {
            let Some(offset) = zones.zone(&from).as_ref().and_then(constant_offset) else {
                return false;
            };
            let (Some(at), Some(wall)) = (merged.instant(), merged.local_datetime()) else {
                return false;
            };
            Offset::UTC
                .to_timestamp(wall)
                .ok()
                .map(|utc| utc.duration_since(at))
                == Some(jiff::SignedDuration::from_secs(i64::from(offset.seconds())))
                && event_naive_local(stored, zones) == Some(wall)
        }
        _ => false,
    }
}

/// Write an event's end beside `start`: as `DTEND` (see `push_end`), or, for
/// an end in the second pass of a fall-back hour, as the exact `DURATION`
/// from the instant the server reads the written `DTSTART` as. A generated
/// fixed zone preserves the supplied start instant, so the same calculation
/// applies and an explicit end still uses its own clock.
///
/// A repeated wall clock under a TZID resolves to its earlier pass (RFC 5545
/// section 3.3.5), so no `DTEND` names the later one; a `DURATION` of
/// whole seconds does, since its time part is exact elapsed time. The
/// fallback is taken only for a verified fold (the end's wall clock in its
/// zone is ambiguous and the end is its later instant) with a start whose
/// written clock resolves to a known instant at or before it. Anything else
/// keeps the `REPEATED_HOUR` refusal.
fn push_end_after(
    lines: &mut Vec<String>,
    start: &EventTime,
    end: &EventTime,
    zones: &vtimezone::Zones,
) -> Result<(), WriteError> {
    let refusal = match push_end(lines, end, zones) {
        Err(refusal) if refusal.reason == REPEATED_HOUR => refusal,
        other => return other,
    };
    let duration = second_pass_duration(start, end, zones).ok_or(refusal)?;
    lines.push(format!("DURATION:{duration}"));
    Ok(())
}

fn second_pass_duration(
    start: &EventTime,
    end: &EventTime,
    zones: &vtimezone::Zones,
) -> Option<String> {
    let end_at = end.resolved_instant()?;
    let zone = end.timezone().and_then(|name| zones.zone(name))?;
    let wall = zone.to_datetime(end_at);
    let jiff::tz::AmbiguousOffset::Fold { after, .. } = zone.to_ambiguous_timestamp(wall).offset()
    else {
        return None;
    };
    if after.to_timestamp(wall).ok()? != end_at {
        return None;
    }
    // The start's instant is the one the written DTSTART reads as under the
    // resource's own definitions, the server's reading; `check_written_bounds`
    // still verifies the end lands where it was asked, from the start the
    // final body carries.
    let start_at = written_instant(start, zones)?;
    let elapsed = end_at.duration_since(start_at);
    // RFC 5545 section 3.8.2.5: a VEVENT duration is positive.
    if !elapsed.is_positive() || elapsed.subsec_nanos() != 0 {
        return None;
    }
    Some(format!("PT{}S", elapsed.as_secs()))
}

/// The instant a server reads the `DTSTART` this crate writes for `start` as:
/// the written wall clock resolved under its TZID, or the UTC instant of a
/// zoneless explicit one. `None` for a floating start or an unknown zone,
/// whose instant is not known here.
fn written_instant(start: &EventTime, zones: &vtimezone::Zones) -> Option<Timestamp> {
    if start.is_all_day() {
        return None;
    }
    let zone = start.timezone().filter(|zone| !zone.is_empty());
    match (zone, start.instant()) {
        (None, instant) => instant,
        (Some(name), _) => {
            let zone = zones.zone(name)?;
            let wall = event_naive_local(start, zones)?;
            zone.to_timestamp(wall).ok()
        }
    }
}

fn default_time() -> EventTime {
    EventTime::from_observed(String::new(), None)
}

/// An absent `STATUS` projects as `Confirmed`. RFC 5545 defines NO default for
/// `STATUS`; this follows universal practice (every calendar client treats an
/// event with no `STATUS` as confirmed) rather than spec text. `Unknown` then
/// means only an unrecognized value, such as `STATUS:X-WEIRD`.
fn event_status(value: Option<&str>) -> EventStatus {
    match value.unwrap_or("CONFIRMED").to_ascii_uppercase().as_str() {
        "CONFIRMED" => EventStatus::Confirmed,
        "TENTATIVE" => EventStatus::Tentative,
        "CANCELLED" => EventStatus::Cancelled,
        _ => EventStatus::Unknown,
    }
}

fn ical_event_status(status: EventStatus) -> &'static str {
    match status {
        EventStatus::Tentative => "TENTATIVE",
        EventStatus::Cancelled => "CANCELLED",
        EventStatus::Confirmed | EventStatus::Unknown => "CONFIRMED",
        _ => "CONFIRMED",
    }
}

fn organizer_from_property(prop: &Prop) -> Option<EventOrganizer> {
    Some(EventOrganizer {
        address: cal_address(&prop.value)?,
        // A pure RFC 6868 decode. Legacy Exchange text escapes are resolved
        // before tokenization by `normalize_exchange_cn_param`; applying
        // `unescape_text` again here would eat a literal backslash.
        name: prop.text_param("CN"),
    })
}

fn organizer_to_line(organizer: &EventOrganizer) -> Result<String, WriteError> {
    let mut line = String::from("ORGANIZER");
    if let Some(name) = &organizer.name {
        line.push_str(";CN=");
        line.push_str(&param_value("organizer name", name)?);
    }
    push_cal_address(&mut line, "organizer address", &organizer.address)?;
    Ok(line)
}

/// The scheduling identity of a `CAL-ADDRESS` value: a `mailto:` mailbox,
/// or any other well-formed URI (`urn:uuid:`, `sip:`, ...) kept as written so
/// an Outlook user sees, keeps and can remove that attendee. A value that is
/// neither projects nothing, and an attendee edit keeps its line untouched.
pub(crate) fn cal_address(value: &str) -> Option<CalendarAddress> {
    let (scheme, target) = value.split_once(':')?;
    if !scheme.eq_ignore_ascii_case("mailto") {
        return bifrost_types::is_scheduling_uri(value).then(|| CalendarAddress::Uri(value.into()));
    }

    // Split URI delimiters before decoding, so an escaped '?' or ',' stays
    // part of the mailbox. A recipient list cannot identify a single guest.
    let mailbox = target
        .split_once('?')
        .map_or(target, |(mailbox, _)| mailbox);
    if target.contains('#')
        || mailbox.contains(',')
        || mailbox.split('%').skip(1).any(|tail| {
            !tail
                .as_bytes()
                .get(..2)
                .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
        })
    {
        return None;
    }
    let email = percent_encoding::percent_decode_str(mailbox)
        .decode_utf8()
        .ok()?;
    bifrost_mime::parse_addr_spec(&email)?;
    Some(CalendarAddress::Email(email.into_owned()))
}

pub(crate) fn same_cal_address(a: &CalendarAddress, b: &CalendarAddress) -> bool {
    match (a, b) {
        (CalendarAddress::Email(a), CalendarAddress::Email(b)) => {
            // Local parts can be case-sensitive. The invited mailbox must
            // belong to this principal before the user can answer for it.
            bifrost_mime::parse_addr_spec(a)
                .zip(bifrost_mime::parse_addr_spec(b))
                .is_some_and(|(a, b)| a.same_mailbox(&b))
        }
        (CalendarAddress::Uri(a), CalendarAddress::Uri(b)) => a
            .split_once(':')
            .zip(b.split_once(':'))
            .is_some_and(|((a_scheme, a_rest), (b_scheme, b_rest))| {
                a_scheme.eq_ignore_ascii_case(b_scheme) && a_rest == b_rest
            }),
        _ => false,
    }
}

// RFC 6068 section 2 permits these characters literally in one mailbox URI.
const MAILTO_ENCODE: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'!')
    .remove(b'$')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')')
    .remove(b'*')
    .remove(b'+')
    .remove(b'@');

pub(crate) fn calendar_address_uri(address: &CalendarAddress) -> Option<String> {
    match address {
        CalendarAddress::Email(email) if bifrost_mime::parse_addr_spec(email).is_some() => {
            Some(format!(
                "mailto:{}",
                percent_encoding::utf8_percent_encode(email, MAILTO_ENCODE)
            ))
        }
        CalendarAddress::Uri(uri) if bifrost_types::is_scheduling_uri(uri) => Some(uri.clone()),
        _ => None,
    }
}

fn push_cal_address(
    line: &mut String,
    field: &'static str,
    address: &CalendarAddress,
) -> Result<(), WriteError> {
    let uri = calendar_address_uri(address).ok_or(WriteError {
        field,
        reason: "is not a scheduling address",
    })?;
    line.push(':');
    line.push_str(&uri);
    Ok(())
}

fn attendee_from_property(prop: &Prop) -> Option<EventAttendee> {
    Some(EventAttendee {
        address: cal_address(&prop.value)?,
        name: prop.text_param("CN"),
        role: attendee_role(prop.param("ROLE"), prop.param("CUTYPE")),
        status: rsvp_status(prop.param("PARTSTAT")),
    })
}

fn attendee_to_line(attendee: &EventAttendee) -> Result<String, WriteError> {
    let mut line = String::from("ATTENDEE");
    if let Some(name) = &attendee.name {
        line.push_str(";CN=");
        line.push_str(&param_value("attendee name", name)?);
    }
    match attendee.role {
        AttendeeRole::Resource => line.push_str(";CUTYPE=RESOURCE"),
        AttendeeRole::Informational => line.push_str(";CUTYPE=INDIVIDUAL"),
        _ => {}
    }
    line.push_str(";ROLE=");
    line.push_str(ical_attendee_role(attendee.role));
    if attendee.role == AttendeeRole::Informational {
        line.push_str(";RSVP=FALSE");
    }
    line.push_str(";PARTSTAT=");
    line.push_str(ical_rsvp_status(attendee.status));
    push_cal_address(&mut line, "attendee address", &attendee.address)?;
    Ok(line)
}

/// `ROLE=NON-PARTICIPANT` is both RFC 5545's information-only recipient and
/// how Outlook, Exchange and earlier bifrost writes mark a room or resource,
/// often with no `CUTYPE`. A bare one keeps reading as a resource, so no line
/// already on a server changes meaning; it is an information-only recipient
/// only when `CUTYPE` says it is a person or group. Writes always say which:
/// a resource carries `CUTYPE=RESOURCE`, an information-only recipient
/// `CUTYPE=INDIVIDUAL` (or its stored `GROUP`) with `RSVP=FALSE`.
fn ical_attendee_role(role: AttendeeRole) -> &'static str {
    match role {
        AttendeeRole::Optional => "OPT-PARTICIPANT",
        AttendeeRole::Resource | AttendeeRole::Informational => "NON-PARTICIPANT",
        AttendeeRole::Chair => "CHAIR",
        _ => "REQ-PARTICIPANT",
    }
}

fn is_person_cutype(value: &str) -> bool {
    let value = value.trim_matches('"');
    value.eq_ignore_ascii_case("INDIVIDUAL") || value.eq_ignore_ascii_case("GROUP")
}

fn ical_rsvp_status(status: RsvpStatus) -> &'static str {
    match status {
        RsvpStatus::Accepted => "ACCEPTED",
        RsvpStatus::Declined => "DECLINED",
        RsvpStatus::Tentative => "TENTATIVE",
        RsvpStatus::Delegated => "DELEGATED",
        _ => "NEEDS-ACTION",
    }
}

fn attendee_edit(
    raw: &str,
    value: &str,
    stored: &EventAttendee,
    edited: &EventAttendee,
) -> Result<String, PatchError> {
    let header = raw
        .strip_suffix(value)
        .and_then(|header| header.strip_suffix(':'))
        .ok_or(PatchError::NoSpliceableVevent)?;
    let (name, mut rest) = header.split_once(';').unwrap_or((header, ""));
    let mut out = name.to_owned();
    let role_changed = stored.role != edited.role;
    let mut kept_person_cutype = false;

    // Preserve every unedited parameter's wire spelling. In particular, an
    // Outlook user editing a guest expects SCHEDULE-AGENT=NONE to keep server
    // scheduling disabled for that guest.
    while !rest.is_empty() {
        let (key, tail) = rest.split_once('=').ok_or(PatchError::NoSpliceableVevent)?;
        let mut quoted = false;
        let mut value_start = true;
        let mut escaped = false;
        // Follow the parser's quoted-list boundaries and preserve the legacy
        // unquoted Exchange CN spelling that its normalization accepts.
        let legacy_cn = key.eq_ignore_ascii_case("CN") && !tail.starts_with('"');
        let end = tail
            .bytes()
            .position(|byte| {
                let delimiter = byte == b';' && !quoted && !escaped;
                if byte == b'"' && (quoted || value_start) {
                    quoted = !quoted;
                }
                value_start = byte == b',' && !quoted && !escaped;
                escaped = legacy_cn && !quoted && !escaped && byte == b'\\';
                delimiter
            })
            .unwrap_or(tail.len());
        // A role change into or out of NON-PARTICIPANT also decides CUTYPE
        // and RSVP, which say whether that role is a resource or an
        // information-only recipient and whether a reply is asked for. A
        // stored person or group CUTYPE survives a change to an
        // information-only copy; any other kind it contradicts is replaced.
        let stored_value = &tail[..end];
        let drop_kind = role_changed
            && key.eq_ignore_ascii_case("CUTYPE")
            && match edited.role {
                AttendeeRole::Informational => {
                    let person = is_person_cutype(stored_value);
                    kept_person_cutype |= person;
                    !person
                }
                AttendeeRole::Resource => true,
                _ => false,
            };
        let drop_rsvp = role_changed
            && key.eq_ignore_ascii_case("RSVP")
            && (edited.role == AttendeeRole::Informational
                || stored.role == AttendeeRole::Informational);
        if !(key.eq_ignore_ascii_case("CN") && stored.name != edited.name
            || key.eq_ignore_ascii_case("ROLE") && stored.role != edited.role
            || key.eq_ignore_ascii_case("PARTSTAT") && stored.status != edited.status
            || drop_kind
            || drop_rsvp)
        {
            out.push(';');
            out.push_str(&rest[..key.len() + 1 + end]);
        }
        rest = tail.get(end + 1..).unwrap_or_default();
    }

    if stored.name != edited.name
        && let Some(name) = &edited.name
    {
        out.push_str(";CN=");
        out.push_str(&param_value("attendee name", name)?);
    }
    if role_changed {
        match edited.role {
            AttendeeRole::Resource => out.push_str(";CUTYPE=RESOURCE"),
            AttendeeRole::Informational if !kept_person_cutype => {
                out.push_str(";CUTYPE=INDIVIDUAL");
            }
            _ => {}
        }
        out.push_str(";ROLE=");
        out.push_str(ical_attendee_role(edited.role));
        if edited.role == AttendeeRole::Informational {
            out.push_str(";RSVP=FALSE");
        } else if stored.role == AttendeeRole::Informational {
            out.push_str(";RSVP=TRUE");
        }
    }
    if stored.status != edited.status {
        out.push_str(";PARTSTAT=");
        out.push_str(ical_rsvp_status(edited.status));
    }
    out.push(':');
    out.push_str(value);
    Ok(out)
}

fn attendee_role(value: Option<&str>, cutype: Option<&str>) -> AttendeeRole {
    match value.unwrap_or_default().to_ascii_uppercase().as_str() {
        "REQ-PARTICIPANT" => AttendeeRole::Required,
        "OPT-PARTICIPANT" => AttendeeRole::Optional,
        "NON-PARTICIPANT" if cutype.is_some_and(is_person_cutype) => AttendeeRole::Informational,
        "NON-PARTICIPANT" => AttendeeRole::Resource,
        "CHAIR" => AttendeeRole::Chair,
        _ => AttendeeRole::Unknown,
    }
}

fn rsvp_status(value: Option<&str>) -> RsvpStatus {
    match value.unwrap_or_default().to_ascii_uppercase().as_str() {
        "ACCEPTED" => RsvpStatus::Accepted,
        "DECLINED" => RsvpStatus::Declined,
        "TENTATIVE" => RsvpStatus::Tentative,
        "DELEGATED" => RsvpStatus::Delegated,
        "NEEDS-ACTION" => RsvpStatus::NeedsAction,
        _ => RsvpStatus::Unknown,
    }
}

fn push_optional(
    lines: &mut Vec<String>,
    name: &str,
    field: &'static str,
    value: Option<&str>,
) -> Result<(), WriteError> {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        lines.push(format!("{name}:{}", text_value(field, value)?));
    }
    Ok(())
}

fn push_vtimezones(
    lines: &mut Vec<String>,
    event: &EventCreate,
    bounds: [&EventTime; 2],
    zones: &vtimezone::Zones,
    fixed: Option<&FixedStart>,
) -> Result<(), WriteError> {
    if let Some(component) = fixed.and_then(FixedStart::component) {
        lines.extend(component);
    }
    if event.is_all_day() {
        return Ok(());
    }
    let mut tzids = Vec::new();
    for tzid in bounds
        .into_iter()
        .filter(|bound| !bound.value().is_empty())
        .filter_map(EventTime::timezone)
        .filter(|tzid| !tzid.is_empty())
    {
        if !fixed.is_some_and(|fixed| fixed.name == tzid) && !tzids.contains(&tzid) {
            tzids.push(tzid);
        }
    }
    let (floor, ceiling) = vtimezone_coverage(&event.recurrence, bounds, zones);
    for tzid in tzids {
        if let Some(component) = zones.component(tzid) {
            lines.extend_from_slice(component);
            continue;
        }
        let text = text_value("vtimezone tzid", tzid)?;
        // The zone's real transitions from the tz database, the rules every
        // bifrost reader resolves the TZID by, so a server that trusts the
        // supplied component reads every occurrence of a series on the offset
        // its date has: an Oslo weekly meeting at 09:00 stays at 09:00 across
        // DST. `canonical_tzid` folds Windows/Exchange names to IANA for the
        // lookup; the component keeps the name the DTSTART spells. A zone the
        // tz database does not know gets a bare VTIMEZONE: asserting an offset
        // for it would be inventing one, and the bare component still names
        // the TZID for a server that resolves it itself.
        match known_zone(Some(tzid)) {
            Some(zone) => lines.extend(vtimezone_component(&text, &zone, floor, ceiling)),
            None => lines.extend([
                "BEGIN:VTIMEZONE".to_string(),
                format!("TZID:{text}"),
                "END:VTIMEZONE".to_string(),
            ]),
        }
    }
    Ok(())
}

/// Margin around every civil date an event names when bounding the
/// transitions its VTIMEZONE carries: wider than any offset, so a value in a
/// gap or fold has the transition that shapes it inside the definition.
const VTIMEZONE_MARGIN: jiff::SignedDuration = jiff::SignedDuration::from_hours(48);
/// How far past its start a created event's VTIMEZONE reaches at least: a
/// one-off or bounded series is still edited later (dragged to July, made
/// weekly), and a patch keeps the component the create wrote.
const VTIMEZONE_CUSHION: jiff::SignedDuration = jiff::SignedDuration::from_hours(24 * 366 * 10);
/// How far past its start an open-ended or `COUNT` series' VTIMEZONE reaches.
/// Past it a server that trusts the component reads the last offset in it,
/// the recorded approximation: jiff gives the transitions, not a recurring
/// rule a VTIMEZONE observance could carry instead.
const VTIMEZONE_OPEN_SERIES: jiff::SignedDuration =
    jiff::SignedDuration::from_hours(24 * 366 * 100);

/// The instants a created event's VTIMEZONE must cover: from before the
/// earliest civil date it writes (start, end, RDATE / EXDATE values and
/// period ends) to after the latest of those, its rule's `UNTIL`, and the
/// cushion past its start.
fn vtimezone_coverage(
    recurrence: &EventRecurrence,
    bounds: [&EventTime; 2],
    zones: &vtimezone::Zones,
) -> (Timestamp, Timestamp) {
    let mut dates: Vec<civil::Date> = Vec::new();
    for time in bounds {
        if let Some(wall) = event_naive_local(time, zones) {
            dates.push(wall.date());
        }
    }
    // A key or value form this writer does not know has no date to cover;
    // the cushion past the start still applies.
    let key_date = |key: &OccurrenceKey| match key {
        OccurrenceKey::Date(date) => Some(*date),
        OccurrenceKey::DateTime(wall) => Some(wall.date()),
        _ => None,
    };
    for value in &recurrence.rdate {
        match value {
            RecurrenceDate::Occurrence(key) => dates.extend(key_date(key)),
            RecurrenceDate::Period(period) => {
                dates.push(period.start.date());
                let end = match period.end {
                    shared_dates::PeriodEnd::At(end) => Some(end.date()),
                    shared_dates::PeriodEnd::Duration(duration) => {
                        let days = duration
                            .days
                            .saturating_add(duration.exact.as_secs().abs() / 86_400)
                            .saturating_add(1);
                        period
                            .start
                            .date()
                            .checked_add(jiff::Span::new().days(days.min(3_000_000)))
                            .ok()
                    }
                    _ => None,
                };
                dates.extend(end);
            }
            _ => {}
        }
    }
    dates.extend(recurrence.exdate.iter().filter_map(key_date));
    let rule = recurrence.parsed_rule().ok().flatten();
    let mut open_series = false;
    if let Some(rule) = &rule {
        match rule.until().and_then(until_date) {
            Some(until) => dates.push(until),
            None => open_series = true,
        }
    }
    let at_midnight = |date: civil::Date| {
        Offset::UTC
            .to_timestamp(date.to_datetime(civil::Time::midnight()))
            .ok()
    };
    let earliest = dates.iter().min().copied().and_then(at_midnight);
    let latest = dates.iter().max().copied().and_then(at_midnight);
    let start = event_naive_local(bounds[0], zones)
        .and_then(|wall| at_midnight(wall.date()))
        .or(earliest)
        .unwrap_or(Timestamp::UNIX_EPOCH);
    let floor = earliest
        .unwrap_or(start)
        .checked_sub(VTIMEZONE_MARGIN)
        .unwrap_or(Timestamp::MIN);
    let reach = if open_series {
        VTIMEZONE_OPEN_SERIES
    } else {
        VTIMEZONE_CUSHION
    };
    let cushioned = start.checked_add(reach).unwrap_or(Timestamp::MAX);
    let explicit = latest
        .unwrap_or(start)
        .checked_add(VTIMEZONE_MARGIN)
        .unwrap_or(Timestamp::MAX);
    (floor, cushioned.max(explicit))
}

/// The date an `UNTIL` falls on, `None` for a form this writer does not know
/// (the series is then covered as open-ended).
fn until_date(until: bifrost_types::calendar::RecurrenceUntil) -> Option<civil::Date> {
    match until {
        bifrost_types::calendar::RecurrenceUntil::DateTime { date, .. }
        | bifrost_types::calendar::RecurrenceUntil::Date(date) => Some(date),
        _ => None,
    }
}

/// One VTIMEZONE for `zone`, its TZID spelled `tzid` (already escaped as
/// TEXT), holding the offset in force at `floor` and every transition in
/// `(floor, until]`. Transitions are discrete observances (RFC 5545 section
/// 3.6.5): one block per offset pair and kind, its first onset as `DTSTART`
/// and the rest as one `RDATE`, each onset on the wall clock before it. The
/// kind is the zone's own DST flag after the transition, so a negative DST or
/// a political offset change is labelled as the tz database labels it.
fn vtimezone_component(
    tzid: &str,
    zone: &TimeZone,
    floor: Timestamp,
    until: Timestamp,
) -> Vec<String> {
    let kind = |at: Timestamp| {
        if zone.to_offset_info(at).dst().is_dst() {
            "DAYLIGHT"
        } else {
            "STANDARD"
        }
    };
    let base = zone.to_offset(floor);
    let mut lines = vec![
        "BEGIN:VTIMEZONE".to_string(),
        format!("TZID:{tzid}"),
        // The offset in force at the floor, from before any value the
        // definition is asked about.
        format!("BEGIN:{}", kind(floor)),
        "DTSTART:16010101T000000".to_string(),
        format!("TZOFFSETFROM:{}", format_utc_offset(base)),
        format!("TZOFFSETTO:{}", format_utc_offset(base)),
        format!("END:{}", kind(floor)),
    ];
    type Observance<'a> = (Offset, Offset, &'a str);
    let mut groups: Vec<(Observance<'_>, Vec<civil::DateTime>)> = Vec::new();
    for at in zone
        .following(floor)
        .map(|transition| transition.timestamp())
        .filter(|at| *at > floor)
        .take_while(|at| *at <= until)
    {
        let before = zone.to_offset(
            at.checked_sub(jiff::SignedDuration::from_nanos(1))
                .unwrap_or(at),
        );
        let after = zone.to_offset(at);
        // A change of abbreviation or DST flag alone moves no wall clock.
        if before == after {
            continue;
        }
        let key = (before, after, kind(at));
        let local = before.to_datetime(at);
        match groups.iter_mut().find(|(group, _)| *group == key) {
            Some((_, locals)) => locals.push(local),
            None => groups.push((key, vec![local])),
        }
    }
    let stamp = |local: &civil::DateTime| local.strftime("%Y%m%dT%H%M%S").to_string();
    for ((from, to, block), locals) in groups {
        lines.push(format!("BEGIN:{block}"));
        lines.push(format!("DTSTART:{}", stamp(&locals[0])));
        if locals.len() > 1 {
            let rest: Vec<String> = locals[1..].iter().map(stamp).collect();
            lines.push(format!("RDATE:{}", rest.join(",")));
        }
        lines.push(format!("TZOFFSETFROM:{}", format_utc_offset(from)));
        lines.push(format!("TZOFFSETTO:{}", format_utc_offset(to)));
        lines.push(format!("END:{block}"));
    }
    lines.push("END:VTIMEZONE".to_string());
    lines
}

/// The `CALDAV:timezone` text of a range read (RFC 4791 sections 7.3 and
/// 9.9): a VCALENDAR holding one VTIMEZONE for the viewer's zone, on which
/// the server reads floating times and DATE values.
///
/// The definition carries the zone's whole history up to `until`, not just
/// the window: a recurring master whose DTEND crosses a transition years
/// before the window sets the exact duration every occurrence inside it
/// inherits (RFC 5545 section 3.8.5.3), so a clipped definition would let
/// the server misjudge an occurrence the viewer sees. The caller passes the
/// window end plus a margin; a master later than that cannot shape an
/// occurrence in the window short of an RDATE before its own DTSTART.
/// The component is `vtimezone_component`, the one create writes too.
pub(crate) fn viewer_timezone_calendar(
    zone: &bifrost_types::calendar::ViewerZone,
    until: Timestamp,
) -> String {
    let mut lines = vec![
        "BEGIN:VCALENDAR".to_string(),
        "VERSION:2.0".to_string(),
        "PRODID:-//folknor//bifrost//EN".to_string(),
    ];
    lines.extend(vtimezone_component(
        zone.name(),
        zone.time_zone(),
        Timestamp::MIN,
        until,
    ));
    lines.push("END:VCALENDAR".to_string());
    fold_ical_lines(lines)
}

/// Derive the wall-clock `NaiveDateTime` an event time names. With a TZID the
/// stored value is a local wall-clock instant (mirrors `push_time`, which
/// strips the trailing `Z` and emits the date/time verbatim under the zone).
fn event_naive_local(time: &EventTime, zones: &vtimezone::Zones) -> Option<civil::DateTime> {
    match time.instant() {
        Some(instant) => Some(instant_wall(time, instant, zones)),
        None => time.local_datetime(),
    }
}

/// Whether two instants differ at the whole-second precision the wire carries.
fn apart(left: Timestamp, right: Timestamp) -> bool {
    left.duration_since(right).abs() >= jiff::SignedDuration::from_secs(1)
}

/// The tzdb zone a TZID names, through the Windows alias table.
fn known_zone(tzid: Option<&str>) -> Option<TimeZone> {
    tzid.and_then(|name| TimeZone::get(&canonical_tzid(name)).ok())
}

/// The wall clock an explicit instant is written as under its TZID: the
/// instant projected into the zone when the resource's context resolves it
/// (see `unknown_zone_wall` otherwise).
fn instant_wall(time: &EventTime, instant: Timestamp, zones: &vtimezone::Zones) -> civil::DateTime {
    time.timezone()
        .and_then(|name| zones.zone(name))
        .map_or_else(
            || unknown_zone_wall(time, instant),
            |tz| tz.to_datetime(instant),
        )
}

/// An explicit instant under a zone nobody defines keeps the value's own wall
/// clock (for a `Z` value, the UTC one), the only clock the caller stated, as
/// the JMAP writer does. That is a compatibility choice, not
/// instant-preserving: a server resolving the unknown name through a
/// definition of its own reads that clock in its offset.
fn unknown_zone_wall(time: &EventTime, instant: Timestamp) -> civil::DateTime {
    time.local_datetime()
        .unwrap_or_else(|| Offset::UTC.to_datetime(instant))
}

/// Format an offset as the iCalendar UTC-offset form `+HHMM` / `-HHMM`, with
/// seconds (`+HHMMSS`, RFC 5545 section 3.3.14) when it has them: a
/// historical local mean time dropped to the minute would put that onset at
/// the wrong instant.
fn format_utc_offset(offset: Offset) -> String {
    let total = offset.seconds();
    let sign = if total < 0 { '-' } else { '+' };
    let abs = total.abs();
    let hhmm = format!("{sign}{:02}{:02}", abs / 3600, (abs % 3600) / 60);
    match abs % 60 {
        0 => hhmm,
        seconds => format!("{hhmm}{seconds:02}"),
    }
}

/// Write `DTSTART`. An empty start is refused: `DTSTART:` is invalid
/// iCalendar, and unlike an end there is no honest reading of "no start" - the
/// event has no position. Providers project an empty `EventTime` for "did not
/// say", and a consumer's read-modify-write echoes it back here.
fn push_start(
    lines: &mut Vec<String>,
    time: &EventTime,
    zones: &vtimezone::Zones,
) -> Result<(), WriteError> {
    push_time(lines, "DTSTART", time, ("start", "start timezone"), zones)
}

/// Write `DTEND`, or nothing when the end is empty.
///
/// Unlike DTSTART, an empty end has an honest meaning in iCalendar: RFC 5545
/// allows a VEVENT with neither DTEND nor DURATION (zero-length for a
/// DATE-TIME start, one day for a DATE start), and this crate's own projection
/// yields an empty end for exactly such a body. So an empty end is "no end
/// stated" and is omitted, which round-trips: the stored event reads back with
/// an empty end again. It is neither refused (a valid read-then-create would
/// fail) nor written as `DTEND:` (invalid).
fn push_end(
    lines: &mut Vec<String>,
    time: &EventTime,
    zones: &vtimezone::Zones,
) -> Result<(), WriteError> {
    if time.value().is_empty() {
        return Ok(());
    }
    push_time(lines, "DTEND", time, ("end", "end timezone"), zones)
}

fn push_time(
    lines: &mut Vec<String>,
    name: &str,
    time: &EventTime,
    (field, timezone_field): (&'static str, &'static str),
    zones: &vtimezone::Zones,
) -> Result<(), WriteError> {
    plain_value(field, time.value())?;
    time.validate().map_err(|_| WriteError {
        field,
        reason: "is not a valid event time",
    })?;
    // An empty TZID (the projection yields `Some("")` for `TZID=`) is no zone:
    // `;TZID=:` is not a valid parameter, and the value must render as it does
    // for a zoneless time (a `Z` instant stays UTC).
    let zoneless;
    let time = if time.timezone() == Some("") {
        zoneless = EventTime::from_observed(time.value().to_owned(), None);
        &zoneless
    } else {
        time
    };
    let value = ical_time_from_event_time(time, field, zones)?;
    let timezone = time.timezone();
    if time.is_all_day() {
        lines.push(format!("{name};VALUE=DATE:{value}"));
    } else if let Some(tzid) = timezone {
        lines.push(format!(
            "{name};TZID={}:{}",
            param_value(timezone_field, tzid)?,
            value
        ));
    } else {
        lines.push(format!("{name}:{value}"));
    }
    Ok(())
}

/// The recurrence lines beside a `DTSTART` this write puts on the wire for
/// `start` (see `push_recurrence_on`).
#[cfg(test)]
fn push_recurrence(
    lines: &mut Vec<String>,
    recurrence: &EventRecurrence,
    start: &EventTime,
) -> Result<(), WriteError> {
    let zones = vtimezone::Zones::tzdb();
    push_recurrence_on(
        lines,
        recurrence,
        start,
        &wire_clock(start, &zones),
        &zones,
        None,
    )
}

/// The recurrence lines for an event whose start is `start`. The shared keys
/// are on the clock `start` names (`series_clock`) and are written on `wire`,
/// the clock of the `DTSTART` the body carries (`wire_clock` of a start this
/// write puts there, the stored start's own clock when it is kept), with the
/// `TZID`, `Z` or `VALUE=DATE` that clock needs. A kept zoneless offset start
/// has no RFC 5545 spelling for its dates, so they are written as UTC
/// instants (`spelled_clock`), which name the same occurrences. When a
/// fixed fallback is selected it supplies the written clock. A fixed TZID
/// needs the same UTC cutoff encoding on create and on recurrence replacement.
fn push_recurrence_on(
    lines: &mut Vec<String>,
    recurrence: &EventRecurrence,
    start: &EventTime,
    wire: &SeriesClock,
    zones: &vtimezone::Zones,
    fixed: Option<&FixedStart>,
) -> Result<(), WriteError> {
    let fixed_clock = fixed.map(FixedStart::clock);
    // The fallback labels the input clock without shifting any wall time.
    // Treat both sides as that clock so nominal RDATE periods stay nominal.
    let keys = fixed_clock
        .clone()
        .unwrap_or_else(|| series_clock(start, zones));
    let wire = fixed_clock.as_ref().unwrap_or(wire);
    if let Some(rule) = parsed_write_rule(recurrence)? {
        refuse_unsynchronized_rule(&rule, start, wire)?;
        let text = rule_text_on_clock(&rule, start, &keys, wire, false)?;
        lines.push(format!("RRULE:{}", plain_value("recurrence rrule", &text)?));
    }
    recurrence_dates::write_lines(
        lines,
        &recurrence.rdate,
        recurrence_dates::DateProperty::Rdate,
        &keys,
        wire,
    )?;
    let exdate = recurrence
        .exdate
        .iter()
        .copied()
        .map(RecurrenceDate::from)
        .collect::<Vec<_>>();
    recurrence_dates::write_lines(
        lines,
        &exdate,
        recurrence_dates::DateProperty::Exdate,
        &keys,
        wire,
    )?;
    // `recurrence_id` is read-side identity and never written. Both callers
    // write a series, not an exception of one: a create mints a fresh UID, so
    // a `RECURRENCE-ID` there would name a slot of no series (a copied
    // occurrence row is meant to become a standalone event, as JMAP, Google
    // and Graph creates make it), and a recurrence replacement targets the
    // master. An existing override keeps its stored line, since its patches
    // never rewrite the recurrence lines.
    Ok(())
}

/// The wall clock of `start` as the `DTSTART` written on `wire` spells it:
/// the instant converted into the wire clock's zone (a UTC-spelled start
/// under a `TZID` is read on that zone, where a Monday 00:30Z can be a
/// Sunday evening), else the start's own wall clock (a date, a floating
/// time, a clock with no resolvable zone).
fn written_wall(start: &EventTime, wire: &SeriesClock) -> Option<jiff::civil::DateTime> {
    if start.is_all_day() {
        return start.local_datetime();
    }
    match (start.instant(), wire.zone()) {
        (Some(at), Some(zone)) => Some(zone.to_datetime(at)),
        _ => start.local_datetime(),
    }
}

/// Whether `rule` is proven not to generate `start` as written on `wire`
/// (`RecurrenceRule::admits_start`); a pattern the predicate cannot judge,
/// or a start with no wall clock, is not.
fn rule_misses_start(rule: &RecurrenceRule, start: &EventTime, wire: &SeriesClock) -> bool {
    written_wall(start, wire).and_then(|wall| rule.admits_start(wall, start.is_all_day()))
        == Some(false)
}

/// Refuse a written rule (create, `Set` or `Rule`) whose pattern does not
/// generate the series start the body will carry. RFC 5545 leaves such an
/// RRULE / DTSTART pair undefined (servers differ on whether DTSTART is an
/// extra occurrence), and Graph drops the start: an Outlook user who asks
/// for every Tuesday from a Monday start does not expect a Monday meeting.
/// `Request(Malformed)`, as JMAP, Google and Graph refuse the same pair. An
/// `End` edit keeps the stored pattern and anchor, and is not judged.
fn refuse_unsynchronized_rule(
    rule: &RecurrenceRule,
    start: &EventTime,
    wire: &SeriesClock,
) -> Result<(), WriteError> {
    if rule_misses_start(rule, start, wire) {
        return Err(UNSYNCHRONIZED_RULE);
    }
    Ok(())
}

const UNSYNCHRONIZED_RULE: WriteError = WriteError {
    field: "recurrence rrule",
    reason: "does not generate the series start; move the start onto the pattern",
};

const START_OFF_PATTERN: WriteError = WriteError {
    field: "start",
    reason: "falls on a date the series' repeat pattern does not select; move the start onto the pattern or restate the recurrence",
};

fn rule_text_on_clock(
    rule: &RecurrenceRule,
    start: &EventTime,
    keys: &SeriesClock,
    wire: &SeriesClock,
    check_cutoff: bool,
) -> Result<String, WriteError> {
    if !shared_dates::rule_survives_rekey(rule, start, keys, wire) {
        return Err(RULE_REPRESENTATION);
    }
    if let Some(offset) = wire.name().and(wire.zone()).and_then(constant_offset)
        && !start.is_all_day()
    {
        return rule_on_fixed_clock(rule, offset);
    }
    // Rule and End author a new cutoff. A cutoff on a different clock can
    // drop the last meeting. Whole-schedule writes retain their existing
    // cutoff handling.
    if check_cutoff && let Some(until) = rule.until() {
        let compatible = match (start.kind(), until) {
            (EventTimeKind::Date(_), RecurrenceUntil::Date(_)) => true,
            (EventTimeKind::Floating(_), RecurrenceUntil::DateTime { utc, .. })
                if wire.name().is_none() && wire.zone().is_none() =>
            {
                !utc
            }
            (
                EventTimeKind::Zoned(_) | EventTimeKind::Offset(_) | EventTimeKind::Floating(_),
                RecurrenceUntil::DateTime { utc, .. },
            ) => utc,
            _ => false,
        };
        if !compatible {
            return Err(RULE_REPRESENTATION);
        }
    }
    Ok(rule.as_str().to_owned())
}

fn parsed_write_rule(recurrence: &EventRecurrence) -> Result<Option<RecurrenceRule>, WriteError> {
    recurrence.parsed_rule().map_err(|_| WriteError {
        field: "recurrence rrule",
        reason: "is not a valid recurrence rule",
    })
}

pub(crate) const RULE_OFF_CLOCK: &str = "cannot be represented on the written start clock; supply an explicit zone and a compatible cutoff";
const RULE_REPRESENTATION: WriteError = WriteError {
    field: "recurrence rrule",
    reason: RULE_OFF_CLOCK,
};

fn event_availability(value: Option<&str>) -> EventAvailability {
    match value.unwrap_or_default().to_ascii_uppercase().as_str() {
        "TRANSPARENT" => EventAvailability::Free,
        "OPAQUE" => EventAvailability::Busy,
        _ => EventAvailability::Unknown,
    }
}

fn event_visibility(value: Option<&str>) -> EventVisibility {
    match value.unwrap_or_default().to_ascii_uppercase().as_str() {
        "PUBLIC" => EventVisibility::Public,
        "PRIVATE" => EventVisibility::Private,
        "CONFIDENTIAL" => EventVisibility::Confidential,
        _ => EventVisibility::Default,
    }
}

fn transparency(availability: EventAvailability) -> &'static str {
    match availability {
        EventAvailability::Free => "TRANSPARENT",
        EventAvailability::Busy
        | EventAvailability::Tentative
        | EventAvailability::OutOfOffice
        | EventAvailability::Unknown => "OPAQUE",
        _ => "OPAQUE",
    }
}

fn classification(visibility: EventVisibility) -> Option<&'static str> {
    match visibility {
        EventVisibility::Public => Some("PUBLIC"),
        EventVisibility::Private => Some("PRIVATE"),
        EventVisibility::Confidential => Some("CONFIDENTIAL"),
        EventVisibility::Default => None,
        _ => None,
    }
}

/// Splice replacements into a body, operating on *physical* lines.
///
/// `insert_at` and `removed` are caldata `LineReader` line numbers taken from
/// the projection's own parse (`BlockSpan`): the line the replacements go
/// before, and the lines whose logical line they replace. The logical lines
/// are grouped here by the same reader, so a logical line is its head plus
/// every physical line up to the next head - fold continuations, and the
/// blank lines caldata skips inside a fold, alike.
///
/// Untouched logical lines, continuations included, are emitted byte for byte
/// (line endings normalized to CRLF); only the freshly emitted replacement
/// lines are folded, so a long preserved value round-trips losslessly. The
/// previous implementation of this unfolded the whole document and re-folded
/// it, re-wrapping every preserved line and, through an old WSP-eating
/// unfolder, losing characters.
///
/// Refuses (`None`) a body whose physical lines cannot be paired with the
/// reader's line numbers, and a body with no line at `insert_at`. Neither is
/// reachable from a well-formed parse; a silent mis-splice is the outcome that
/// is not allowed, so a disagreement is an error rather than a guess.
fn splice_lines(
    raw_ical: &str,
    insert_at: usize,
    removed: &[usize],
    replacements: Vec<String>,
    edited: &[(usize, String)],
) -> Option<String> {
    let physical = physical_lines(raw_ical);
    let mut heads = Vec::new();
    let mut unfolded = Vec::new();
    for line in LineReader::from_slice(raw_ical.as_bytes()) {
        let line = line.ok()?;
        heads.push(line.number());
        unfolded.push(line.as_str().to_owned());
    }
    // The pairing is verified, not assumed: every logical line, rebuilt from
    // the physical lines this function will emit, must equal what the reader
    // produced for it. A reader that broke lines differently (a bare CR, say)
    // makes the rebuilt text differ or the numbers run past the end, and the
    // body is refused.
    let start_of = |head: usize| head.checked_sub(1);
    let first_head = match heads.first() {
        Some(&head) => start_of(head)?,
        None => physical.len(),
    };
    if physical
        .get(..first_head)?
        .iter()
        .any(|line| !line.is_empty())
    {
        return None;
    }
    let mut groups = Vec::with_capacity(heads.len());
    for (index, &head) in heads.iter().enumerate() {
        let from = start_of(head)?;
        let to = match heads.get(index + 1) {
            Some(&next) => start_of(next)?,
            None => physical.len(),
        };
        let group = physical.get(from..to).filter(|group| !group.is_empty())?;
        let mut rebuilt = String::from(group[0]);
        for line in &group[1..] {
            if !line.is_empty() {
                rebuilt.push_str(line.get(1..)?);
            }
        }
        if rebuilt != unfolded[index] {
            return None;
        }
        groups.push((head, group));
    }
    if !groups.iter().any(|&(head, _)| head == insert_at) {
        return None;
    }

    let mut out = String::new();
    let mut replacements = Some(replacements);
    for line in &physical[..first_head] {
        out.push_str(line);
        out.push_str("\r\n");
    }
    for (head, group) in groups {
        if head == insert_at
            && let Some(replacements) = replacements.take()
        {
            out.push_str(&fold_ical_lines(replacements));
        }
        if removed.contains(&head) {
            continue;
        }
        if let Some((_, line)) = edited.iter().find(|(number, _)| *number == head) {
            out.push_str(&fold_ical_lines(vec![line.clone()]));
            continue;
        }
        for line in group {
            out.push_str(line);
            out.push_str("\r\n");
        }
    }
    Some(out)
}

/// The physical lines of a body, split exactly as caldata's `LineReader` splits
/// them: on `\n` only, dropping ONE `\r` directly before it, and a final
/// segment without a `\n` kept as is. `str::lines` differs at the edges (it
/// strips a further trailing `\r`), and a bare `\r` is a break to neither.
fn physical_lines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        match rest.split_once('\n') {
            Some((line, tail)) => {
                lines.push(line.strip_suffix('\r').unwrap_or(line));
                rest = tail;
            }
            None => {
                lines.push(rest);
                break;
            }
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::RecurrenceEdit;

    /// Test shim: the production writer refuses unwritable values; the older
    /// tests feed writable ones and read the body. The refusal tests call
    /// `super::create_to_ical` directly.
    fn create_to_ical(event: &EventCreate, uid: &str) -> String {
        super::create_to_ical(event, uid).expect("a writable event")
    }

    /// Test shim: the production projector is fallible (malformed bodies
    /// degrade to a per-resource skip); these tests feed well-formed input
    /// and expect a successful projection.
    fn parse_event(
        uri: String,
        calendar_id: CalendarId,
        etag: Option<String>,
        data: &str,
    ) -> CalendarEvent {
        event_from_ical(uri, calendar_id, etag, data, None).expect("valid iCalendar projects")
    }

    #[test]
    fn parses_basic_vevent() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            Some("e1".to_string()),
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Meet\\, now\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nATTENDEE;CN=Ada;PARTSTAT=ACCEPTED:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.uid.as_deref(), Some("u1"));
        assert_eq!(event.title.as_deref(), Some("Meet, now"));
        assert_eq!(event.start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(event.attendees[0].status, RsvpStatus::Accepted);
    }

    /// A nested component this projection does not model contributes NOTHING
    /// to the event. Its properties used to be appended to the master's prop
    /// list, where `pick_datetime`'s specificity ladder could prefer the
    /// sub-component's TZID-bearing DTSTART over the event's own UTC one -
    /// projecting the wrong time for the event.
    #[test]
    fn an_unknown_nested_component_does_not_leak_into_the_event() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Real\r\n\
             DTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\n\
             BEGIN:X-VENDOR-THING\r\nSUMMARY:Nested\r\n\
             DTSTART;TZID=Europe/Oslo:20200101T090000\r\n\
             BEGIN:VALARM\r\nTRIGGER:-PT5M\r\nEND:VALARM\r\n\
             END:X-VENDOR-THING\r\n\
             BEGIN:VALARM\r\nTRIGGER:-PT10M\r\nEND:VALARM\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.title.as_deref(), Some("Real"));
        assert_eq!(event.start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(event.start.timezone(), None);
        assert_eq!(
            event.reminders.len(),
            1,
            "an alarm inside the vendor component is not the event's reminder"
        );
    }

    /// RFC 5545 s3.3.6: the time parts of a duration are EXACT seconds, so
    /// `PT10H` across Europe/Oslo's spring-forward lands on 21:00 wall clock,
    /// not the 20:00 civil addition produces. The day and week parts stay
    /// nominal, so `P1D` over the same transition keeps its wall clock.
    #[test]
    fn a_duration_end_under_a_tzid_respects_the_dst_transition() {
        let event = |duration: &str| {
            parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                     DTSTART;TZID=Europe/Oslo:20260329T010000\r\n\
                     DURATION:{duration}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            )
        };

        // 01:00 + 10 exact hours over the 02:00 -> 03:00 jump is 12:00, where
        // DST-blind civil addition answers 11:00.
        let exact = event("PT10H").end.expect("resolved end");
        assert_eq!(exact.value(), "2026-03-29T12:00:00");
        assert_eq!(exact.timezone(), Some("Europe/Oslo"));

        // A nominal day keeps the wall clock across the same transition.
        assert_eq!(
            event("P1D").end.expect("resolved end").value(),
            "2026-03-30T01:00:00"
        );
    }

    fn duration_event(dtstart: &str, duration: &str) -> CalendarEvent {
        parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &format!(
                "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                 {dtstart}\r\nDURATION:{duration}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
            ),
        )
    }

    /// RFC 5545 s3.3.6: days nominal, time exact, the same split bifrost-jmap
    /// makes, so a mixed duration across a DST change ends where JMAP ends it.
    #[test]
    fn a_mixed_duration_adds_days_on_the_wall_clock_and_time_exactly() {
        let end = |dtstart: &str, duration: &str| {
            duration_event(dtstart, duration)
                .end
                .map(|end| end.value().to_string())
        };
        // 01:30 + one day is 01:30 on the spring-forward day, + one exact hour
        // crosses the 02:00 -> 03:00 jump: 03:30, not 02:30 in the gap.
        assert_eq!(
            end("DTSTART;TZID=Europe/Oslo:20260328T013000", "P1DT1H").as_deref(),
            Some("2026-03-29T03:30:00")
        );
        // A gap start resolves forward first; the day runs from there.
        assert_eq!(
            end("DTSTART;TZID=Europe/Oslo:20260329T023000", "P1D").as_deref(),
            Some("2026-03-30T03:30:00")
        );
        // Weeks are nominal days too.
        assert_eq!(
            end("DTSTART;TZID=Europe/Oslo:20260322T013000", "P1WT1H").as_deref(),
            Some("2026-03-29T03:30:00")
        );
        // Floating: wall-clock arithmetic, no transitions to honour.
        assert_eq!(
            end("DTSTART:20260328T013000", "P1DT1H").as_deref(),
            Some("2026-03-29T02:30:00")
        );
        // An instant start: a day is 24 elapsed hours.
        assert_eq!(
            end("DTSTART:20260328T013000Z", "P1DT1H").as_deref(),
            Some("2026-03-29T02:30:00Z")
        );
        // All-day: days and weeks only.
        assert_eq!(
            end("DTSTART;VALUE=DATE:20260328", "P1W").as_deref(),
            Some("2026-04-04")
        );
        assert_eq!(end("DTSTART;VALUE=DATE:20260328", "PT24H"), None);
        // Negative and malformed durations give no end.
        assert_eq!(
            end("DTSTART;TZID=Europe/Oslo:20260328T013000", "-PT1H"),
            None
        );
        assert_eq!(
            end("DTSTART;TZID=Europe/Oslo:20260328T013000", "P1.5D"),
            None
        );
    }

    /// A projected end in the second occurrence of a fall-back hour reads as
    /// a bare wall clock that names the first; an echo of it must leave the
    /// DURATION alone rather than write that earlier instant as DTEND.
    #[test]
    fn an_echoed_end_keeps_the_stored_duration() {
        let current = duration_event("DTSTART;TZID=Europe/Oslo:20261024T024500", "P1DT30M");
        let end = current.end.clone().expect("resolved end");
        assert_eq!(end.value(), "2026-10-25T02:15:00");

        let echo = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("renamed".to_string())),
                start: Some(current.start.clone()),
                end: Some(end),
                ..EventPatch::default()
            },
        )
        .expect("echo patch");
        assert!(echo.contains("DURATION:P1DT30M"), "{echo}");
        assert!(!echo.contains("DTEND"), "{echo}");

        let moved = patch_to_ical(
            &current,
            &EventPatch {
                end: Some(EventTime::from_observed(
                    "2026-10-25T05:00:00".to_string(),
                    Some("Europe/Oslo".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("end patch");
        assert!(
            moved.contains("DTEND;TZID=Europe/Oslo:20261025T050000"),
            "{moved}"
        );
        assert!(!moved.contains("DURATION"), "{moved}");

        // Inside the fold the projected end reads as earlier than the start;
        // an echo of the pair must still go through.
        let inside = duration_event("DTSTART;TZID=Europe/Oslo:20261025T024500", "PT30M");
        let inside_end = inside.end.clone().expect("resolved end");
        assert_eq!(inside_end.value(), "2026-10-25T02:15:00");
        let echo = patch_to_ical(
            &inside,
            &EventPatch {
                title: Some(Some("renamed".to_string())),
                start: Some(inside.start.clone()),
                end: Some(inside_end),
                ..EventPatch::default()
            },
        )
        .expect("echo inside the fold");
        assert!(echo.contains("DURATION:PT30M"), "{echo}");
    }

    /// BITES the second-pass end: the projection carries the later 02:15, and
    /// a write that cannot keep the stored DURATION (the start moved) writes
    /// that instant as an exact DURATION from the written start, since no
    /// DTEND under the TZID names it. A start moved over a stored DURATION is
    /// not ordered against the stale projected end.
    #[test]
    fn a_second_pass_end_is_written_as_an_exact_duration() {
        let inside = duration_event("DTSTART;TZID=Europe/Oslo:20261025T024500", "PT30M");
        let end = inside.end.clone().expect("resolved end");
        assert_eq!(
            end.resolved_instant(),
            Some("2026-10-25T01:15:00Z".parse().unwrap())
        );
        let moved = patch_to_ical(
            &inside,
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-10-25T02:40:00".to_string(),
                    Some("Europe/Oslo".to_string()),
                )),
                end: Some(end.clone()),
                ..EventPatch::default()
            },
        )
        .expect("second-pass end");
        // 02:40 first pass is 00:40Z; the end is 01:15Z.
        assert!(moved.contains("DURATION:PT2100S"), "{moved}");
        assert!(!moved.contains("DTEND"), "{moved}");

        let created = create_to_ical(
            &EventCreate {
                start: inside.start.clone(),
                end,
                ..writable_create()
            },
            "uid-1",
        );
        assert!(created.contains("DURATION:PT1800S"), "{created}");
        assert!(!created.contains("DTEND"), "{created}");

        let hour = duration_event("DTSTART;TZID=Europe/Oslo:20260602T120000", "PT1H");
        let later = patch_to_ical(
            &hour,
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-06-02T14:00:00".to_string(),
                    Some("Europe/Oslo".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("a start moved past the old projected end");
        assert!(later.contains("DURATION:PT1H"), "{later}");
        // A create writes the tz-database VTIMEZONE beside the pair, so the
        // server reads 02:45 as 03:45 summer time: ordered by instant, the
        // same pair is refused and its reverse is a valid half hour.
        let created = |start: &str, end: &str| {
            super::create_to_ical(&zoned_create(start, end, "Europe/Oslo"), "u1")
        };
        assert!(created("2026-03-29T02:45:00", "2026-03-29T03:15:00").is_err());
        assert!(created("2026-03-29T03:15:00", "2026-03-29T02:45:00").is_ok());
        // Under an unknown zone the emitted wall clocks are all that is known:
        // these instants are in order, the labels written are not.
        let unknown = super::create_to_ical(
            &zoned_create(
                "2026-06-02T10:00:00+02:00",
                "2026-06-02T09:30:00+00:00",
                "Nowhere/Unknown",
            ),
            "u1",
        );
        assert!(unknown.is_err());
        // Turned into a date, the same start would keep an hour DURATION no
        // date start can carry: refused, as before.
        assert!(
            patch_to_ical(
                &hour,
                &EventPatch {
                    start: Some(EventTime::from_observed("2026-06-03".to_string(), None)),
                    ..EventPatch::default()
                },
            )
            .is_err()
        );
    }

    /// A patch orders its bounds by the VTIMEZONE the resource carries, the
    /// definition the server reads them through: on a resource bifrost created
    /// (the tz database's transitions) Oslo 02:45 -> 03:15 on the
    /// spring-forward day is inverted and refused and its reverse saved; under
    /// a definition fixed at +01:00 there is no gap and the first is a valid
    /// half hour.
    #[test]
    fn a_patch_orders_by_the_resource_definition() {
        let oslo = |value: &str| {
            EventTime::from_observed(value.to_string(), Some("Europe/Oslo".to_string()))
        };
        let bounds = |start: &str, end: &str| EventPatch {
            start: Some(oslo(start)),
            end: Some(oslo(end)),
            ..EventPatch::default()
        };
        let created = super::create_to_ical(
            &zoned_create("2026-03-28T09:00:00", "2026-03-28T10:00:00", "Europe/Oslo"),
            "u1",
        )
        .expect("created");
        let ours = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &created,
        );
        assert_eq!(
            patch_to_ical(&ours, &bounds("2026-03-29T02:45:00", "2026-03-29T03:15:00")),
            Err(PatchError::Write(UNORDERED))
        );
        assert!(
            patch_to_ical(&ours, &bounds("2026-03-29T03:15:00", "2026-03-29T02:45:00")).is_ok()
        );

        let fixed = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART;TZID=Europe/Oslo:20260328T090000\r\nDTEND;TZID=Europe/Oslo:20260328T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(
            patch_to_ical(
                &fixed,
                &bounds("2026-03-29T02:45:00", "2026-03-29T03:15:00")
            )
            .is_ok()
        );
        assert!(
            patch_to_ical(
                &fixed,
                &bounds("2026-03-29T03:15:00", "2026-03-29T02:45:00")
            )
            .is_err()
        );
        // An explicit instant is encoded through the definition the resource
        // carries: 08:00Z is 09:00 on the fixed +01:00 clock, which the
        // server reads back as 08:00Z. Through the tz database it was 10:00
        // summer time, an hour late under this definition, and refused.
        let explicit = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-07-01T08:00:00Z".to_string(),
                Some("Europe/Oslo".to_string()),
            )),
            end: Some(oslo("2026-07-01T12:00:00")),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&fixed, &explicit).expect("encoded on the resource clock");
        assert!(
            body.contains("DTSTART;TZID=Europe/Oslo:20260701T090000\r\n"),
            "{body}"
        );

        // A definition this crate does not evaluate orders nothing: a bound
        // edit is refused, an edit that writes no bound is not.
        let monthly = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:20200101T000000\r\nRRULE:FREQ=MONTHLY\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART;TZID=Europe/Oslo:20260328T090000\r\nDTEND;TZID=Europe/Oslo:20260328T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(
            patch_to_ical(
                &monthly,
                &bounds("2026-06-01T09:00:00", "2026-06-01T10:00:00")
            ),
            Err(PatchError::Write(WriteError {
                field: "start",
                reason: ZONE_DEFINITION,
            }))
        );
        let renamed = EventPatch {
            title: Some(Some("Renamed".to_string())),
            ..EventPatch::default()
        };
        assert!(patch_to_ical(&monthly, &renamed).is_ok());
        // A start-only edit with no DTEND is refused under it too.
        let monthly_open = parse_event(
            "/cal/four.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:20200101T000000\r\nRRULE:FREQ=MONTHLY\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u4\r\nDTSTART;TZID=Europe/Oslo:20260328T090000\r\nDURATION:PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let start_only = EventPatch {
            start: Some(oslo("2026-06-01T09:00:00")),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&monthly_open, &start_only),
            Err(PatchError::Write(WriteError {
                field: "start",
                reason: ZONE_DEFINITION,
            }))
        );
        // An explicit instant matching the tz-database projection of the
        // stored line is no echo: under the fixed definition the stored July
        // 10:00 is 09:00Z, so asking for 08:00Z moves the meeting to 09:00.
        let july = parse_event(
            "/cal/five.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u5\r\nDTSTART;TZID=Europe/Oslo:20260701T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let explicit_echo = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-07-01T08:00:00Z".to_string(),
                Some("Europe/Oslo".to_string()),
            )),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&july, &explicit_echo).expect("a move, not an echo");
        assert!(
            body.contains("DTSTART;TZID=Europe/Oslo:20260701T090000\r\n"),
            "{body}"
        );
        // The projection reads the stored line through the same definition.
        assert_eq!(
            july.start.resolved_instant(),
            Some("2026-07-01T09:00:00Z".parse().unwrap())
        );
    }

    /// A resource's own VTIMEZONE is the projection's basis too: a definition
    /// redefining a known name gives its own instant, a custom zone resolves
    /// (its RDATE and EXDATE values read instead of dropping), and an
    /// unevaluable one attaches nothing and leaves a DURATION end unknown.
    #[test]
    fn the_projection_reads_the_resources_own_definition() {
        let custom = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Office\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0300\r\nTZOFFSETTO:+0300\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Office:20260601T090000\r\nDURATION:PT1H\r\nRRULE:FREQ=DAILY;COUNT=5\r\nEXDATE:20260603T060000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        // A custom fixed zone the tz database does not know reads back as the
        // offset time it means (see `resource_local_offset`).
        assert_eq!(
            custom.start,
            EventTime::parse("2026-06-01T09:00:00+03:00", None).unwrap()
        );
        assert_eq!(
            custom.start.resolved_instant(),
            Some("2026-06-01T06:00:00Z".parse().unwrap())
        );
        assert_eq!(
            custom.end,
            Some(EventTime::parse("2026-06-01T10:00:00+03:00", None).unwrap())
        );
        // The range REPORT guard sees the label again.
        let mut judged = vec![custom.clone()];
        restore_resource_local_labels(&mut judged);
        assert_eq!(judged[0].start.timezone(), Some("Office"));
        assert_eq!(judged[0].start.resolved_instant(), custom.start.instant());
        assert_eq!(
            judged[0].end.as_ref().and_then(EventTime::timezone),
            Some("Office")
        );
        assert!(!custom.recurrence.incomplete);
        assert_eq!(custom.recurrence.exdate, keys(&["2026-06-03T09:00:00"]));

        // An offset with seconds keeps them, so the bound does not move.
        let seconds = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Office\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+053015\r\nTZOFFSETTO:+053015\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART;TZID=Office:20260601T090000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(seconds.start.timezone(), None);
        assert_eq!(
            seconds.start.instant(),
            Some("2026-06-01T03:29:45Z".parse().unwrap())
        );
        assert_eq!(
            seconds.start.local_datetime(),
            Some("2026-06-01T09:00:00".parse().unwrap())
        );

        let unevaluable = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:20200101T000000\r\nRRULE:FREQ=MONTHLY\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART;TZID=Europe/Oslo:20260601T090000\r\nDURATION:PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(unevaluable.start.resolved_instant(), None);
        assert!(unevaluable.end.is_none());
    }

    /// A patch on a resource whose lines and VTIMEZONE say `W. Europe
    /// Standard Time` writes that name, not the canonical `Europe/Berlin`
    /// the projection labels it with, so the bound stays under the definition
    /// the body carries; a caller naming another zone gets it as given.
    #[test]
    fn a_patch_keeps_the_stored_tzid_spelling() {
        let stored = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:W. Europe Standard Time\r\nBEGIN:STANDARD\r\nDTSTART:16010101T030000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nRRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10\r\nEND:STANDARD\r\nBEGIN:DAYLIGHT\r\nDTSTART:16010101T020000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nRRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=3\r\nEND:DAYLIGHT\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=W. Europe Standard Time:20260701T090000\r\nDTEND;TZID=W. Europe Standard Time:20260701T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        // A fixed definition would read back as its offset
        // (`resource_local_offset`); the Exchange rule form keeps the label.
        assert_eq!(stored.start.timezone(), Some("Europe/Berlin"));
        assert_eq!(
            stored.start.resolved_instant(),
            Some("2026-07-01T07:00:00Z".parse().unwrap())
        );
        let berlin = |value: &str| {
            EventTime::from_observed(value.to_string(), Some("Europe/Berlin".to_string()))
        };
        let body = patch_to_ical(
            &stored,
            &EventPatch {
                start: Some(berlin("2026-07-01T09:15:00")),
                ..EventPatch::default()
            },
        )
        .expect("moved");
        assert!(
            body.contains("DTSTART;TZID=W. Europe Standard Time:20260701T091500\r\n"),
            "{body}"
        );
        assert!(!body.contains("Europe/Berlin"), "{body}");
        let body = patch_to_ical(
            &stored,
            &EventPatch {
                end: stored.end.clone(),
                start: Some(EventTime::from_observed(
                    "2026-07-01T08:30:00".to_string(),
                    Some("Europe/Paris".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("another zone");
        assert!(
            body.contains("DTSTART;TZID=Europe/Paris:20260701T083000\r\n"),
            "{body}"
        );
        // A caller naming another spelling the body defines gets that
        // definition, though both canonicalise alike.
        let both = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Berlin\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VTIMEZONE\r\nTZID:W. Europe Standard Time\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0200\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART;TZID=Europe/Berlin:20260601T090000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let body = patch_to_ical(
            &both,
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-06-02T09:00:00".to_string(),
                    Some("W. Europe Standard Time".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("the named definition");
        assert!(
            body.contains("DTSTART;TZID=W. Europe Standard Time:20260602T090000\r\n"),
            "{body}"
        );
    }

    /// A bound moved into a zone the body defines nothing for brings that
    /// zone's VTIMEZONE along, at calendar level, from the tz database; one
    /// the tz database does not know gets the bare component create writes.
    #[test]
    fn a_patch_into_a_new_zone_defines_it() {
        let stored = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260701T070000Z\r\nDTEND:20260701T080000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let york = |value: &str| {
            EventTime::from_observed(value.to_string(), Some("America/New_York".to_string()))
        };
        let body = patch_to_ical(
            &stored,
            &EventPatch {
                start: Some(york("2026-07-01T09:00:00")),
                end: Some(york("2026-07-01T10:00:00")),
                ..EventPatch::default()
            },
        )
        .expect("moved");
        assert!(
            body.contains("DTSTART;TZID=America/New_York:20260701T090000\r\n"),
            "{body}"
        );
        assert_eq!(body.matches("BEGIN:VTIMEZONE").count(), 1, "{body}");
        let zone = body.find("TZID:America/New_York\r\n").expect("defined");
        assert!(zone < body.find("BEGIN:VEVENT").unwrap(), "{body}");
        assert!(body.contains("TZOFFSETTO:-0400"), "{body}");
        let read = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        assert_eq!(
            read.start.resolved_instant(),
            Some("2026-07-01T13:00:00Z".parse().unwrap())
        );

        let body = patch_to_ical(
            &stored,
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-07-01T09:00:00".to_string(),
                    Some("Office Zone".to_string()),
                )),
                end: Some(EventTime::from_observed(
                    "2026-07-01T10:00:00".to_string(),
                    Some("Office Zone".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("unknown zone");
        assert!(
            body.contains("BEGIN:VTIMEZONE\r\nTZID:Office Zone\r\nEND:VTIMEZONE\r\n"),
            "{body}"
        );
    }

    /// The added definition covers every date the resource spells under the
    /// name, not only the one the patch wrote: a January 2025 override keyed
    /// on New York standard time keeps its key when the master's end is
    /// moved onto New York daylight time in July 2026.
    #[test]
    fn a_new_zone_definition_covers_untouched_references() {
        let raw = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260701T130000Z\r\nDTEND:20260701T140000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=America/New_York:20250105T090000\r\nDTSTART;TZID=America/New_York:20250105T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let ids = |body: &str| {
            events_from_ical(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                body,
            )
            .expect("projects")
            .into_iter()
            .map(|event| (event.id, event.start.resolved_instant()))
            .collect::<Vec<_>>()
        };
        let stored = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            raw,
        );
        let body = patch_to_ical(
            &stored,
            &EventPatch {
                end: Some(EventTime::from_observed(
                    "2026-07-01T10:30:00".to_string(),
                    Some("America/New_York".to_string()),
                )),
                ..EventPatch::default()
            },
        )
        .expect("end moved");
        assert!(body.contains("TZID:America/New_York\r\n"), "{body}");
        assert!(body.contains("TZOFFSETTO:-0500"), "{body}");
        assert_eq!(ids(&body)[1], ids(raw)[1]);

        // A UTC RDATE a century and a half out is a key on the New York
        // series clock, so the definition reaches past it too.
        let raw = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART;TZID=America/New_York:20260701T090000\r\nRDATE:20260702T130000Z, 21760101T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let stored = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            raw,
        );
        let body = patch_to_ical(
            &stored,
            &EventPatch {
                start: Some(EventTime::from_observed(
                    "2026-07-01T10:00:00".to_string(),
                    Some("America/New_York".to_string()),
                )),
                // A move over kept RDATE values is refused unless the
                // recurrence is restated with it.
                recurrence: Some(RecurrenceEdit::Set(stored.recurrence.clone())),
                ..EventPatch::default()
            },
        )
        .expect("start moved");
        assert!(body.contains("2176"), "{body}");
        assert!(body.contains("TZID:America/New_York\r\n"), "{body}");
    }

    /// A timed end naming the same time as the start is written as no end
    /// (RFC 5545 section 3.6.1 zero-length), since a DTEND must be later;
    /// a start moved onto a kept DTEND drops that DTEND too.
    #[test]
    fn an_end_equal_to_the_start_is_written_as_zero_length() {
        let body = super::create_to_ical(
            &zoned_create("2026-06-02T09:00:00", "2026-06-02T09:00:00", "Europe/Oslo"),
            "u1",
        )
        .expect("zero-length saves");
        assert!(!body.contains("DTEND"), "{body}");
        assert!(!body.contains("DURATION"), "{body}");
        assert!(
            body.contains("DTSTART;TZID=Europe/Oslo:20260602T090000\r\n"),
            "{body}"
        );

        let stored = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T090000Z\r\nDTEND:20260602T100000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let onto_end = EventPatch {
            start: Some(EventTime::parse("2026-06-02T10:00:00Z", None).unwrap()),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&stored, &onto_end).expect("zero-length");
        assert!(body.contains("DTSTART:20260602T100000Z\r\n"), "{body}");
        assert!(!body.contains("DTEND"), "{body}");
        // A start past the kept end by less than the written second is
        // reversed, not zero-length.
        let past_end = EventPatch {
            start: Some(EventTime::parse("2026-06-02T10:00:00.900Z", None).unwrap()),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&stored, &past_end),
            Err(PatchError::Write(UNORDERED))
        );
        // Two dates stay strict: an all-day end equal to its start is no day.
        assert!(
            super::create_to_ical(
                &EventCreate {
                    start: EventTime::from_observed("2026-06-02".to_string(), None),
                    end: EventTime::from_observed("2026-06-02".to_string(), None),
                    ..writable_create()
                },
                "u1",
            )
            .is_err()
        );
    }

    #[test]
    fn an_unrepresentable_duration_projects_no_end() {
        assert_eq!(
            duration_event("DTSTART:20260328T013000Z", "P106751991167301D").end,
            None
        );
    }

    #[test]
    fn parameterised_recurrence_dates_project_to_parameter_free_values() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART;TZID=Europe/Oslo:20260302T090000\r\nRRULE:FREQ=DAILY\r\n\
             EXDATE;TZID=Europe/Oslo:20260303T090000,20260701T090000\r\n\
             EXDATE;VALUE=DATE:20260406\r\n\
             EXDATE:20260420T070000Z\r\n\
             RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260328T120000/P1D,20260328T120000/PT2H\r\n\
             RDATE;TZID=\"Europe/Oslo\":20261025T023000\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        // Every value is on the Oslo clock the series starts on: a UTC
        // exclusion becomes the Oslo wall clock it names.
        assert_eq!(
            strings(&event.recurrence.exdate),
            [
                "2026-03-03T09:00:00",
                "2026-07-01T09:00:00",
                "2026-04-06",
                "2026-04-20T09:00:00"
            ]
        );
        // On the series' own clock a nominal day stays nominal, and a written
        // fold time keeps its slot.
        assert_eq!(
            strings(&event.recurrence.rdate),
            [
                "2026-03-28T12:00:00/P1D",
                "2026-03-28T12:00:00/PT2H",
                "2026-10-25T02:30:00"
            ]
        );
        assert!(!event.recurrence.incomplete);

        let mut lines = Vec::new();
        push_recurrence(&mut lines, &event.recurrence, &event.start).expect("writes");
        assert_eq!(
            lines,
            [
                "RRULE:FREQ=DAILY",
                "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260328T120000/P1D",
                "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260328T120000/PT2H",
                "RDATE;TZID=Europe/Oslo:20261025T023000",
                "EXDATE;TZID=Europe/Oslo:20260303T090000",
                "EXDATE;TZID=Europe/Oslo:20260701T090000",
                "EXDATE;VALUE=DATE:20260406",
                "EXDATE;TZID=Europe/Oslo:20260420T090000",
            ]
        );
    }

    fn strings<T: std::fmt::Display>(values: &[T]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    fn keys(values: &[&str]) -> Vec<OccurrenceKey> {
        values.iter().map(|value| value.parse().unwrap()).collect()
    }

    /// A zoneless `09:00+01:00` start is written as UTC, so keys spelled on
    /// its own clock are rekeyed onto UTC with it instead of naming 09:00 UTC.
    #[test]
    fn keys_of_a_zoneless_offset_start_are_written_in_utc_with_it() {
        let start = EventTime::parse("2026-06-02T09:00:00+01:00", None).unwrap();
        let recurrence = EventRecurrence {
            rrule: Some("FREQ=DAILY".to_string()),
            exdate: keys(&["2026-06-03T09:00:00", "2026-06-05"]),
            ..EventRecurrence::default()
        };
        let mut lines = Vec::new();
        push_recurrence(&mut lines, &recurrence, &start).expect("writes");
        assert_eq!(
            lines,
            [
                "RRULE:FREQ=DAILY",
                "EXDATE:20260603T080000Z",
                "EXDATE;VALUE=DATE:20260605",
            ]
        );
        let floating = EventTime::parse("2026-06-02T09:00:00", None).unwrap();
        let mut lines = Vec::new();
        push_recurrence(&mut lines, &recurrence, &floating).expect("writes");
        assert_eq!(lines[1], "EXDATE:20260603T090000");
    }

    #[test]
    fn a_period_that_runs_backwards_is_refused() {
        let recurrence = EventRecurrence {
            rdate: vec![RecurrenceDate::Period(shared_dates::Period {
                start: "2026-06-02T13:00:00".parse().unwrap(),
                end: shared_dates::PeriodEnd::At("2026-06-02T12:00:00".parse().unwrap()),
            })],
            ..EventRecurrence::default()
        };
        let start = EventTime::parse("2026-06-02T09:00:00Z", None).unwrap();
        let error = push_recurrence(&mut Vec::new(), &recurrence, &start).unwrap_err();
        assert_eq!(error.field, "recurrence rdate");
    }

    #[test]
    fn a_second_rrule_blocks_a_recurrence_replacement() {
        let body = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART:20260602T090000Z\r\nRRULE:FREQ=WEEKLY;BYDAY=TU\r\n\
             rrule:FREQ=MONTHLY;BYMONTHDAY=1\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        );
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY".to_string()),
                ..current.recurrence.clone()
            })),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&current, &patch),
            Err(PatchError::UnrepresentableRecurrence)
        );
        let single = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body.replace("rrule:FREQ=MONTHLY;BYMONTHDAY=1\r\n", ""),
        );
        assert!(patch_to_ical(&single, &patch).is_ok());
    }

    #[test]
    fn unreadable_recurrence_dates_are_dropped_and_block_a_recurrence_replacement() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
             EXDATE;TZID=Office:20260603T090000\r\n\
             EXDATE;VALUE=PERIOD:20260604T090000Z/PT1H\r\n\
             EXDATE:20260606T090099Z\r\n\
             EXDATE:20260605T090000Z\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(strings(&current.recurrence.exdate), ["2026-06-05T09:00:00"]);
        assert!(current.recurrence.incomplete);

        let replaced = patch_to_ical(
            &current,
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=WEEKLY".to_string()),
                    ..current.recurrence.clone()
                })),
                ..EventPatch::default()
            },
        );
        assert_eq!(replaced, Err(PatchError::UnrepresentableRecurrence));

        // A patch that leaves recurrence alone splices around the raw lines.
        let renamed = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("renamed".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("scalar patch");
        assert!(renamed.contains("EXDATE;TZID=Office:20260603T090000"));
    }

    /// A stored EXRULE is a schedule line no write here carries: a caller-built
    /// `Set` would inherit it, a `Clear` would leave it on a one-off meeting,
    /// and a start move would shift what it excludes. All three are refused;
    /// a scalar edit and a start landing where it stood keep it verbatim.
    #[test]
    fn a_stored_exrule_blocks_whole_schedule_writes_and_start_moves() {
        let body = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
             EXRULE:FREQ=WEEKLY;BYDAY=MO\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        );
        let set = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY".to_string()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let clear = EventPatch {
            recurrence: Some(RecurrenceEdit::Clear),
            ..EventPatch::default()
        };
        let moved = EventPatch {
            start: Some(EventTime::parse("2026-06-02T10:00:00Z", None).unwrap()),
            ..EventPatch::default()
        };
        for patch in [&set, &clear, &moved] {
            assert_eq!(
                patch_to_ical(&current, patch),
                Err(PatchError::UnrepresentableRecurrence),
                "{patch:?}"
            );
        }
        let same = EventPatch {
            start: Some(EventTime::parse("2026-06-02T09:00:00Z", None).unwrap()),
            title: Some(Some("renamed".to_string())),
            ..EventPatch::default()
        };
        assert!(
            patch_to_ical(&current, &same)
                .expect("scalar patch")
                .contains("EXRULE:FREQ=WEEKLY;BYDAY=MO")
        );
        // Without the EXRULE the same writes go through.
        let plain = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body.replace("EXRULE:FREQ=WEEKLY;BYDAY=MO\r\n", ""),
        );
        for patch in [&set, &clear, &moved] {
            assert!(patch_to_ical(&plain, patch).is_ok(), "{patch:?}");
        }
    }

    /// A `TZID` or `VALUE` given two different values leaves a date line with
    /// no one meaning, so the read is incomplete; the same value restated,
    /// or an unknown parameter, only blocks a replacement (tested above).
    #[test]
    fn a_date_line_with_conflicting_parameters_marks_the_read_incomplete() {
        let read = |line: &str| {
            parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                     DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
                     {line}END:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            )
            .recurrence
        };
        for line in [
            "EXDATE;TZID=Europe/Oslo;TZID=America/New_York:20260603T110000\r\n",
            "EXDATE;TZID=Europe/Oslo,America/New_York:20260603T110000\r\n",
            "RDATE;VALUE=DATE-TIME;VALUE=DATE:20260610T090000Z\r\n",
            "EXDATE;X-NOTE=\"a;b\";TZID=Europe/Oslo;TZID=America/New_York:20260603T110000\r\n",
        ] {
            assert!(read(line).incomplete, "{line}");
        }
        for line in [
            "EXDATE;TZID=Europe/Oslo;TZID=Europe/Oslo:20260603T110000\r\n",
            "EXDATE;VALUE=DATE-TIME,DATE-TIME:20260603T090000Z\r\n",
            "EXDATE;X-NOTE=\"a,b\";TZID=Europe/Oslo:20260603T110000\r\n",
            "EXDATE;TZID=Europe/Oslo:20260603T110000\r\n",
        ] {
            let recurrence = read(line);
            assert!(!recurrence.incomplete, "{line}");
            assert!(!recurrence.exdate.is_empty(), "{line}");
        }
    }

    /// An override key whose `VALUE` is restated in another case keeps its
    /// one meaning and its key; a `TZID` given two zones has none, and the
    /// resource is not projected rather than filed under a guessed instant.
    #[test]
    fn an_override_key_restating_its_parameters_keeps_the_resource() {
        let keys = |recurrence_id: &str| {
            let body = format!(
                "BEGIN:VCALENDAR\r\n\
                 BEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Oslo:20260602T090000\r\nRRULE:FREQ=DAILY\r\nEND:VEVENT\r\n\
                 BEGIN:VEVENT\r\nUID:u1\r\n{recurrence_id}\r\nDTSTART;TZID=Europe/Oslo:20260603T100000\r\nEND:VEVENT\r\n\
                 END:VCALENDAR\r\n"
            );
            let blocks = parse_vevents(&body).expect("parsed");
            block_keys(&blocks, &vtimezone::Zones::of(&body)).map(|keys| keys.len())
        };
        assert_eq!(
            keys("RECURRENCE-ID;VALUE=DATE-TIME;VALUE=date-time;TZID=Europe/Oslo:20260603T090000"),
            Ok(2)
        );
        assert_eq!(
            keys("RECURRENCE-ID;TZID=Europe/Oslo;TZID=Europe/Oslo:20260603T090000"),
            Ok(2)
        );
        assert_eq!(
            keys("RECURRENCE-ID;TZID=Europe/Oslo;TZID=America/New_York:20260603T090000"),
            Err(EventProjectionError::UnrepresentableInstance)
        );
    }

    /// The parameter list read back from caldata's emitter keeps quoted values
    /// containing separators whole and counts repeats and list members.
    #[test]
    fn param_list_reads_names_and_values_in_order() {
        let prop = |line: &str| {
            let line = ContentLineParser::from_slice(line.as_bytes())
                .next()
                .expect("one line")
                .expect("tokenized");
            Prop {
                name: line.name,
                params: line.params,
                value: line.value,
            }
        };
        let params = |line: &str| param_list(&prop(line).params).expect("read back");
        let owned = |name: &str, values: &[&str]| {
            (
                name.to_owned(),
                values
                    .iter()
                    .map(|value| (*value).to_owned())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(params("EXDATE:x"), Vec::new());
        assert_eq!(
            params("EXDATE;TZID=\"a,b\";X-Y=c,,d;TZID=e:x"),
            [
                owned("TZID", &["a,b"]),
                owned("X-Y", &["c", "", "d"]),
                owned("TZID", &["e"]),
            ]
        );
        assert_eq!(
            params("EXDATE;TZID=\"a\",\"b\":x"),
            [owned("TZID", &["a", "b"])]
        );
        assert!(prop("EXDATE;TZID=a;VALUE=DATE-TIME:x").has_only_params(&["TZID", "VALUE"]));
        assert!(!prop("EXDATE;TZID=a;TZID=a:x").has_only_params(&["TZID", "VALUE"]));
        assert!(!prop("EXDATE;TZID=a;TZID=a:x").param_conflicts(&["TZID"]));
        assert!(prop("EXDATE;TZID=a,b:x").param_conflicts(&["TZID"]));
    }

    /// A rule line the shared model has no room for (a second RRULE, an
    /// EXRULE) marks the read incomplete: the one rule shown is not the
    /// series' schedule, so a copy of it must not be written as one.
    #[test]
    fn a_rule_line_the_model_cannot_hold_marks_the_read_incomplete() {
        let read = |extra: &str| {
            parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                     DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n{extra}\
                     END:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            )
            .recurrence
        };
        assert!(!read("").incomplete);
        for extra in ["RRULE:FREQ=WEEKLY\r\n", "EXRULE:FREQ=WEEKLY;BYDAY=MO\r\n"] {
            let recurrence = read(extra);
            assert_eq!(recurrence.rrule.as_deref(), Some("FREQ=DAILY"), "{extra:?}");
            assert!(recurrence.incomplete, "{extra:?}");
        }
    }

    fn recurrence_edit_fixture(start: &str, recurrence: &str) -> CalendarEvent {
        parse_event(
            "/cal/one.ics".into(),
            CalendarId("/cal/".into()),
            None,
            &format!(
                "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n{start}\r\n{recurrence}END:VEVENT\r\nEND:VCALENDAR\r\n"
            ),
        )
    }

    fn rule_only_patch() -> EventPatch {
        EventPatch {
            recurrence: Some(RecurrenceEdit::Rule("FREQ=DAILY;COUNT=3".parse().unwrap())),
            ..EventPatch::default()
        }
    }

    fn end_only_patch(end: bifrost_types::RecurrenceEnd) -> EventPatch {
        EventPatch {
            recurrence: Some(RecurrenceEdit::End(end)),
            ..EventPatch::default()
        }
    }

    #[test]
    fn ruleonly_edits_keep_native_dates_and_end_keeps_the_pattern_and_header() {
        let rule = "rRuLe;X-INFO=\"a:b\":FREQ=WEEKLY;BYDAY=MO;count=9";
        let dates = "RDATE;X-EXTRA=keep:20260608T090000Z\r\nEXDATE;TZID=Unknown:broken,\r\n 20260615T090000\r\n";
        let current =
            recurrence_edit_fixture("DTSTART:20260601T090000Z", &format!("{rule}\r\n{dates}"));
        assert!(current.recurrence.incomplete);
        let replaced = patch_to_ical(&current, &rule_only_patch()).unwrap();
        assert!(replaced.contains(dates));
        assert!(replaced.contains("RRULE:FREQ=DAILY;COUNT=3\r\n"));
        assert!(!replaced.contains(rule));
        let ended = patch_to_ical(
            &current,
            &end_only_patch(bifrost_types::RecurrenceEnd::never()),
        )
        .unwrap();
        assert!(ended.contains(dates));
        assert!(ended.contains("rRuLe;X-INFO=\"a:b\":FREQ=WEEKLY;BYDAY=MO\r\n"));
        assert!(!ended.contains(rule));
    }

    /// A written rule that does not generate the start the body carries is
    /// refused on create, `Set` and `Rule`, judged on the clock the DTSTART
    /// is written in: 2026-06-01T00:30Z is a Monday in UTC and a Sunday
    /// evening in New York.
    #[test]
    fn a_rule_that_does_not_generate_the_written_start_is_refused() {
        let utc_monday = EventTime::from_observed("2026-06-01T00:30:00Z", None);
        let new_york =
            EventTime::from_observed("2026-06-01T00:30:00Z", Some("America/New_York".to_string()));
        for (start, rrule, refused) in [
            (&utc_monday, "FREQ=WEEKLY;BYDAY=TU", true),
            (&utc_monday, "FREQ=WEEKLY;BYDAY=MO", false),
            (&new_york, "FREQ=WEEKLY;BYDAY=MO", true),
            (&new_york, "FREQ=WEEKLY;BYDAY=SU", false),
        ] {
            let mut lines = Vec::new();
            let recurrence = EventRecurrence {
                rrule: Some(rrule.to_string()),
                ..EventRecurrence::default()
            };
            let result = push_recurrence(&mut lines, &recurrence, start);
            assert_eq!(
                result.err(),
                refused.then_some(UNSYNCHRONIZED_RULE),
                "{rrule} from {start:?}"
            );
        }
        let current = recurrence_edit_fixture("DTSTART:20260601T090000Z", "RRULE:FREQ=DAILY\r\n");
        let rule = EventPatch {
            recurrence: Some(RecurrenceEdit::Rule(
                "FREQ=WEEKLY;BYDAY=TU".parse().expect("rule"),
            )),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&current, &rule),
            Err(PatchError::Write(UNSYNCHRONIZED_RULE))
        );
    }

    /// A start moved under a kept rule onto a date it does not select is
    /// refused on `start`; one moved along the pattern, or an edit over a
    /// series already held off its pattern, is not.
    #[test]
    fn a_start_moved_off_the_kept_rule_is_refused() {
        let moved = |start: &str| EventPatch {
            start: Some(EventTime::from_observed(start, None)),
            ..EventPatch::default()
        };
        let mondays =
            recurrence_edit_fixture("DTSTART:20260601T090000Z", "RRULE:FREQ=WEEKLY;BYDAY=MO\r\n");
        assert_eq!(
            patch_to_ical(&mondays, &moved("2026-06-02T09:00:00Z")),
            Err(PatchError::Write(START_OFF_PATTERN))
        );
        assert!(patch_to_ical(&mondays, &moved("2026-06-08T10:00:00Z")).is_ok());
        let held_off =
            recurrence_edit_fixture("DTSTART:20260602T090000Z", "RRULE:FREQ=WEEKLY;BYDAY=MO\r\n");
        assert!(patch_to_ical(&held_off, &moved("2026-06-03T09:00:00Z")).is_ok());
    }

    #[test]
    fn ruleonly_edits_refuse_extra_rules_and_overrides() {
        for extra in [
            "RRULE:FREQ=WEEKLY\r\n",
            "EXRULE:FREQ=WEEKLY;BYDAY=MO\r\n",
            "END:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260602T090000Z\r\nDTSTART:20260602T090000Z\r\n",
        ] {
            let current = recurrence_edit_fixture(
                "DTSTART:20260601T090000Z",
                &format!("RRULE:FREQ=DAILY\r\n{extra}"),
            );
            let expected = if extra.starts_with("END:") {
                PatchError::RecurrenceOverride
            } else {
                PatchError::UnrepresentableRecurrence
            };
            for patch in [
                rule_only_patch(),
                end_only_patch(bifrost_types::RecurrenceEnd::never()),
            ] {
                assert_eq!(patch_to_ical(&current, &patch), Err(expected));
            }
        }
    }

    #[test]
    fn ruleonly_edits_guard_anchor_presence_and_require_a_rule_for_end() {
        let start = "DTSTART:20260601T090000Z";
        let dates = recurrence_edit_fixture(start, "RRULE:FREQ=DAILY\r\nEXDATE:broken\r\n");
        let rule = recurrence_edit_fixture(start, "RRULE:FREQ=DAILY\r\n");
        let empty = recurrence_edit_fixture(start, "");
        let end = end_only_patch(bifrost_types::RecurrenceEnd::never());
        assert_eq!(
            patch_to_ical(&empty, &end),
            Err(PatchError::UnrepresentableRecurrence)
        );
        for times in [
            EventPatch {
                start: Some(rule.start.clone()),
                ..EventPatch::default()
            },
            EventPatch {
                is_all_day: Some(false),
                ..EventPatch::default()
            },
        ] {
            for (event, edit) in [(&rule, end.clone()), (&dates, rule_only_patch())] {
                let patch = EventPatch {
                    recurrence: edit.recurrence,
                    ..times.clone()
                };
                assert_eq!(
                    patch_to_ical(event, &patch),
                    Err(PatchError::UnrepresentableRecurrence)
                );
            }
        }
        let bounded = recurrence_edit_fixture(start, "RRULE:FREQ=DAILY;UNTIL=20260601T090000Z\r\n");
        let new_rule = "FREQ=DAILY;UNTIL=20260610T100000Z";
        for current in [&empty, &bounded] {
            let moved = patch_to_ical(
                current,
                &EventPatch {
                    start: Some(EventTime::parse("2026-06-02T10:00:00Z", None).unwrap()),
                    recurrence: Some(RecurrenceEdit::Rule(new_rule.parse().unwrap())),
                    ..EventPatch::default()
                },
            )
            .unwrap();
            assert!(moved.contains("DTSTART:20260602T100000Z\r\n"));
            assert!(moved.contains(&format!("RRULE:{new_rule}\r\n")));
            assert!(!moved.contains("UNTIL=20260601T090000Z"));
        }
    }

    #[test]
    fn ruleonly_end_carries_the_cutoff_on_the_stored_clock() {
        let until = RecurrenceUntil::DateTime {
            date: civil::date(2026, 6, 8),
            hour: 9,
            minute: 0,
            second: 0,
            utc: false,
        };
        let patch = end_only_patch(bifrost_types::RecurrenceEnd::until(until).unwrap());
        let fixed = recurrence_edit_fixture(
            "DTSTART;TZID=Etc/GMT-1:20260601T090000",
            "RRULE:FREQ=WEEKLY;COUNT=9\r\n",
        );
        let body = patch_to_ical(&fixed, &patch).unwrap();
        assert!(body.contains("RRULE:FREQ=WEEKLY;UNTIL=20260608T080000Z\r\n"));
        for start in [
            "DTSTART;TZID=Europe/Oslo:20260601T090000",
            "DTSTART:20260601T090000Z",
            "DTSTART;VALUE=DATE:20260601",
        ] {
            let event = recurrence_edit_fixture(start, "RRULE:FREQ=WEEKLY;COUNT=9\r\n");
            assert_eq!(
                patch_to_ical(&event, &patch),
                Err(PatchError::Write(RULE_REPRESENTATION))
            );
        }
    }

    /// A schedule copied from a partial read is refused on the input, not
    /// only on the resource: replayed onto the same series after its dates
    /// were repaired, the resource guard passes and the replacement would
    /// delete the EXDATE the read lost.
    #[test]
    fn a_recurrence_copied_from_a_partial_read_is_refused_over_a_repaired_resource() {
        let partial = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
             EXDATE;TZID=Office:20260603T090000\r\n\
             EXDATE:20260605T090000Z\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(partial.recurrence.incomplete);
        let repaired = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
             EXDATE:20260603T060000Z\r\n\
             EXDATE:20260605T090000Z\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(!repaired.recurrence.incomplete);

        let replay = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(partial.recurrence.clone())),
            ..EventPatch::default()
        };
        // The resource guard alone would write the partial dates.
        let written = patch_to_ical(&repaired, &replay).expect("resource guard passes");
        assert!(!written.contains("20260603T060000Z"), "{written}");
        assert_eq!(
            refuse_partial_recurrence(&replay),
            Err(PatchError::PartialRecurrenceInput)
        );

        // A recurrence the caller built, a clear, a copied empty schedule and
        // a patch leaving recurrence alone all pass.
        for allowed in [
            Some(RecurrenceEdit::Set(EventRecurrence {
                incomplete: false,
                ..partial.recurrence.clone()
            })),
            Some(RecurrenceEdit::Clear),
            Some(RecurrenceEdit::Set(EventRecurrence {
                incomplete: true,
                ..EventRecurrence::default()
            })),
            None,
        ] {
            let patch = EventPatch {
                recurrence: allowed,
                ..EventPatch::default()
            };
            assert_eq!(refuse_partial_recurrence(&patch), Ok(()));
        }
    }

    /// A tz-database name the resource redefines with a constant offset the
    /// tz database does not keep reads back as that offset, so the consumer's
    /// own expansion and a copy put every occurrence where the server does:
    /// a January series under a single-offset `Europe/Oslo` block keeps its
    /// summer occurrences at 08:00Z, and an `Etc/GMT-1` redefined `+0200`
    /// copies instead of being refused. A label-only bound still means the tz
    /// database's zone.
    #[test]
    fn a_constant_redefinition_of_a_tz_database_name_reads_as_its_offset() {
        let oslo = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Oslo:20260105T090000\r\nDTEND;TZID=Europe/Oslo:20260105T100000\r\nRRULE:FREQ=WEEKLY;BYDAY=MO\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(
            oslo.start,
            EventTime::parse("2026-01-05T09:00:00+01:00", None).unwrap()
        );
        assert!(!oslo.recurrence.incomplete);
        let copy = EventCreate {
            start: oslo.start.clone(),
            end: oslo.end.clone().unwrap(),
            recurrence: oslo.recurrence.clone(),
            ..writable_create()
        };
        let body = super::create_to_ical(&copy, "u2").expect("copied");
        assert!(!body.contains("Europe/Oslo"), "{body}");
        let copied = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        assert_eq!(
            copied.start.instant(),
            Some("2026-01-05T08:00:00Z".parse().unwrap())
        );

        // The REPORT guard sees the stored label again.
        let mut judged = vec![oslo.clone()];
        restore_resource_local_labels(&mut judged);
        assert_eq!(judged[0].start.timezone(), Some("Europe/Oslo"));

        let gmt = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Etc/GMT-1\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0200\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART;TZID=Etc/GMT-1:20260601T090000\r\nDTEND;TZID=Etc/GMT-1:20260601T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(
            gmt.start,
            EventTime::parse("2026-06-01T09:00:00+02:00", None).unwrap()
        );
        let copy = EventCreate {
            start: gmt.start.clone(),
            end: gmt.end.clone().unwrap(),
            ..writable_create()
        };
        super::create_to_ical(&copy, "u4").expect("copied");
        let relabelled = EventCreate {
            start: EventTime::from_observed(
                "2026-06-01T09:00:00".to_string(),
                Some("Etc/GMT-1".to_string()),
            ),
            end: EventTime::from_observed(
                "2026-06-01T10:00:00".to_string(),
                Some("Etc/GMT-1".to_string()),
            ),
            ..writable_create()
        };
        let body = super::create_to_ical(&relabelled, "u5").expect("label only");
        assert!(body.contains("TZOFFSETTO:+0100"), "{body}");

        // A constant definition the tz database keeps from the bound onward
        // (Kolkata's history is not constant, its present is) keeps the label.
        let kolkata = parse_event(
            "/cal/four.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Asia/Kolkata\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0530\r\nTZOFFSETTO:+0530\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u6\r\nDTSTART;TZID=Asia/Kolkata:20260601T090000\r\nRRULE:FREQ=DAILY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(kolkata.start.timezone(), Some("Asia/Kolkata"));
    }

    #[test]
    fn copy_keeps_changing_resource_timezone() {
        let source = concat!(
            "BEGIN:VCALENDAR\r\n",
            "BEGIN:VTIMEZONE\r\nTZID:America/New_York\r\n",
            "BEGIN:DAYLIGHT\r\nDTSTART:20000402T020000\r\n",
            "TZOFFSETFROM:-0500\r\nTZOFFSETTO:-0400\r\n",
            "RRULE:FREQ=YEARLY;BYMONTH=4;BYDAY=1SU\r\nEND:DAYLIGHT\r\n",
            "BEGIN:STANDARD\r\nDTSTART:20001029T020000\r\n",
            "TZOFFSETFROM:-0400\r\nTZOFFSETTO:-0500\r\n",
            "RRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\nEND:STANDARD\r\n",
            "END:VTIMEZONE\r\n",
            "BEGIN:VEVENT\r\nUID:source\r\n",
            "DTSTART;TZID=America/New_York:20260301T090000\r\n",
            "DTEND;TZID=America/New_York:20260301T100000\r\n",
            "RRULE:FREQ=WEEKLY;BYDAY=SU\r\n",
            "RDATE;TZID=America/New_York;VALUE=PERIOD:20260310T090000/PT2H\r\n",
            "EXDATE:20260322T140000Z\r\n",
            "END:VEVENT\r\nEND:VCALENDAR\r\n"
        );
        let project = |body| {
            parse_event(
                "/cal/series.ics".to_owned(),
                CalendarId("/cal/".to_owned()),
                None,
                body,
            )
        };
        let original = project(source);
        assert!(!original.recurrence.incomplete);
        let copy = EventCreate {
            start: original.start.clone(),
            end: original.end.clone().unwrap(),
            recurrence: original.recurrence.clone(),
            ..writable_create()
        };
        let body = super::create_to_ical(&copy, "copied").expect("copied series");
        let zones = super::vtimezone::Zones::of(&body);
        let zone = zones.zone("America/New_York").unwrap();
        for (wall, expected) in [
            ("2026-03-01T09:00", "2026-03-01T14:00:00Z"),
            ("2026-03-15T09:00", "2026-03-15T14:00:00Z"),
            ("2026-04-12T09:00", "2026-04-12T13:00:00Z"),
        ] {
            assert_eq!(
                zone.to_timestamp(wall.parse().unwrap()).unwrap(),
                expected.parse::<Timestamp>().unwrap(),
                "{wall}",
            );
        }
        let readback = project(&body);
        assert_eq!(readback.start, original.start);
        assert_eq!(readback.end, original.end);
        assert_eq!(readback.recurrence, original.recurrence);
        assert_eq!(readback.uid.as_deref(), Some("copied"));

        let patched = super::patch_to_ical(
            &original,
            &EventPatch {
                start: Some(copy.start),
                end: Some(copy.end),
                title: Some(Some("Renamed".to_owned())),
                ..EventPatch::default()
            },
        )
        .expect("patch echo");
        let readback = project(&patched);
        assert_eq!(readback.start, original.start);
        assert_eq!(readback.end, original.end);
        assert_eq!(readback.recurrence, original.recurrence);
    }

    /// A parameter the projection does not keep - an `X-` one, a second
    /// `TZID`, a multi-valued `VALUE` - leaves the values readable but blocks
    /// a recurrence replacement, which would rewrite the line without it.
    /// A line with only `TZID` and `VALUE`, in either order, still replaces.
    #[test]
    fn a_recurrence_date_parameter_the_projection_drops_blocks_a_replacement() {
        let replace = |lines: &str| {
            let current = parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                     DTSTART:20260602T090000Z\r\nRRULE:FREQ=DAILY\r\n\
                     {lines}END:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            );
            assert!(!current.recurrence.exdate.is_empty(), "{lines}");
            patch_to_ical(
                &current,
                &EventPatch {
                    recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                        rrule: Some("FREQ=WEEKLY".to_string()),
                        ..current.recurrence.clone()
                    })),
                    ..EventPatch::default()
                },
            )
        };
        for lines in [
            "EXDATE;X-ORIGIN=sync:20260603T090000Z\r\n",
            "EXDATE;TZID=Europe/Oslo;TZID=Europe/Oslo:20260603T110000\r\n",
            "EXDATE;VALUE=DATE-TIME,DATE-TIME:20260603T090000Z\r\n",
            "EXDATE:20260604T090000Z\r\nRDATE;X-NOTE=x:20260610T090000Z\r\n",
        ] {
            assert_eq!(
                replace(lines),
                Err(PatchError::UnrepresentableRecurrence),
                "{lines}"
            );
        }
        for lines in [
            "EXDATE;TZID=Europe/Oslo;VALUE=DATE-TIME:20260603T110000\r\n",
            "EXDATE;VALUE=DATE-TIME;TZID=Europe/Oslo:20260603T110000\r\n",
            "EXDATE;VALUE=DATE:20260603\r\n",
        ] {
            assert!(replace(lines).is_ok(), "{lines}");
        }
    }

    #[test]
    fn parses_numeric_offset_datetime() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000+0200\r\nDTEND:20260602T130000+0200\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.value(), "2026-06-02T12:00:00+02:00");
        assert_eq!(event.end.expect("end").value(), "2026-06-02T13:00:00+02:00");
    }

    #[test]
    fn parses_tzid_datetime_as_wall_clock_with_timezone_metadata() {
        // Previously this test enshrined the false-`Z` bug, asserting the
        // wall-clock value was tagged UTC. A TZID-bearing local time is NOT
        // UTC: the value must stay bare and the zone lives in `timezone`.
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Oslo:20260602T120000\r\nDTEND;TZID=Europe/Oslo:20260602T130000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.value(), "2026-06-02T12:00:00");
        assert!(!event.start.value().ends_with('Z'));
        assert_eq!(event.start.timezone(), Some("Europe/Oslo"));
        let end = event.end.expect("end");
        assert_eq!(end.value(), "2026-06-02T13:00:00");
        assert_eq!(end.timezone(), Some("Europe/Oslo"));
    }

    #[test]
    fn floating_datetime_stays_floating_and_absolute_trigger_stays_utc() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T090000\r\nDTEND:20260602T100000\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER;VALUE=DATE-TIME:20260602T080000\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.value(), "2026-06-02T09:00:00");
        assert!(matches!(
            event.start.kind(),
            bifrost_types::EventTimeKind::Floating(_)
        ));
        assert_eq!(event.start.timezone(), None);
        assert_eq!(event.end.expect("end").value(), "2026-06-02T10:00:00");
        assert_eq!(
            event.reminders[0].trigger,
            ReminderTrigger::absolute("2026-06-02T08:00:00Z")
        );
    }

    #[test]
    fn maps_windows_tzid_to_iana() {
        // caldata ships the Microsoft/CLDR zone table; a Windows zone name
        // must surface as its IANA equivalent, not the opaque vendor string.
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=W. Europe Standard Time:20260602T120000\r\nDTEND;TZID=W. Europe Standard Time:20260602T130000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.timezone(), Some("Europe/Berlin"));
        assert_eq!(event.start.value(), "2026-06-02T12:00:00");
    }

    #[test]
    fn duplicate_dtstart_prefers_most_specific_candidate() {
        // Outlook bridges emit a floating-fallback DTSTART alongside the
        // TZID one. caldata's typed builder would reject the duplicate; the
        // tokenizer path keeps the event and picks the TZID candidate.
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000\r\nDTSTART;TZID=Europe/Oslo:20260602T130000\r\nDTEND:20260602T140000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.timezone(), Some("Europe/Oslo"));
        assert_eq!(event.start.value(), "2026-06-02T13:00:00");
    }

    #[test]
    fn quoted_parameter_with_colon_and_semicolon_parses() {
        // A quoted CN containing `,` and a quoted TZID containing `:`/`;`
        // must not be mis-split on the first `:` (the old parser bug).
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=\"Custom:Zone;X\":20260602T120000\r\nATTENDEE;CN=\"Doe, John\";PARTSTAT=ACCEPTED:mailto:john@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.value(), "2026-06-02T12:00:00");
        assert_eq!(event.start.timezone(), Some("Custom:Zone;X"));
        assert_eq!(event.attendees.len(), 1);
        assert_eq!(event.attendees[0].name.as_deref(), Some("Doe, John"));
        assert_eq!(
            event.attendees[0].address.email(),
            Some("john@example.test")
        );
        assert_eq!(event.attendees[0].status, RsvpStatus::Accepted);
    }

    #[test]
    fn malformed_resource_degrades_to_skip_not_hard_failure() {
        // An unterminated quoted parameter is a tokenizer error; the
        // projector returns Err so the caller can route the resource to
        // failed_hrefs instead of failing the whole sync.
        let result = event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=\"unterminated:20260602T120000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
            None,
        );

        assert!(result.is_err());
    }

    #[test]
    fn long_preserved_line_round_trips_losslessly_through_update() {
        // The H round-trip bug: a long folded preserved value must come back
        // byte-identical after a patch that does not touch it. We feed a
        // DESCRIPTION pre-folded at a non-75 column and assert the unfolded
        // value survives a SUMMARY-only patch.
        let long_value = "x:    y ".repeat(40);
        let mut body = String::from(
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nDESCRIPTION:",
        );
        // Fold the description manually at column ~40 so a refold would move
        // the boundaries (and the old WSP-eating unfolder would drop the
        // run-of-spaces after the colon).
        for (index, chunk) in long_value.as_bytes().chunks(40).enumerate() {
            if index > 0 {
                body.push_str("\r\n ");
            }
            body.push_str(std::str::from_utf8(chunk).unwrap());
        }
        body.push_str("\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n");

        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            Some("e1".to_string()),
            &body,
        );
        let original_description = current.description.clone();
        assert_eq!(original_description.as_deref(), Some(long_value.as_str()));

        let patched = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("title patch should serialize");

        let reparsed = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &patched,
        );
        assert!(patched.contains("SUMMARY:New"));
        assert_eq!(reparsed.description, original_description);
    }

    #[test]
    fn all_day_dtend_round_trips_as_exclusive_ical_end() {
        // A single all-day event on 2026-06-02 is start 2026-06-02, end
        // 2026-06-03 under the exclusive-end contract. It serializes to an
        // exclusive iCalendar DTEND verbatim (no +1) and parses back
        // verbatim (no -1).
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed("2026-06-02".to_string(), None),
                end: EventTime::from_observed("2026-06-03".to_string(), None),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("DTSTART;VALUE=DATE:20260602"));
        assert!(body.contains("DTEND;VALUE=DATE:20260603"));

        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        assert_eq!(event.start.value(), "2026-06-02");
        assert_eq!(event.end.expect("end").value(), "2026-06-03");
    }

    #[test]
    fn mixed_observed_bounds_keep_the_start_time_kind() {
        // The exclusive iCalendar all-day DTEND passes through verbatim
        // into the exclusive `EventTime` end - no inclusive decrement.
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T000000Z\r\nDTEND;VALUE=DATE:20260603\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        // A damaged end must not turn a user's timed appointment into an
        // all-day row. Preserve both observations; the typed start owns mode.
        assert!(!event.is_all_day());
        assert_eq!(event.start.value(), "2026-06-02T00:00:00Z");
        assert_eq!(event.end.expect("end").value(), "2026-06-03");
    }

    #[test]
    fn parses_recurrence_properties_from_master_vevent() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\nRDATE:20260609T120000Z\r\nEXDATE:20260616T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(
            event.recurrence.rrule.as_deref(),
            Some("FREQ=WEEKLY;COUNT=3")
        );
        assert_eq!(strings(&event.recurrence.rdate), ["2026-06-09T12:00:00"]);
        assert_eq!(strings(&event.recurrence.exdate), ["2026-06-16T12:00:00"]);
        assert_eq!(event.recurrence.recurrence_id, None);
    }

    #[test]
    fn multi_vevent_projection_reads_only_first_vevent() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Master\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY;COUNT=2\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Override\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.title.as_deref(), Some("Master"));
        assert_eq!(event.start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(
            event.recurrence.rrule.as_deref(),
            Some("FREQ=WEEKLY;COUNT=2")
        );
        assert_eq!(event.recurrence.recurrence_id, None);
    }

    #[test]
    fn events_from_ical_projects_master_and_overrides() {
        // The whole resource projects: master (RRULE) plus a moved
        // override and a cancellation, each carrying its RECURRENCE-ID and
        // STATUS. Overrides take a recurrence-qualified id but keep the
        // resource native id.
        let events = events_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Master\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Moved\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260616T120000Z\r\nSTATUS:CANCELLED\r\nDTSTART:20260616T120000Z\r\nDTEND:20260616T130000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        )
        .expect("valid iCalendar projects");

        assert_eq!(events.len(), 3);

        let master = &events[0];
        assert_eq!(master.title.as_deref(), Some("Master"));
        assert_eq!(master.id.0, "/cal/one.ics");
        assert_eq!(master.recurrence.recurrence_id, None);
        assert_eq!(
            master.recurrence.rrule.as_deref(),
            Some("FREQ=WEEKLY;COUNT=3")
        );

        let moved = &events[1];
        assert_eq!(moved.title.as_deref(), Some("Moved"));
        assert_eq!(moved.id.0, "/cal/one.ics#2026-06-09T12:00:00");
        assert_eq!(moved.native_id, "/cal/one.ics");
        assert_eq!(
            moved.recurrence.recurrence_id,
            Some(key("2026-06-09T12:00:00"))
        );

        let cancelled = &events[2];
        assert_eq!(cancelled.status, EventStatus::Cancelled);
        assert_eq!(
            cancelled.recurrence.recurrence_id,
            Some(key("2026-06-16T12:00:00"))
        );
    }

    fn key(value: &str) -> OccurrenceKey {
        value.parse().unwrap()
    }

    /// A `RECURRENCE-ID` keeps its meaning through `TZID` and `VALUE`: it is
    /// put on the master's clock (a UTC identifier on a zoned series becomes
    /// the zone's wall clock), an all-day identifier is a date, the id is
    /// minted from that key, and a direct read by the id finds the override.
    #[test]
    fn recurrence_ids_are_read_with_their_parameters_onto_the_master_clock() {
        let body = "BEGIN:VCALENDAR\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Oslo:20260602T090000\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260609T090000\r\nDTSTART;TZID=Europe/Oslo:20260609T100000\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260616T070000Z\r\nDTSTART;TZID=Europe/Oslo:20260616T110000\r\nEND:VEVENT\r\n\
             END:VCALENDAR\r\n";
        let events = events_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        )
        .expect("projects");
        let ids = events
            .iter()
            .map(|event| event.id.0.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            [
                "/cal/one.ics",
                "/cal/one.ics#2026-06-09T09:00:00",
                "/cal/one.ics#2026-06-16T09:00:00"
            ]
        );
        let read = event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
            Some("2026-06-16T09:00:00"),
        )
        .expect("the id reads back");
        assert_eq!(read.start.value(), "2026-06-16T11:00:00");
        // The old raw-value spelling names nothing now.
        assert_eq!(
            event_from_ical(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                body,
                Some("20260616T070000Z"),
            )
            .unwrap_err(),
            EventProjectionError::NoInstance
        );

        let all_day = "BEGIN:VCALENDAR\r\n\
             BEGIN:VEVENT\r\nUID:u2\r\nDTSTART;VALUE=DATE:20260602\r\nRRULE:FREQ=DAILY\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u2\r\nRECURRENCE-ID;VALUE=DATE:20260603\r\nDTSTART;VALUE=DATE:20260604\r\nEND:VEVENT\r\n\
             END:VCALENDAR\r\n";
        let events = events_from_ical(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            all_day,
        )
        .expect("projects");
        assert_eq!(events[1].id.0, "/cal/two.ics#2026-06-03");
        assert_eq!(events[1].recurrence.recurrence_id, Some(key("2026-06-03")));
    }

    /// An identifier that cannot be put on the master's clock, or two
    /// overrides of one occurrence, fail the resource rather than project a
    /// master that would regenerate the moved occurrence.
    #[test]
    fn an_unrepresentable_or_duplicate_recurrence_id_fails_the_resource() {
        for overrides in [
            // The second pass of the Oslo fall-back hour has no Oslo key.
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20261025T013000Z\r\nDTSTART:20261025T013000Z\r\nEND:VEVENT\r\n",
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Not/AZone:20260609T090000\r\nDTSTART:20260609T090000Z\r\nEND:VEVENT\r\n",
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260609T090000\r\nDTSTART:20260609T090000Z\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T070000Z\r\nDTSTART:20260609T100000Z\r\nEND:VEVENT\r\n",
            // A gap time and the time after the gap are one occurrence.
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260329T023000\r\nDTSTART:20260329T090000Z\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260329T033000\r\nDTSTART:20260329T100000Z\r\nEND:VEVENT\r\n",
        ] {
            let body = format!(
                "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Oslo:20260602T090000\r\nRRULE:FREQ=DAILY\r\nEND:VEVENT\r\n{overrides}END:VCALENDAR\r\n"
            );
            // The same overrides with no master are checked on the one basis
            // they state; two that state different bases name no series clock.
            if overrides.contains("20260329T023000") || overrides.contains("20260609T070000Z") {
                let alone = format!("BEGIN:VCALENDAR\r\n{overrides}END:VCALENDAR\r\n");
                assert_eq!(
                    events_from_ical(
                        "/cal/one.ics".to_string(),
                        CalendarId("/cal/".to_string()),
                        None,
                        &alone
                    )
                    .unwrap_err(),
                    EventProjectionError::UnrepresentableInstance
                );
            }
            assert_eq!(
                events_from_ical(
                    "/cal/one.ics".to_string(),
                    CalendarId("/cal/".to_string()),
                    None,
                    &body
                )
                .unwrap_err(),
                EventProjectionError::UnrepresentableInstance,
                "{overrides}"
            );
        }
        let alone = |overrides: &str| {
            events_from_ical(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!("BEGIN:VCALENDAR\r\n{overrides}END:VCALENDAR\r\n"),
            )
        };
        // A date and a date-time basis (declared, or only spelled), or the
        // same wall clock on two clocks.
        for overrides in [
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609\r\nDTSTART;VALUE=DATE:20260609\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260610T000000\r\nDTSTART:20260610T100000\r\nEND:VEVENT\r\n",
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;VALUE=DATE:20260609\r\nDTSTART;VALUE=DATE:20260609\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260610T000000\r\nDTSTART:20260610T100000\r\nEND:VEVENT\r\n",
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260609T090000\r\nDTSTART:20260609T090000Z\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260610T090000Z\r\nDTSTART:20260610T100000Z\r\nEND:VEVENT\r\n",
        ] {
            assert_eq!(
                alone(overrides).unwrap_err(),
                EventProjectionError::UnrepresentableInstance,
                "{overrides}"
            );
        }
        // Overrides sharing one basis still list, each under its own key.
        let listed = alone(
            "BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260609T090000\r\nDTSTART:20260609T090000Z\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID;TZID=Europe/Oslo:20260610T090000\r\nDTSTART:20260610T100000Z\r\nEND:VEVENT\r\n",
        )
        .expect("one basis");
        assert_eq!(listed.len(), 2);
    }

    /// A start edit that moves the master's clock under an override whose
    /// identifier then has no key is refused, not written into a resource
    /// that would no longer read.
    #[test]
    fn a_start_edit_that_strands_an_override_key_is_refused() {
        let body = "BEGIN:VCALENDAR\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20261018T013000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n\
             BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20261025T013000Z\r\nDTSTART:20261025T050000Z\r\nEND:VEVENT\r\n\
             END:VCALENDAR\r\n";
        let master = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        );
        let onto = |zone: &str| EventPatch {
            start: Some(EventTime::from_observed(
                "2026-10-18T03:30:00",
                Some(zone.into()),
            )),
            ..EventPatch::default()
        };
        // 01:30 UTC on 2026-10-25 is the second pass of the Oslo fall-back hour.
        assert_eq!(
            patch_to_ical(&master, &onto("Europe/Oslo")),
            Err(PatchError::UnrepresentableRecurrence)
        );
        // Every override would move to another key: the id a consumer holds
        // would select a different VEVENT.
        assert_eq!(
            patch_to_ical(&master, &onto("America/New_York")),
            Err(PatchError::UnrepresentableRecurrence)
        );
        // Moving the series within its own clock leaves the override on the
        // old time, naming no occurrence: refused too.
        let utc = EventPatch {
            start: Some(EventTime::parse("2026-10-18T02:30:00Z", None).unwrap()),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&master, &utc),
            Err(PatchError::UnrepresentableRecurrence)
        );
        // A start landing where it stood passes.
        let same = EventPatch {
            start: Some(EventTime::parse("2026-10-18T01:30:00Z", None).unwrap()),
            ..EventPatch::default()
        };
        assert!(patch_to_ical(&master, &same).is_ok());

        // A retained UTC exclusion would name another slot on any other clock
        // (09:00Z is 11:00 in Oslo), so a clock change that keeps it is
        // refused; so is a move on the same clock, which leaves it on the old
        // time and brings the cancelled meeting back.
        let excluded = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART:20261018T013000Z\r\nRRULE:FREQ=WEEKLY\r\nEXDATE:20261025T013000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(!excluded.recurrence.incomplete);
        assert_eq!(
            patch_to_ical(&excluded, &onto("Europe/Oslo")),
            Err(PatchError::UnrepresentableRecurrence)
        );
        assert_eq!(
            patch_to_ical(&excluded, &onto("America/New_York")),
            Err(PatchError::UnrepresentableRecurrence)
        );
        assert_eq!(
            patch_to_ical(&excluded, &utc),
            Err(PatchError::UnrepresentableRecurrence)
        );
        assert!(patch_to_ical(&excluded, &same).is_ok());
        // A kept rule cutoff was written for the old start as well: a 02:30Z
        // move past an UNTIL of 01:30Z would drop the last meeting.
        let until = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART:20261018T013000Z\r\nRRULE:FREQ=WEEKLY;UNTIL=20261101T013000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(
            patch_to_ical(&until, &utc),
            Err(PatchError::UnrepresentableRecurrence)
        );
        assert!(patch_to_ical(&until, &same).is_ok());
        // A tolerated legacy start that spells a UTC instant under a TZID
        // (09:00Z) rewritten as 09:00 Oslo wall time keeps the wall clock but
        // moves the meeting an hour: refused.
        let legacy = parse_event(
            "/cal/five.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u5\r\nDTSTART;TZID=Europe/Oslo:20260105T090000Z\r\nRRULE:FREQ=WEEKLY\r\nEXDATE:20260112T090000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let oslo_nine = EventPatch {
            start: Some(
                EventTime::parse("2026-01-05T08:00:00Z", Some("Europe/Oslo".into())).unwrap(),
            ),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&legacy, &oslo_nine),
            Err(PatchError::UnrepresentableRecurrence)
        );
        // A series with nothing kept on the old time moves freely.
        let plain = parse_event(
            "/cal/four.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u4\r\nDTSTART:20261018T013000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(patch_to_ical(&plain, &utc).is_ok());
        // A recurrence replacement in the same patch rewrites the lines on
        // the new clock, so it passes, on the same clock as on another.
        let restated = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY".to_string()),
                ..EventRecurrence::default()
            })),
            ..utc.clone()
        };
        assert!(patch_to_ical(&excluded, &restated).is_ok());
        assert!(patch_to_ical(&until, &restated).is_ok());
        let rewritten = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY".to_string()),
                ..EventRecurrence::default()
            })),
            ..onto("America/New_York")
        };
        assert!(patch_to_ical(&excluded, &rewritten).is_ok());
    }

    /// A create mints a fresh UID, so a copied occurrence's recurrence id
    /// names no series: the event is created standalone.
    #[test]
    fn a_created_event_never_carries_a_recurrence_id() {
        let mut event = writable_create();
        event.recurrence.recurrence_id = Some(key("2026-06-09T09:00:00"));
        let body = super::create_to_ical(&event, "u1").expect("writes");
        assert!(!body.contains("RECURRENCE-ID"), "{body}");
    }

    #[test]
    fn a_zoneless_offset_start_write_keeps_the_rule_on_its_clock() {
        let monday = EventTime::parse("2026-06-01T00:30:00+01:00", None).unwrap();
        let rule = |rrule: &str| EventRecurrence {
            rrule: Some(rrule.to_string()),
            ..EventRecurrence::default()
        };
        let mut event = writable_create();
        event.start = monday.clone();
        event.recurrence = rule("FREQ=WEEKLY;COUNT=3");
        let body = create_to_ical(&event, "u1");
        assert!(body.contains("DTSTART:20260531T233000Z\r\n"), "{body}");
        assert!(body.contains("RRULE:FREQ=WEEKLY;COUNT=3\r\n"), "{body}");
        assert!(!body.contains("VTIMEZONE"), "{body}");
        // The same date on both clocks: date parts are proven alike.
        let nine = EventTime::parse("2026-06-01T09:00:00+01:00", None).unwrap();
        push_recurrence(&mut Vec::new(), &rule("FREQ=WEEKLY;BYDAY=MO"), &nine).expect("alike");

        let stored = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID=Europe/Paris:20260601T003000\r\nRRULE:FREQ=WEEKLY;BYDAY=MO\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let moved = |start: EventTime| EventPatch {
            start: Some(start),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&stored, &moved(monday.clone())).expect("fixed clock");
        assert!(
            body.contains("DTSTART;TZID=Etc/GMT-1:20260601T003000\r\n"),
            "{body}"
        );
        assert!(body.contains("RRULE:FREQ=WEEKLY;BYDAY=MO\r\n"), "{body}");
        assert!(patch_to_ical(&stored, &moved(nine)).is_ok());
        // Restating the rule in the same patch is the way through.
        let restated = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(rule("FREQ=WEEKLY;BYDAY=SU"))),
            ..moved(EventTime::parse("2026-05-31T23:30:00Z", None).unwrap())
        };
        assert!(patch_to_ical(&stored, &restated).is_ok());
        // A start echoed as it is stored, spelled on another offset, is no move.
        let in_utc = parse_event(
            "/cal/two.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u2\r\nDTSTART:20260531T233000Z\r\nRRULE:FREQ=WEEKLY;BYDAY=SU\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert!(patch_to_ical(&in_utc, &moved(monday.clone())).is_ok());
        // A stored legacy offset start echoed, in its own offset or another,
        // keeps its stored line: no move, and the rule stays on +01:00.
        // (This pinned a refusal until the echo kept the line.)
        let legacy = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART:20260601T003000+0100\r\nRRULE:FREQ=WEEKLY;BYDAY=MO\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        for echo in [
            monday.clone(),
            EventTime::parse("2026-05-31T23:30:00Z", None).unwrap(),
        ] {
            let body = patch_to_ical(&legacy, &moved(echo)).expect("an echo is no move");
            assert!(body.contains("DTSTART:20260601T003000+0100\r\n"), "{body}");
        }
        // With the unchanged rule restated beside it, the rule is anchored on
        // the kept Monday line, not the echo's Sunday spelling.
        let restated_echo = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(rule("FREQ=WEEKLY;BYDAY=MO"))),
            ..moved(EventTime::parse("2026-05-31T23:30:00Z", None).unwrap())
        };
        let body = patch_to_ical(&legacy, &restated_echo).expect("the rule is unchanged");
        assert!(body.contains("DTSTART:20260601T003000+0100\r\n"), "{body}");
        // So is an all-day patch naming the mode it already has.
        let timed = EventPatch {
            is_all_day: Some(false),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&legacy, &timed).expect("no mode change");
        assert!(body.contains("DTSTART:20260601T003000+0100\r\n"), "{body}");
        let moved_legacy = patch_to_ical(
            &legacy,
            &moved(EventTime::parse("2026-06-01T00:15:00+01:00", None).unwrap()),
        )
        .expect("a genuine start write selects the fixed clock");
        assert!(moved_legacy.contains("DTSTART;TZID=Etc/GMT-1:20260601T001500\r\n"));
    }

    /// A start stored on a fixed-offset zone is echoed by its zoneless offset
    /// spelling: the line and the Monday rule beside it are kept. An offset
    /// that differs, or a DST zone, is still a move.
    #[test]
    fn a_fixed_zone_start_is_echoed_by_its_offset_spelling() {
        let monday = EventTime::parse("2026-06-01T00:30:00+01:00", None).unwrap();
        let moved = |start: EventTime| EventPatch {
            start: Some(start),
            ..EventPatch::default()
        };
        let stored = |tzid: &str| {
            parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID={tzid}:20260601T003000\r\nRRULE:FREQ=WEEKLY;BYDAY=MO\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            )
        };
        let fixed = stored("Etc/GMT-1");
        let body = patch_to_ical(&fixed, &moved(monday.clone())).expect("an echo is no move");
        assert!(
            body.contains("DTSTART;TZID=Etc/GMT-1:20260601T003000\r\n"),
            "{body}"
        );
        // A genuine clock change writes the new offset's zone, even at the
        // same instant. A DST zone echoed as an offset is also a real write.
        let body = patch_to_ical(
            &fixed,
            &moved(EventTime::parse("2026-06-01T01:30:00+02:00", None).unwrap()),
        )
        .expect("a different fixed clock");
        assert!(body.contains("DTSTART;TZID=Etc/GMT-2:20260601T013000\r\n"));
        let body = patch_to_ical(
            &stored("Europe/Paris"),
            &moved(EventTime::parse("2026-06-01T00:30:00+02:00", None).unwrap()),
        )
        .expect("a new clock for the DST series");
        assert!(body.contains("DTSTART;TZID=Etc/GMT-2:20260601T003000\r\n"));
    }

    #[test]
    fn date_cutoffs_survive_a_fixed_zone_annotation_on_an_all_day_start() {
        let mut event = writable_create();
        event.start = EventTime::parse("2026-06-01", Some("Etc/UTC".into())).unwrap();
        event.end = EventTime::parse("2026-06-02", None).unwrap();
        event.recurrence.rrule = Some("FREQ=DAILY;UNTIL=20260605".into());

        let body = create_to_ical(&event, "u1");
        assert!(body.contains("DTSTART;VALUE=DATE:20260601\r\n"), "{body}");
        assert!(
            body.contains("RRULE:FREQ=DAILY;UNTIL=20260605\r\n"),
            "{body}"
        );
    }

    #[test]
    fn fixed_offset_series_round_trips_and_keeps_its_clock_on_save() {
        for (input_offset, offset, zone, cutoff) in [
            ("+01:00", "+0100", "Etc/GMT-1", "20260628T233000Z"),
            ("+05:30", "+0530", "Bifrost-Fixed-1", "20260628T190000Z"),
        ] {
            let mut event = writable_create();
            event.start =
                EventTime::parse(format!("2026-06-01T00:30:00{input_offset}"), None).unwrap();
            event.end = EventTime::parse("2026-06-01T03:30:00+03:00", None).unwrap();
            event.recurrence = EventRecurrence {
                rrule: Some("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260629T003000".into()),
                rdate: vec![RecurrenceDate::from(key("2026-06-02T00:30:00"))],
                exdate: vec![key("2026-06-08T00:30:00")],
                ..EventRecurrence::default()
            };
            let rule = format!("FREQ=WEEKLY;BYDAY=MO;UNTIL={cutoff}");
            let body = create_to_ical(&event, "u1");
            let start_line = format!("DTSTART;TZID={zone}:20260601T003000\r\n");
            assert!(body.contains(&start_line), "{body}");
            assert_eq!(body.matches("BEGIN:STANDARD").count(), 1);
            assert!(body.contains(&format!("TZOFFSETFROM:{offset}\r\nTZOFFSETTO:{offset}")));
            assert!(body.contains("DTEND:20260601T003000Z\r\n"));
            assert!(body.contains(&format!("EXDATE;TZID={zone}:20260608T003000\r\n")));
            let read = |body| {
                parse_event(
                    "/cal/one.ics".into(),
                    CalendarId("/cal/".into()),
                    None,
                    body,
                )
            };
            let stored = read(&body);
            // A tz-database name reads back by name; the resource-local one
            // as the offset time it stands for.
            if zone.starts_with("Etc/") {
                assert_eq!(stored.start.timezone(), Some(zone));
            } else {
                assert_eq!(stored.start, event.start);
            }
            assert_eq!(stored.start.resolved_instant(), event.start.instant());

            // A copy built from the read-back fields keeps every time.
            let copy = EventCreate {
                start: stored.start.clone(),
                end: stored.end.clone().unwrap(),
                recurrence: stored.recurrence.clone(),
                ..writable_create()
            };
            let copied_body = create_to_ical(&copy, "u2");
            let copied = read(&copied_body);
            assert_eq!(copied.start, stored.start);
            assert_eq!(copied.end, stored.end);
            assert_eq!(copied.recurrence, stored.recurrence);
            assert_eq!(
                stored.end.as_ref().unwrap().resolved_instant(),
                event.end.instant()
            );
            assert_eq!(stored.recurrence.rrule.as_deref(), Some(rule.as_str()));
            assert_eq!(stored.recurrence.rdate, event.recurrence.rdate);
            assert_eq!(stored.recurrence.exdate, event.recurrence.exdate);
            assert!(!stored.recurrence.incomplete);

            let echo = EventPatch {
                start: Some(event.start.clone()),
                ..EventPatch::default()
            };
            assert_eq!(patch_to_ical(&stored, &echo).expect("offset echo"), body);
            let replace = EventPatch {
                recurrence: Some(RecurrenceEdit::Set(event.recurrence.clone())),
                ..echo.clone()
            };
            let replaced = patch_to_ical(&stored, &replace).expect("replace recurrence");
            assert!(replaced.contains(&start_line), "{replaced}");
            assert!(
                replaced.contains(&format!("RRULE:{rule}\r\n")),
                "{replaced}"
            );
            let clear = EventPatch {
                recurrence: Some(RecurrenceEdit::Clear),
                ..echo
            };
            let cleared = patch_to_ical(&stored, &clear).expect("clear recurrence");
            assert!(cleared.contains(&start_line), "{cleared}");
            let saved = read(&cleared);
            assert_eq!(saved.start, stored.start);
            assert_eq!(saved.recurrence, EventRecurrence::default());
        }
    }

    /// The offset projection of a resource-local fixed start is not what an
    /// echo is judged against: a UTC restatement of the same instant with a
    /// new rule moves the series onto UTC, not onto the kept fixed line.
    #[test]
    fn a_same_instant_utc_restatement_of_a_resource_local_start_is_written() {
        let mut event = writable_create();
        event.start = EventTime::parse("2026-06-01T00:30:00+05:30", None).unwrap();
        event.end = EventTime::parse("2026-06-01T03:30:00+05:30", None).unwrap();
        event.recurrence = EventRecurrence {
            rrule: Some("FREQ=WEEKLY;BYDAY=MO;COUNT=3".into()),
            ..EventRecurrence::default()
        };
        let body = create_to_ical(&event, "u1");
        assert!(body.contains("DTSTART;TZID=Bifrost-Fixed-1:20260601T003000\r\n"));
        let stored = parse_event(
            "/cal/one.ics".into(),
            CalendarId("/cal/".into()),
            None,
            &body,
        );
        let patch = EventPatch {
            start: Some(EventTime::parse("2026-05-31T19:00:00Z", None).unwrap()),
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY;BYDAY=SU;COUNT=3".into()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let patched = patch_to_ical(&stored, &patch).expect("a restated start");
        assert!(
            patched.contains("DTSTART:20260531T190000Z\r\n"),
            "{patched}"
        );
    }

    #[test]
    fn fixed_offset_series_patch_allocates_a_name_around_resource_definitions_and_references() {
        let stored = parse_event(
            "/cal/one.ics".into(),
            CalendarId("/cal/".into()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Etc/GMT-1\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0200\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260531T230000Z\r\nDTEND;TZID=Etc/GMT-1:20260601T030000\r\nRRULE:FREQ=WEEKLY;BYDAY=SU;UNTIL=20260628T230000Z\r\nBEGIN:VALARM\r\nX-OTHER;TZID=Bifrost-Fixed-1:20260601T090000\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let start = EventTime::parse("2026-06-01T00:30:00+01:00", None).unwrap();
        let patch = EventPatch {
            start: Some(start.clone()),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&stored, &patch),
            Err(PatchError::UnrepresentableRecurrence)
        );
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260629T003000".into()),
                ..EventRecurrence::default()
            })),
            ..patch
        };
        let body = patch_to_ical(&stored, &patch).expect("a collision-free fixed zone");
        assert!(
            body.contains("DTSTART;TZID=Bifrost-Fixed-2:20260601T003000\r\n"),
            "{body}"
        );
        assert!(body.contains("RRULE:FREQ=WEEKLY;BYDAY=MO;UNTIL=20260628T233000Z\r\n"));
        let saved = parse_event(
            "/cal/one.ics".into(),
            CalendarId("/cal/".into()),
            None,
            &body,
        );
        assert_eq!(saved.start.resolved_instant(), start.instant());
        assert_eq!(saved.end, stored.end);
    }

    /// A recurrence-only patch keeps a stored legacy offset `DTSTART`, so the
    /// rule is checked on that start's +01:00 clock, where `BYDAY=MO` expands
    /// as written, and the dates are written as the instants they name.
    #[test]
    fn a_recurrence_only_patch_writes_on_the_kept_start_clock() {
        let legacy = parse_event(
            "/cal/three.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u3\r\nDTSTART:20260601T003000+0100\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let patch = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY;BYDAY=MO;COUNT=4".to_string()),
                exdate: vec![key("2026-06-08T00:30:00")],
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&legacy, &patch).expect("the rule expands on the kept clock");
        assert!(body.contains("DTSTART:20260601T003000+0100\r\n"), "{body}");
        assert!(
            body.contains("RRULE:FREQ=WEEKLY;BYDAY=MO;COUNT=4\r\n"),
            "{body}"
        );
        assert!(body.contains("EXDATE:20260607T233000Z\r\n"), "{body}");
    }

    #[test]
    fn valarm_projects_relative_and_absolute_reminders() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\nBEGIN:VALARM\r\nACTION:EMAIL\r\nTRIGGER;RELATED=END:PT5M\r\nEND:VALARM\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER;VALUE=DATE-TIME:20260602T110000Z\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.reminders.len(), 3);
        assert_eq!(
            event.reminders[0].trigger,
            ReminderTrigger::Relative {
                offset: "-PT15M".parse().unwrap(),
                relative_to: ReminderRelativeTo::Start,
            }
        );
        assert_eq!(event.reminders[0].action.as_deref(), Some("DISPLAY"));
        assert_eq!(
            event.reminders[1].trigger,
            ReminderTrigger::Relative {
                offset: "PT5M".parse().unwrap(),
                relative_to: ReminderRelativeTo::End,
            }
        );
        assert_eq!(
            event.reminders[2].trigger,
            ReminderTrigger::Absolute("2026-06-02T11:00:00Z".parse().unwrap())
        );
    }

    #[test]
    fn serializes_create_payload() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: Some("Planning".to_string()),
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
            "uid-1",
        );

        assert!(body.contains("UID:uid-1"));
        assert!(body.contains("SUMMARY:Planning"));
        assert!(body.contains("DTSTART:20260602T120000Z"));
    }

    #[test]
    fn serializes_create_organizer() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed("2026-06-02T12:00:00Z".to_string(), None),
                end: EventTime::from_observed("2026-06-02T13:00:00Z".to_string(), None),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: Some(EventOrganizer {
                    address: CalendarAddress::Email("ada@example.test".to_string()),
                    name: Some("Ada Lovelace".to_string()),
                }),
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("ORGANIZER;CN=Ada Lovelace:mailto:ada@example.test"));
    }

    #[test]
    fn serializes_numeric_offset_datetime_as_utc() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed("2026-06-02T12:00:00+02:00".to_string(), None),
                end: EventTime::from_observed("2026-06-02T13:00:00+02:00".to_string(), None),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("DTSTART:20260602T100000Z"));
        assert!(body.contains("DTEND:20260602T110000Z"));
    }

    #[test]
    fn serializes_timezone_datetime_as_local_ical_value() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed(
                    "2026-06-02T12:00:00Z".to_string(),
                    Some("Europe/Oslo".to_string()),
                ),
                end: EventTime::from_observed(
                    "2026-06-02T13:00:00Z".to_string(),
                    Some("Europe/Oslo".to_string()),
                ),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("BEGIN:VTIMEZONE"));
        assert!(body.contains("TZID:Europe/Oslo"));
        assert!(body.contains("BEGIN:STANDARD"));
        // June 2 is summer time in Oslo: CEST = +0200. Previously this stub
        // asserted +0000, which encoded the very bug being fixed (a server
        // trusting the VTIMEZONE read the wall-clock as UTC and shifted the
        // event by 2h).
        assert!(body.contains("TZOFFSETFROM:+0200"));
        assert!(body.contains("TZOFFSETTO:+0200"));
        // The `Z` values name instants; under the TZID they must render as
        // the zone's wall clock (12:00Z = 14:00 CEST), not the UTC wall
        // clock the old code emitted (a silent 2h shift on the wire).
        assert!(body.contains("DTSTART;TZID=Europe/Oslo:20260602T140000"));
        assert!(body.contains("DTEND;TZID=Europe/Oslo:20260602T150000"));
    }

    fn zoned_create(start: &str, end: &str, zone: &str) -> EventCreate {
        EventCreate {
            calendar_id: CalendarId("/cal/".to_string()),
            title: None,
            description: None,
            location: None,
            start: EventTime::from_observed(start.to_string(), Some(zone.to_string())),
            end: EventTime::from_observed(end.to_string(), Some(zone.to_string())),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: EventRecurrence::default(),
        }
    }

    /// A numeric-offset value names an instant exactly as a `Z` one does, so
    /// under a TZID it is written as that instant's wall clock in the zone:
    /// `12:00+00:00` in Oslo's summer is 14:00 there, and its own clock under
    /// the zone label would put the meeting two hours early. The VTIMEZONE
    /// anchor moves with it. An unknown zone keeps the value's own clock.
    #[test]
    fn a_numeric_offset_value_is_written_in_its_zone() {
        let body = create_to_ical(
            &zoned_create(
                "2026-06-02T12:00:00+00:00",
                "2026-06-02T14:00:00+01:00",
                "Europe/Oslo",
            ),
            "uid-1",
        );
        assert!(body.contains("DTSTART;TZID=Europe/Oslo:20260602T140000"));
        assert!(body.contains("DTEND;TZID=Europe/Oslo:20260602T150000"));
        assert!(body.contains("TZOFFSETFROM:+0200"));

        let body = create_to_ical(
            &zoned_create(
                "2026-06-02T12:00:00+05:00",
                "2026-06-02T13:00:00+05:00",
                "Nowhere/Unknown",
            ),
            "uid-1",
        );
        assert!(body.contains("DTSTART;TZID=Nowhere/Unknown:20260602T120000"));
    }

    /// 02:30 happens twice in Oslo on 2026-10-25. The first pass (00:30Z) is
    /// written; the second (01:30Z, the same wall clock an hour later) would
    /// be read back as the first, so it is refused as unrepresentable.
    #[test]
    fn an_instant_in_the_second_pass_of_a_fall_back_hour_is_refused() {
        let first = super::create_to_ical(
            &zoned_create(
                "2026-10-25T00:30:00Z",
                "2026-10-25T03:30:00+01:00",
                "Europe/Oslo",
            ),
            "uid-1",
        )
        .expect("the first pass is representable");
        assert!(first.contains("DTSTART;TZID=Europe/Oslo:20261025T023000"));

        let second = super::create_to_ical(
            &zoned_create(
                "2026-10-25T02:30:00+01:00",
                "2026-10-25T03:30:00+01:00",
                "Europe/Oslo",
            ),
            "uid-1",
        );
        assert_eq!(
            second,
            Err(WriteError {
                field: "start",
                reason: REPEATED_HOUR,
            })
        );
    }

    #[test]
    fn vtimezone_offset_tracks_winter_standard_time() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed(
                    "2026-01-15T12:00:00Z".to_string(),
                    Some("Europe/Oslo".to_string()),
                ),
                end: EventTime::from_observed(
                    "2026-01-15T13:00:00Z".to_string(),
                    Some("Europe/Oslo".to_string()),
                ),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        // January is winter time in Oslo: CET = +0100, so the 12:00Z
        // instant is 13:00 on the local wall clock.
        assert!(body.contains("TZOFFSETTO:+0100"));
        assert!(body.contains("DTSTART;TZID=Europe/Oslo:20260115T130000"));
    }

    #[test]
    fn vtimezone_unknown_zone_omits_offset_block() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed(
                    "2026-06-02T12:00:00Z".to_string(),
                    Some("Custom/Bogus".to_string()),
                ),
                end: EventTime::from_observed(
                    "2026-06-02T13:00:00Z".to_string(),
                    Some("Custom/Bogus".to_string()),
                ),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        // The bare VTIMEZONE still names the zone for servers that resolve it
        // themselves, but we never assert a misleading offset for an unknown
        // zone.
        assert!(body.contains("BEGIN:VTIMEZONE"));
        assert!(body.contains("TZID:Custom/Bogus"));
        assert!(!body.contains("TZOFFSETTO"));
        assert!(!body.contains("BEGIN:STANDARD"));
    }

    /// The offset in force at `at` by the observances of the one VTIMEZONE in
    /// `body`, read the way a server that trusts the component reads it: the
    /// latest onset at or before `at`, each onset's local time on the offset
    /// before it.
    fn embedded_offset(body: &str, at: Timestamp) -> Option<i32> {
        let unfolded = body.replace("\r\n ", "");
        let parse_offset = |text: &str| -> i32 {
            let sign = if text.starts_with('-') { -1 } else { 1 };
            let digits = &text[1..];
            let field = |range: std::ops::Range<usize>| {
                digits
                    .get(range)
                    .map_or(0, |part| part.parse::<i32>().unwrap())
            };
            sign * (field(0..2) * 3600 + field(2..4) * 60 + field(4..6))
        };
        let mut best: Option<(Timestamp, i32)> = None;
        let mut onsets: Vec<String> = Vec::new();
        let mut from = 0;
        for line in unfolded.split("\r\n") {
            if let Some(value) = line.strip_prefix("DTSTART:") {
                onsets = vec![value.to_string()];
            } else if let Some(values) = line.strip_prefix("RDATE:") {
                onsets.extend(values.split(',').map(str::to_string));
            } else if let Some(value) = line.strip_prefix("TZOFFSETFROM:") {
                from = parse_offset(value);
            } else if let Some(value) = line.strip_prefix("TZOFFSETTO:") {
                let to = parse_offset(value);
                for onset in &onsets {
                    let local: civil::DateTime =
                        civil::DateTime::strptime("%Y%m%dT%H%M%S", onset).unwrap();
                    let instant = Offset::from_seconds(from)
                        .unwrap()
                        .to_timestamp(local)
                        .unwrap();
                    if instant <= at && best.is_none_or(|(seen, _)| instant >= seen) {
                        best = Some((instant, to));
                    }
                }
            }
        }
        best.map(|(_, offset)| offset)
    }

    /// The written VTIMEZONE carries the zone's transitions, so a server that
    /// trusts it reads a weekly Oslo series on the offset each date has, not
    /// the start's offset all year; the component keeps the TZID the DTSTART
    /// spells (here a Windows name the tz database knows by alias).
    #[test]
    fn the_written_vtimezone_carries_the_zones_transitions() {
        let mut event = zoned_create(
            "2026-01-15T09:00:00",
            "2026-01-15T10:00:00",
            "W. Europe Standard Time",
        );
        event.recurrence.rrule = Some("FREQ=WEEKLY".to_string());
        let body = create_to_ical(&event, "uid-1");
        assert!(body.contains("TZID:W. Europe Standard Time\r\n"));
        let at = |text: &str| text.parse::<Timestamp>().unwrap();
        assert_eq!(
            embedded_offset(&body, at("2026-01-15T08:00:00Z")),
            Some(3600)
        );
        assert_eq!(
            embedded_offset(&body, at("2026-07-16T07:00:00Z")),
            Some(7200)
        );
        // An open-ended series is covered far past the ten-year cushion.
        assert_eq!(
            embedded_offset(&body, at("2090-07-13T07:00:00Z")),
            Some(7200)
        );
        assert_eq!(
            embedded_offset(&body, at("2090-12-14T08:00:00Z")),
            Some(3600)
        );

        // A one-off still covers the years it may be dragged into.
        let one_off = create_to_ical(
            &zoned_create("2026-01-15T09:00:00", "2026-01-15T10:00:00", "Europe/Oslo"),
            "uid-1",
        );
        assert_eq!(
            embedded_offset(&one_off, at("2030-07-15T07:00:00Z")),
            Some(7200)
        );
    }

    /// An offset with seconds keeps them, and a block is labelled by the
    /// zone's own DST flag; the coverage starts shortly before the event, so
    /// its first summer onset is the one after it.
    #[test]
    fn utc_offsets_keep_their_seconds() {
        assert_eq!(
            format_utc_offset(Offset::from_seconds(3600).unwrap()),
            "+0100"
        );
        assert_eq!(
            format_utc_offset(Offset::from_seconds(-(17 * 60 + 30)).unwrap()),
            "-001730"
        );
        let body = create_to_ical(
            &zoned_create("2026-01-15T09:00:00", "2026-01-15T10:00:00", "Europe/Oslo"),
            "uid-1",
        );
        assert!(body.contains("BEGIN:DAYLIGHT\r\nDTSTART:20260329T020000"));
    }

    #[test]
    fn create_payload_writes_transparency_and_classification() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: None,
                description: None,
                location: None,
                start: EventTime::from_observed("2026-06-02T12:00:00Z".to_string(), None),
                end: EventTime::from_observed("2026-06-02T13:00:00Z".to_string(), None),
                status: EventStatus::Tentative,
                availability: EventAvailability::Free,
                visibility: EventVisibility::Private,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("STATUS:TENTATIVE"));
        assert!(body.contains("TRANSP:TRANSPARENT"));
        assert!(body.contains("CLASS:PRIVATE"));
    }

    #[test]
    fn patch_preserves_unmodeled_vevent_properties() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            Some("e1".to_string()),
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nSTATUS:CANCELLED\r\nORGANIZER;CN=Owner:mailto:owner@example.test\r\nTRANSP:TRANSPARENT\r\nCLASS:PRIVATE\r\nRECURRENCE-ID:20260609T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("title patch should serialize");

        assert!(body.contains("SUMMARY:New"));
        assert!(!body.contains("SUMMARY:Old"));
        assert!(body.contains("STATUS:CANCELLED"));
        assert!(body.contains("ORGANIZER;CN=Owner:mailto:owner@example.test"));
        assert!(body.contains("TRANSP:TRANSPARENT"));
        assert!(body.contains("CLASS:PRIVATE"));
        assert!(body.contains("RECURRENCE-ID:20260609T120000Z"));
    }

    #[test]
    fn patch_preserves_non_event_calendar_components() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            Some("e1".to_string()),
            "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nDTSTART;TZID=Europe/Oslo:20260602T120000\r\nDTEND;TZID=Europe/Oslo:20260602T130000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("title patch should serialize");

        assert!(body.contains("BEGIN:VTIMEZONE"));
        assert!(body.contains("TZID:Europe/Oslo"));
        assert!(body.contains("END:VTIMEZONE"));
        assert!(body.contains("SUMMARY:New"));
    }

    #[test]
    fn parses_transparency_and_classification() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nTRANSP:TRANSPARENT\r\nCLASS:CONFIDENTIAL\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.availability, EventAvailability::Free);
        assert_eq!(event.visibility, EventVisibility::Confidential);
    }

    #[test]
    fn missing_transparency_and_classification_default_to_unknown_and_default() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.availability, EventAvailability::Unknown);
        assert_eq!(event.visibility, EventVisibility::Default);
    }

    #[test]
    fn absent_status_is_confirmed_and_unrecognized_status_is_unknown() {
        let status_of = |status_line: &str| {
            parse_event(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &format!(
                    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\n{status_line}END:VEVENT\r\nEND:VCALENDAR\r\n"
                ),
            )
            .status
        };

        assert_eq!(status_of(""), EventStatus::Confirmed);
        assert_eq!(status_of("STATUS:CANCELLED\r\n"), EventStatus::Cancelled);
        assert_eq!(status_of("STATUS:X-WEIRD\r\n"), EventStatus::Unknown);
    }

    #[test]
    fn patch_replaces_transparency_and_classification() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            Some("e1".to_string()),
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Keep\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nTRANSP:OPAQUE\r\nCLASS:PUBLIC\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                availability: Some(EventAvailability::Free),
                visibility: Some(EventVisibility::Private),
                ..EventPatch::default()
            },
        )
        .expect("availability/visibility patch should serialize");

        assert!(body.contains("TRANSP:TRANSPARENT"));
        assert!(!body.contains("TRANSP:OPAQUE"));
        assert!(body.contains("CLASS:PRIVATE"));
        assert!(!body.contains("CLASS:PUBLIC"));
        assert!(body.contains("SUMMARY:Keep"));

        // Round-trips back to the modeled values written by the patch.
        let updated = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        assert_eq!(updated.availability, EventAvailability::Free);
        assert_eq!(updated.visibility, EventVisibility::Private);
    }

    #[test]
    fn patch_clearing_visibility_to_default_strips_class() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nCLASS:PRIVATE\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                visibility: Some(EventVisibility::Default),
                ..EventPatch::default()
            },
        )
        .expect("visibility clear should serialize");

        assert!(!body.contains("CLASS:"));
    }

    #[test]
    fn patch_clear_removes_only_targeted_scalar_property() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nDESCRIPTION:Details\r\nLOCATION:Room\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nSTATUS:CONFIRMED\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                description: Some(None),
                ..EventPatch::default()
            },
        )
        .expect("description patch should serialize");

        assert!(!body.contains("DESCRIPTION:"));
        assert!(body.contains("SUMMARY:Old"));
        assert!(body.contains("LOCATION:Room"));
        assert!(body.contains("STATUS:CONFIRMED"));
    }

    #[test]
    fn rsvp_patch_updates_matching_attendee_only() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nATTENDEE;PARTSTAT=NEEDS-ACTION:mailto:one@example.test\r\nATTENDEE;PARTSTAT=NEEDS-ACTION:mailto:two@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let index = rsvp_attendee(
            &current,
            &[CalendarAddress::Email("two@example.test".into())],
        )
        .expect("matching attendee");
        let patch = rsvp_patch(&current, RsvpStatus::Accepted, index);
        let attendees = patch.attendees.expect("attendee patch");

        assert_eq!(attendees[0].status, RsvpStatus::NeedsAction);
        assert_eq!(attendees[1].status, RsvpStatus::Accepted);
    }

    #[test]
    fn attendee_patch_and_rsvp_preserve_scheduling_parameters() {
        let answering = concat!(
            "attendee;CN=Doe\\; Ada;role=X-CUSTOM;RSVP=TRUE;",
            "SCHEDULE-AGENT=NONE;CUTYPE=GROUP;",
            "DELEGATED-FROM=\"mailto:one@example.test\",\"mailto:two@example.test\";",
            "X-CUSTOM=\"a;b:c,d\"",
        );
        let other =
            "ATTENDEE;SENT-BY=\"mailto:proxy@example.test\";\r\n SCHEDULE-AGENT=NONE:urn:uuid:room";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &format!(
                "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
                 {answering};PARTSTAT=NEEDS-ACTION:MAILTO:ada@example.test\r\n\
                 {other}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
            ),
        );
        let index = rsvp_attendee(
            &current,
            &[CalendarAddress::Email("ada@example.test".into())],
        )
        .expect("matching attendee");
        let patch = rsvp_patch(&current, RsvpStatus::Accepted, index);
        let body = patch_to_ical(&current, &patch).expect("write RSVP");
        assert!(body.contains(other), "{body}");
        let unfolded = body.replace("\r\n ", "");
        assert!(
            unfolded.contains(&format!(
                "{answering};PARTSTAT=ACCEPTED:MAILTO:ada@example.test"
            )),
            "{unfolded}"
        );

        let mut attendees = current.attendees.clone();
        attendees[0].name = None;
        attendees[0].role = AttendeeRole::Optional;
        let body = patch_to_ical(
            &current,
            &EventPatch {
                attendees: Some(attendees),
                ..EventPatch::default()
            },
        )
        .expect("write attendee edit");
        let unfolded = body.replace("\r\n ", "");
        assert!(body.contains(other), "{body}");
        assert!(!unfolded.contains("CN="), "{unfolded}");
        assert!(!unfolded.contains("X-CUSTOM;"), "{unfolded}");
        assert!(unfolded.contains(";ROLE=OPT-PARTICIPANT:"), "{unfolded}");
        assert!(unfolded.contains(";PARTSTAT=NEEDS-ACTION;"), "{unfolded}");
        assert!(unfolded.contains(";SCHEDULE-AGENT=NONE;"), "{unfolded}");
        assert!(unfolded.contains(";X-CUSTOM=\"a;b:c,d\";"), "{unfolded}");
    }

    #[test]
    fn non_participant_reads_as_resource_unless_a_person() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             ATTENDEE;ROLE=NON-PARTICIPANT:mailto:room@example.test\r\n\
             ATTENDEE;CUTYPE=RESOURCE;ROLE=NON-PARTICIPANT:mailto:pc@example.test\r\n\
             ATTENDEE;CUTYPE=GROUP;ROLE=NON-PARTICIPANT:mailto:list@example.test\r\n\
             ATTENDEE;CUTYPE=individual;ROLE=NON-PARTICIPANT:mailto:fyi@example.test\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let roles: Vec<_> = current.attendees.iter().map(|a| a.role).collect();
        assert_eq!(
            roles,
            [
                AttendeeRole::Resource,
                AttendeeRole::Resource,
                AttendeeRole::Informational,
                AttendeeRole::Informational,
            ]
        );
    }

    #[test]
    fn informational_and_resource_writes_name_their_kind() {
        let attendee = |role| EventAttendee {
            address: CalendarAddress::Email("a@example.test".into()),
            name: None,
            role,
            status: RsvpStatus::NeedsAction,
        };
        let fyi = attendee_to_line(&attendee(AttendeeRole::Informational)).unwrap();
        assert!(
            fyi.contains(";CUTYPE=INDIVIDUAL;ROLE=NON-PARTICIPANT;RSVP=FALSE;"),
            "{fyi}"
        );
        let room = attendee_to_line(&attendee(AttendeeRole::Resource)).unwrap();
        assert!(
            room.contains(";CUTYPE=RESOURCE;ROLE=NON-PARTICIPANT;"),
            "{room}"
        );
    }

    #[test]
    fn informational_role_edits_rewrite_kind_and_reply_request() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n\
             ATTENDEE;CUTYPE=GROUP;ROLE=OPT-PARTICIPANT;RSVP=TRUE:mailto:list@example.test\r\n\
             ATTENDEE;CUTYPE=INDIVIDUAL;ROLE=NON-PARTICIPANT;RSVP=FALSE:mailto:fyi@example.test\r\n\
             ATTENDEE;ROLE=NON-PARTICIPANT:mailto:room@example.test\r\n\
             END:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let mut attendees = current.attendees.clone();
        attendees[0].role = AttendeeRole::Informational;
        attendees[1].role = AttendeeRole::Optional;
        attendees[2].role = AttendeeRole::Informational;
        let body = patch_to_ical(
            &current,
            &EventPatch {
                attendees: Some(attendees),
                ..EventPatch::default()
            },
        )
        .expect("write attendee edit");
        let unfolded = body.replace("\r\n ", "");
        assert!(
            unfolded.contains(
                "ATTENDEE;CUTYPE=GROUP;ROLE=NON-PARTICIPANT;RSVP=FALSE:mailto:list@example.test"
            ),
            "{unfolded}"
        );
        assert!(
            unfolded.contains(
                "ATTENDEE;CUTYPE=INDIVIDUAL;ROLE=OPT-PARTICIPANT;RSVP=TRUE:mailto:fyi@example.test"
            ),
            "{unfolded}"
        );
        assert!(
            unfolded.contains(
                "ATTENDEE;CUTYPE=INDIVIDUAL;ROLE=NON-PARTICIPANT;RSVP=FALSE:mailto:room@example.test"
            ),
            "{unfolded}"
        );
        let reread = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        let roles: Vec<_> = reread.attendees.iter().map(|a| a.role).collect();
        assert_eq!(
            roles,
            [
                AttendeeRole::Informational,
                AttendeeRole::Optional,
                AttendeeRole::Informational,
            ]
        );
    }

    #[test]
    fn rsvp_patch_rejects_missing_authenticated_attendee() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nATTENDEE;PARTSTAT=NEEDS-ACTION:mailto:one@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let error = rsvp_attendee(
            &current,
            &[CalendarAddress::Email("two@example.test".into())],
        )
        .expect_err("missing attendee should fail");

        assert_eq!(error, "authenticated attendee not found");
    }

    #[test]
    fn rsvp_attendee_rejects_two_invited_identities() {
        let current = parse_event(
            "/cal/one.ics".into(),
            CalendarId("/cal/".into()),
            None,
            concat!(
                "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n",
                "ATTENDEE:mailto:ada%3Fwest@example.test\r\n",
                "ATTENDEE:urn:uuid:ada\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
            ),
        );
        let addresses = [
            CalendarAddress::Email("ada?west@EXAMPLE.TEST".into()),
            CalendarAddress::Uri("urn:uuid:ada".into()),
        ];
        assert_eq!(rsvp_attendee(&current, &addresses[..1]), Ok(0));
        assert_eq!(rsvp_attendee(&current, &addresses[1..]), Ok(1));
        assert!(rsvp_attendee(&current, &addresses).is_err());
    }

    #[test]
    fn rsvp_mailto_codec_distinguishes_uri_delimiters_from_mailbox_data() {
        for (uri, mailbox, encoded) in [
            (
                "MAILTO:Ops%3fWest%25@example.test?subject=Planning",
                "Ops?West%@example.test",
                "mailto:Ops%3FWest%25@example.test",
            ),
            (
                "mailto:%22a%2Cb%22@example.test",
                "\"a,b\"@example.test",
                "mailto:%22a%2Cb%22@example.test",
            ),
        ] {
            let address = cal_address(uri).expect("single scheduling mailbox");
            assert_eq!(address, CalendarAddress::Email(mailbox.into()));
            assert_eq!(calendar_address_uri(&address).as_deref(), Some(encoded));
        }
        for invalid in [
            "mailto:a@example.test,b@example.test",
            "mailto:a%ZZ@example.test",
            "mailto:a%0A@example.test",
            "mailto:a@example.test#fragment",
            "mailto:?to=a@example.test",
        ] {
            assert_eq!(cal_address(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn rsvp_reply_ical_builds_itip_reply() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nORGANIZER;CN=Owner:mailto:owner@example.test\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nATTENDEE;CN=Ada;PARTSTAT=NEEDS-ACTION:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = rsvp_reply_ical(
            &current,
            RsvpStatus::Accepted,
            0,
            current.organizer.as_ref().unwrap(),
        )
        .expect("itip reply");
        let unfolded = LineReader::from_slice(body.as_bytes())
            .map(|line| line.expect("the reply is UTF-8").as_str().to_string())
            .collect::<Vec<_>>()
            .join("\n");

        assert!(unfolded.contains("METHOD:REPLY"));
        assert!(unfolded.contains("UID:u1"));
        assert!(!unfolded.contains("SEQUENCE:"));
        assert!(unfolded.contains("ORGANIZER;CN=Owner:mailto:owner@example.test"));
        assert!(unfolded.contains(
            "ATTENDEE;CN=Ada;ROLE=REQ-PARTICIPANT;PARTSTAT=ACCEPTED:mailto:ada@example.test"
        ));
        assert!(unfolded.contains("PRODID:"), "{unfolded}");
    }

    /// The reply restates none of the schedule, so an invitation on a TZID
    /// sends no TZID value and needs no VTIMEZONE, and a DURATION end is not
    /// turned into a DTEND the request never had.
    #[test]
    fn rsvp_reply_ical_restates_no_schedule() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nORGANIZER:mailto:owner@example.test\r\nDTSTART;TZID=Europe/Oslo:20260602T120000\r\nDURATION:PT1H\r\nATTENDEE;PARTSTAT=NEEDS-ACTION:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        let body = rsvp_reply_ical(
            &current,
            RsvpStatus::Accepted,
            0,
            current.organizer.as_ref().unwrap(),
        )
        .expect("itip reply");
        for absent in ["DTSTART", "DTEND", "DURATION", "TZID"] {
            assert!(!body.contains(absent), "{body}");
        }
    }

    #[test]
    fn rsvp_reply_ical_carries_a_nonzero_sequence() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSEQUENCE:12\r\nORGANIZER:mailto:owner@example.test\r\nDTSTART:20260602T120000Z\r\nATTENDEE:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = rsvp_reply_ical(
            &current,
            RsvpStatus::Accepted,
            0,
            current.organizer.as_ref().unwrap(),
        )
        .expect("itip reply");
        let unfolded = LineReader::from_slice(body.as_bytes())
            .map(|line| line.expect("the reply is UTF-8").as_str().to_string())
            .collect::<Vec<_>>()
            .join("\n");

        assert!(unfolded.contains("SEQUENCE:12"));
    }

    #[test]
    fn rsvp_reply_ical_omits_a_zero_sequence() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSEQUENCE:0\r\nORGANIZER:mailto:owner@example.test\r\nDTSTART:20260602T120000Z\r\nATTENDEE:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = rsvp_reply_ical(
            &current,
            RsvpStatus::Accepted,
            0,
            current.organizer.as_ref().unwrap(),
        )
        .expect("itip reply");

        assert!(!body.contains("SEQUENCE:"));
    }

    #[test]
    fn recurrence_patch_replaces_stale_recurrence_lines() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY\r\nRDATE:20260603T120000Z\r\nEXDATE:20260604T120000Z\r\nSTATUS:CONFIRMED\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
                    rdate: Vec::new(),
                    exdate: Vec::new(),
                    recurrence_id: None,
                    incomplete: false,
                })),
                ..EventPatch::default()
            },
        )
        .expect("recurrence patch should serialize");

        assert!(body.contains("RRULE:FREQ=DAILY;COUNT=2"));
        assert!(!body.contains("RRULE:FREQ=WEEKLY"));
        assert!(!body.contains("RDATE:20260603T120000Z"));
        assert!(!body.contains("EXDATE:20260604T120000Z"));
        assert!(body.contains("STATUS:CONFIRMED"));
    }

    #[test]
    fn recurrence_patch_rejects_override_vevents() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Override\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let error = patch_to_ical(
            &current,
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
                    rdate: Vec::new(),
                    exdate: Vec::new(),
                    recurrence_id: None,
                    incomplete: false,
                })),
                ..EventPatch::default()
            },
        )
        .expect_err("recurrence override patch should be refused");

        assert_eq!(error, PatchError::RecurrenceOverride);
    }

    /// Property names are case-insensitive, and caldata uppercases them, so the
    /// projection sees a lowercase override. Against the exact-match guard this
    /// patch was ACCEPTED and spliced into the master with the override left
    /// in place.
    #[test]
    fn recurrence_patch_rejects_a_lowercase_override_vevent() {
        let raw = "BEGIN:VCALENDAR\r\nbegin:vevent\r\nuid:u1\r\ndtstart:20260602T120000Z\r\ndtend:20260602T130000Z\r\nrrule:FREQ=WEEKLY\r\nend:vevent\r\nbegin:vevent\r\nuid:u1\r\nrecurrence-id:20260609T120000Z\r\nsummary:Override\r\ndtstart:20260609T140000Z\r\ndtend:20260609T150000Z\r\nend:vevent\r\nEND:VCALENDAR\r\n";
        let projected = events_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            raw,
        )
        .expect("a lowercase body tokenizes");
        assert_eq!(
            projected.len(),
            2,
            "the projection reads the lowercase override as one"
        );
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            raw,
        );

        let error = patch_to_ical(
            &current,
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
                    rdate: Vec::new(),
                    exdate: Vec::new(),
                    recurrence_id: None,
                    incomplete: false,
                })),
                ..EventPatch::default()
            },
        )
        .expect_err("a lowercase override is still an override");

        assert_eq!(error, PatchError::RecurrenceOverride);
    }

    const OVERRIDE_FIRST: &str = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Override\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Master\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";

    fn title_patch(title: &str) -> EventPatch {
        EventPatch {
            title: Some(Some(title.to_string())),
            ..EventPatch::default()
        }
    }

    /// A body whose first VEVENT is an override still projects, and patches,
    /// the master. Reverting `select_block_index` to `blocks.first()` in
    /// `event_from_ical` fails the projection assertion; reverting it in
    /// `patch_to_ical` alone splices "Updated" into the override.
    #[test]
    fn an_override_first_body_patches_the_master_it_projected() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            OVERRIDE_FIRST,
        );
        assert_eq!(current.title.as_deref(), Some("Master"));
        assert_eq!(current.recurrence.recurrence_id, None);

        let body = patch_to_ical(&current, &title_patch("Updated")).expect("splices the master");

        let override_end = OVERRIDE_FIRST.find("END:VEVENT").expect("first VEVENT");
        assert!(
            body.starts_with(&OVERRIDE_FIRST[..override_end]),
            "the override VEVENT is byte-identical: {body:?}"
        );
        assert!(body.contains("SUMMARY:Updated\r\n"));
        assert!(!body.contains("SUMMARY:Master"));
        assert!(body.contains("SUMMARY:Override\r\n"));
        // The patched body still projects the same master.
        let reread = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
        );
        assert_eq!(reread.title.as_deref(), Some("Updated"));
    }

    const LONE_OVERRIDE: &str = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Alone\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";

    const TWO_OVERRIDES: &str = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:First\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260616T120000Z\r\nSUMMARY:Second\r\nDTSTART:20260616T140000Z\r\nDTEND:20260616T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";

    fn project_instance(
        body: &str,
        instance: Option<&str>,
    ) -> Result<CalendarEvent, EventProjectionError> {
        event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
            instance,
        )
    }

    /// A resource holding a single override and no master: the bare id is that
    /// override, a scalar patch lands on it, and a recurrence replacement is
    /// still refused. Reverting the `blocks.len() == 1` arm of
    /// `select_block_index` makes the projection fail with `AmbiguousResource`.
    #[test]
    fn a_lone_override_is_the_event_of_its_bare_resource_id() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            LONE_OVERRIDE,
        );
        assert_eq!(current.title.as_deref(), Some("Alone"));
        // Read by the bare id, it is still listed under its qualified id.
        assert_eq!(current.id.0, "/cal/one.ics#2026-06-09T12:00:00");

        let patched = patch_to_ical(&current, &title_patch("Edited")).expect("splices");
        assert!(patched.contains("SUMMARY:Edited\r\n"));
        assert!(!patched.contains("SUMMARY:Alone"));

        let recurrence = EventPatch {
            recurrence: Some(RecurrenceEdit::Clear),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&current, &recurrence),
            Err(PatchError::RecurrenceOverride)
        );
        // The override's own recurrence copied back with a title edit writes
        // no schedule, so it splices like the title alone.
        let copied = EventPatch {
            title: Some(Some("Edited".to_string())),
            recurrence: Some(RecurrenceEdit::Set(current.recurrence.clone())),
            ..EventPatch::default()
        };
        assert_eq!(
            patch_to_ical(&current, &copied),
            patch_to_ical(&current, &title_patch("Edited"))
        );
    }

    /// Every id the listing mints for a resource of overrides reads back as the
    /// VEVENT it named, and patches only that VEVENT. Reverting the `instance`
    /// arm of `select_block_index` to the first-override fallback makes the
    /// second instance project "First"; reverting the patch writer's
    /// `current.recurrence.recurrence_id` argument to `None` splices "Edited"
    /// into the first VEVENT instead.
    #[test]
    fn a_listed_override_id_reads_and_patches_the_vevent_it_named() {
        let listed = events_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            TWO_OVERRIDES,
        )
        .expect("lists");
        assert_eq!(listed.len(), 2);
        for (listed_event, title) in listed.iter().zip(["First", "Second"]) {
            let (resource, instance) = split_event_id(&listed_event.id.0);
            assert_eq!(resource, "/cal/one.ics");
            let read = project_instance(TWO_OVERRIDES, instance).expect("resolves");
            assert_eq!(read.id, listed_event.id);
            assert_eq!(read.title.as_deref(), Some(title));
            assert_eq!(read.start, listed_event.start);

            let patched = patch_to_ical(&read, &title_patch("Edited")).expect("splices");
            let expected_other = if title == "First" { "Second" } else { "First" };
            assert!(patched.contains("SUMMARY:Edited\r\n"));
            assert!(!patched.contains(&format!("SUMMARY:{title}")));
            assert!(patched.contains(&format!("SUMMARY:{expected_other}\r\n")));
        }
    }

    /// A bare resource id over several overrides and no master names none of
    /// them, and an instance nobody carries is absent, not the first. Reverting
    /// the `AmbiguousResource` arm restores the silent first-override answer.
    #[test]
    fn a_bare_id_over_several_overrides_and_an_unknown_instance_are_refused() {
        assert_eq!(
            project_instance(TWO_OVERRIDES, None).expect_err("ambiguous"),
            EventProjectionError::AmbiguousResource
        );
        assert_eq!(
            project_instance(TWO_OVERRIDES, Some("2099-01-01T00:00:00")).expect_err("absent"),
            EventProjectionError::NoInstance
        );
    }

    /// With a master present the bare id stays the master and a qualified id
    /// reaches the override, wherever each sits. Reverting the instance arm
    /// makes the qualified read return the master.
    #[test]
    fn a_qualified_id_reaches_the_override_beside_a_master() {
        let master = project_instance(OVERRIDE_FIRST, None).expect("master");
        assert_eq!(master.title.as_deref(), Some("Master"));
        let instance =
            project_instance(OVERRIDE_FIRST, Some("2026-06-09T12:00:00")).expect("override");
        assert_eq!(instance.title.as_deref(), Some("Override"));
        assert_eq!(instance.id.0, "/cal/one.ics#2026-06-09T12:00:00");
    }

    /// Physical lines break on `\n` alone, with one `\r` before it dropped -
    /// caldata's rule. Reverting `physical_lines` to `str::lines` plus a
    /// `\r` strip fails the first case (it drops a second `\r`).
    #[test]
    fn physical_lines_split_exactly_as_the_line_reader_does() {
        assert_eq!(physical_lines("a\r\r\nb\rc\nd"), vec!["a\r", "b\rc", "d"]);
        assert_eq!(physical_lines("a\n\n"), vec!["a", ""]);
        assert_eq!(physical_lines("a\r"), vec!["a\r"]);
        assert!(physical_lines("").is_empty());
    }

    /// A bare CR is not a line break to caldata, so a value holding one is one
    /// logical line and a preserved line ending in `\r\r\n` keeps its `\r`.
    /// Reverting `physical_lines` to `str::lines` plus a `\r` strip fails the
    /// last assertion.
    #[test]
    fn a_bare_cr_inside_a_preserved_line_survives_the_splice() {
        let body = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nX-NOTE:one\rtwo\r\r\nX-TAIL:z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        );
        let patched = patch_to_ical(&current, &title_patch("New")).expect("splices");
        assert!(patched.contains("SUMMARY:New\r\n"));
        assert!(
            patched.contains("X-NOTE:one\rtwo\r\r\nX-TAIL:z\r\n"),
            "{patched:?}"
        );
    }

    /// A bare CR inside a text value is kept by the reader, projects into the
    /// model as a carriage return, and is written back as a LINE BREAK when the
    /// field is echoed through a patch: it must not vanish (a title "one\rtwo"
    /// became "onetwo") and must not reach the wire raw, where a reader that
    /// does split on a bare CR would see a new content line.
    #[test]
    fn a_bare_cr_in_a_text_value_round_trips_as_a_break_not_a_deletion() {
        let body = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:one\rtwo\r\nDESCRIPTION:a\r\n b\rc\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            body,
        );
        assert_eq!(current.title.as_deref(), Some("one\rtwo"));
        assert_eq!(current.description.as_deref(), Some("ab\rc"));

        let echo = title_patch("one\rtwo");
        let patched = patch_to_ical(&current, &echo).expect("splices");
        assert!(
            patched.contains("SUMMARY:one\\ntwo\r\n"),
            "the CR is a break, not a deletion: {patched:?}"
        );
        assert!(
            patched.contains("DESCRIPTION:a\r\n b\rc\r\n"),
            "the untouched line keeps its CR verbatim: {patched:?}"
        );
    }

    /// A body broken only by bare CRs is one giant line to caldata: nothing
    /// projects, and a patch against such a stored body is refused rather than
    /// spliced at a guessed line. The patch case is refused by
    /// `select_block_index` finding no VEVENT (reverting nothing there passes it
    /// by design: both readers agree there is no event); the direct
    /// `splice_lines` case bites on the landing-line check, which is the only
    /// thing refusing a line number the body does not hold.
    #[test]
    fn a_bare_cr_body_is_refused_not_mis_spliced() {
        let cr_only = OVERRIDE_FIRST.replace("\r\n", "\r");
        assert_eq!(
            event_from_ical(
                "/cal/one.ics".to_string(),
                CalendarId("/cal/".to_string()),
                None,
                &cr_only,
                None
            )
            .expect_err("no VEVENT is reachable"),
            EventProjectionError::NoVevent
        );
        let mut current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            OVERRIDE_FIRST,
        );
        current.raw_ical = Some(cr_only);
        assert_eq!(
            patch_to_ical(&current, &title_patch("New")),
            Err(PatchError::NoSpliceableVevent)
        );

        assert_eq!(
            splice_lines("BEGIN:VEVENT\r\nEND:VEVENT\r\n", 99, &[], Vec::new(), &[]),
            None
        );
    }

    #[test]
    fn scalar_patch_preserves_override_vevents() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Master\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nBEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260609T120000Z\r\nSUMMARY:Override\r\nDTSTART:20260609T140000Z\r\nDTEND:20260609T150000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("Updated".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("scalar patch should preserve override VEVENTs");

        assert!(body.contains("SUMMARY:Updated"));
        assert!(body.contains("RECURRENCE-ID:20260609T120000Z"));
        assert!(body.contains("SUMMARY:Override"));
    }

    #[test]
    fn folds_long_output_lines() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: Some("A".repeat(90)),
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
            "uid-1",
        );

        assert!(body.contains("\r\n "));
        // Every physical line, including space-prefixed continuation
        // lines, stays within the RFC 5545 75-octet budget.
        assert!(body.lines().all(|line| line.len() <= 75));
        assert!(body.lines().filter(|line| line.starts_with(' ')).count() >= 1);
    }

    /// The range query's VTIMEZONE carries the viewer zone's history, not a
    /// slice around the window: a 2026 window still holds the 1970s
    /// transitions a recurring master from then would be measured on.
    #[test]
    fn the_viewer_timezone_carries_the_zones_history() {
        let zone = bifrost_types::calendar::ViewerZone::new("America/New_York").unwrap();
        let body = super::viewer_timezone_calendar(&zone, "2027-01-01T00:00:00Z".parse().unwrap());
        assert!(body.starts_with("BEGIN:VCALENDAR\r\n"));
        assert!(body.contains("TZID:America/New_York"));
        assert!(body.contains("BEGIN:DAYLIGHT"));
        assert!(body.contains("TZOFFSETFROM:-0500\r\nTZOFFSETTO:-0400"));
        assert!(body.contains("TZOFFSETFROM:-0400\r\nTZOFFSETTO:-0500"));
        let unfolded = body.replace("\r\n ", "");
        // The 1975 fall-back onset is written on the EDT clock it ended.
        assert!(unfolded.contains("19751026T020000"), "{unfolded}");
        assert!(unfolded.contains("20261101T020000"));
        assert!(!unfolded.contains("20271107T020000"));
        assert!(body.lines().all(|line| line.len() <= 75));
        let utc = super::viewer_timezone_calendar(
            &bifrost_types::calendar::ViewerZone::utc(),
            "2027-01-01T00:00:00Z".parse().unwrap(),
        );
        assert!(utc.contains("TZOFFSETTO:+0000"));
    }

    #[test]
    fn fold_counts_continuation_space_in_octet_budget() {
        // 200 'A's forces multiple continuation lines; each continuation
        // line's leading space must count toward the 75-octet limit.
        let folded = fold_ical_lines(vec![format!("SUMMARY:{}", "A".repeat(200))]);
        assert!(folded.lines().all(|line| line.len() <= 75));
        assert!(folded.lines().filter(|line| line.starts_with(' ')).count() >= 2);
    }

    #[test]
    fn non_ascii_datetime_value_does_not_panic_in_projection() {
        let body = format!(
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:{}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
            "\u{20ac}".repeat(5)
        );
        let event = event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
            None,
        )
        .expect("non-ASCII property value remains a per-resource value");

        assert_eq!(event.start.value(), "\u{20ac}".repeat(5));
    }

    #[test]
    fn duration_based_end_is_projected() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDURATION:PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.start.value(), "2026-06-02T12:00:00Z");
        assert_eq!(event.end.expect("end").value(), "2026-06-02T13:00:00Z");
    }

    #[test]
    fn end_patch_replaces_duration_instead_of_emitting_both() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDURATION:PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                end: Some(EventTime::from_observed(
                    "2026-06-02T14:00:00Z".to_string(),
                    None,
                )),
                ..EventPatch::default()
            },
        )
        .expect("end patch should serialize");

        assert!(body.contains("DTEND:20260602T140000Z"));
        assert!(!body.contains("DURATION:"));
    }

    #[test]
    fn scalar_patch_preserves_same_named_valarm_properties() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDESCRIPTION:Event\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT15M\r\nDESCRIPTION:Ring\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                description: Some(Some("Updated".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("description patch should serialize");

        assert!(body.contains("DESCRIPTION:Updated\r\nBEGIN:VALARM"));
        assert!(body.contains("DESCRIPTION:Ring\r\nEND:VALARM"));
        assert!(!body.contains("DESCRIPTION:Event"));
    }

    #[test]
    fn resource_without_vevent_is_rejected() {
        let result = event_from_ical(
            "/cal/todo.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTODO\r\nUID:t1\r\nEND:VTODO\r\nEND:VCALENDAR\r\n",
            None,
        );

        assert_eq!(
            result.expect_err("VTODO-only resource is not an event"),
            EventProjectionError::NoVevent
        );
    }

    #[test]
    fn unspliceable_body_fails_instead_of_writing_back_unchanged() {
        // A truncated VEVENT reaches neither splice point (the first nested
        // component boundary, or END:VEVENT). Returning the body verbatim
        // would PUT the pre-patch resource back and report success, with the
        // patched properties silently gone.
        let mut current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        current.raw_ical =
            Some("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\n".to_string());

        let result = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        );

        assert_eq!(result, Err(PatchError::NoSpliceableVevent));
    }

    /// The writer reads a property name exactly as caldata does, untrimmed.
    /// `SUMMARY :Odd` is a property named `SUMMARY ` to caldata, so the
    /// projection never read it as the title and a title patch must not touch
    /// it. The writer used to trim names and deleted it along with the real
    /// `SUMMARY`, destroying a line the model never held.
    #[test]
    fn a_title_patch_leaves_a_property_caldata_does_not_call_summary() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Real\r\nSUMMARY :Odd\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(current.title.as_deref(), Some("Real"));

        let body = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("patch");

        assert!(!body.contains("SUMMARY:Real"), "{body}");
        assert!(body.contains("SUMMARY :Odd\r\n"), "{body}");
        assert!(body.contains("SUMMARY:New\r\n"), "{body}");
    }

    /// An override is a VEVENT with a TOP-LEVEL `RECURRENCE-ID`, as the
    /// projection reads it; one inside a VALARM belongs to the alarm. The
    /// writer used to count any `RECURRENCE-ID` between `BEGIN:VEVENT` and
    /// `END:VEVENT` and refused this recurrence patch on a resource with no
    /// override at all.
    #[test]
    fn a_recurrence_id_inside_an_alarm_is_not_an_override() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nRRULE:FREQ=WEEKLY\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT15M\r\nRECURRENCE-ID:20260609T120000Z\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
                    rdate: Vec::new(),
                    exdate: Vec::new(),
                    recurrence_id: None,
                    incomplete: false,
                })),
                ..EventPatch::default()
            },
        )
        .expect("no top-level RECURRENCE-ID, so no override");

        assert!(body.contains("RRULE:FREQ=DAILY;COUNT=2\r\n"), "{body}");
        assert!(!body.contains("FREQ=WEEKLY"), "{body}");
        assert!(
            body.contains("RECURRENCE-ID:20260609T120000Z\r\nEND:VALARM"),
            "the alarm's own lines are untouched: {body}"
        );
    }

    /// An event with no source body is refused, not rebuilt from the model.
    /// Against the old fallback this returned `Ok` with a from-scratch
    /// resource - here one that has lost the unmodeled `X-KEEP` property the
    /// server holds, which is exactly the silent loss the refusal prevents.
    #[test]
    fn an_event_without_its_source_body_is_refused_rather_than_rebuilt() {
        let mut current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMMARY:Old\r\nX-KEEP:yes\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        current.raw_ical = None;

        let result = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        );

        assert_eq!(result, Err(PatchError::MissingSourceBody));
    }

    /// A fold may fall anywhere in a line (RFC 5545 s3.1), inside the
    /// `END:VEVENT` delimiter and inside a property name included. The
    /// projection reads the unfolded line; the splice used to read only the
    /// first physical one, so against the old code this body projected and
    /// then failed with no splice point, and a folded `SUMMARY` would have
    /// escaped replacement and been written beside the new one.
    #[test]
    fn a_folded_delimiter_or_property_name_still_splices() {
        let raw = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nSUMM\r\n ARY:Old\r\nX-KEEP:yes\r\nEND:VEV\r\n ENT\r\nEND:VCALENDAR\r\n";
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            raw,
        );
        assert_eq!(
            current.title.as_deref(),
            Some("Old"),
            "the projection unfolds"
        );

        let body = patch_to_ical(
            &current,
            &EventPatch {
                title: Some(Some("New".to_string())),
                ..EventPatch::default()
            },
        )
        .expect("a legal folded body offers a splice point");

        assert!(body.contains("SUMMARY:New\r\n"), "{body}");
        assert!(
            !body.contains("ARY:Old"),
            "the folded SUMMARY is replaced: {body}"
        );
        assert!(
            body.contains("X-KEEP:yes\r\nSUMMARY:New\r\nEND:VEV\r\n ENT\r\n"),
            "preserved lines, including the folded delimiter, stay verbatim: {body}"
        );
    }

    #[test]
    fn bulk_projection_skips_a_resource_without_vevent() {
        // The listing lanes must not fabricate an empty event for a VTODO
        // sharing the collection: `EventRange::admits` admits an event
        // with an empty start, so the phantom would reach the consumer and
        // then fail to open, `event_get` having rejected the same body.
        let events = events_from_ical(
            "/cal/todo.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VTODO\r\nUID:t1\r\nEND:VTODO\r\nEND:VCALENDAR\r\n",
        )
        .expect("a VEVENT-less resource is not a projection failure");

        assert!(events.is_empty());
    }

    #[test]
    fn parameter_values_use_rfc6868_caret_encoding() {
        assert_eq!(escape_param("Ada \"Ace\" ^ Team"), "Ada ^'Ace^' ^^ Team");
        assert_eq!(escape_param("one\r\ntwo"), "one^ntwo");
    }

    #[test]
    fn literal_caret_sequences_survive_parameter_round_trip() {
        let name = "Ada ^n ^' ^^";
        let attendee = attendee_to_line(&EventAttendee {
            address: CalendarAddress::Email("ada@example.test".to_string()),
            name: Some(name.to_string()),
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        })
        .expect("writable attendee");
        let tzid = "Site^n";
        let encoded_tzid = escape_param(tzid);
        let data = format!(
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:{tzid}\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0300\r\nTZOFFSETTO:+0300\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART;TZID={encoded_tzid}:20260601T090000\r\n{attendee}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
        );
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &data,
        );

        assert_eq!(
            event.start.resolved_instant(),
            Some("2026-06-01T06:00:00Z".parse().unwrap())
        );
        assert_eq!(event.attendees[0].name.as_deref(), Some(name));
        let mut events = [event];
        restore_resource_local_labels(&mut events);
        assert_eq!(events[0].start.timezone(), Some(tzid));
    }

    #[test]
    fn caret_encoded_parameter_round_trips_through_projection() {
        // Writing carets a reader keeps verbatim would surface `^'` as part
        // of an attendee's display name.
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nATTENDEE;CN=Ada ^'Ace^' Lovelace:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(
            event.attendees[0].name.as_deref(),
            Some("Ada \"Ace\" Lovelace")
        );
    }

    #[test]
    fn attendee_cn_with_a_literal_backslash_round_trips() {
        let name = "Doe\\n John";
        let line = attendee_to_line(&EventAttendee {
            address: CalendarAddress::Email("doe@example.test".to_string()),
            name: Some(name.to_string()),
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        })
        .expect("writable attendee");
        let data = format!(
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n{line}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
        );

        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &data,
        );

        // RFC 6868 defines no backslash escape, so the wire form is the
        // literal character. Doubling it would be invented syntax that only
        // this crate could read back.
        assert!(line.contains("CN=Doe\\n John"));
        assert_eq!(event.attendees[0].name.as_deref(), Some(name));
    }

    #[test]
    fn tzid_with_a_literal_backslash_round_trips() {
        let tzid = "Custom\\Zone";
        let line = format!("DTSTART;TZID={}:20260602T120000", super::escape_param(tzid));
        let data = format!(
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\n{line}\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
        );

        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &data,
        );

        assert!(line.contains("TZID=Custom\\Zone:"));
        assert_eq!(event.start.timezone(), Some(tzid));
    }

    #[test]
    fn attendee_cn_accepts_exchange_style_text_escapes_on_read() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nATTENDEE;CN=Doe\\, John:mailto:doe@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.attendees[0].name.as_deref(), Some("Doe, John"));
    }

    #[test]
    fn unescape_text_handles_adjacent_backslashes_in_a_single_pass() {
        // Raw `\\n` is an escaped backslash followed by a literal n, not a
        // newline; an ordering-dependent replace-chain corrupts it.
        assert_eq!(unescape_text("a\\\\nb"), "a\\nb");
        assert_eq!(unescape_text("line\\nbreak"), "line\nbreak");
        assert_eq!(unescape_text("big\\Nbreak"), "big\nbreak");
        assert_eq!(unescape_text("semi\\;comma\\,"), "semi;comma,");
        // Unknown escapes and a trailing backslash pass through verbatim.
        assert_eq!(unescape_text("odd\\x"), "odd\\x");
        assert_eq!(unescape_text("tail\\"), "tail\\");
    }

    #[test]
    fn escape_then_unescape_round_trips_text() {
        let original = "a,b;c\\d\nnewline";
        assert_eq!(unescape_text(&escape_text(original)), original);
    }

    #[test]
    fn ignores_non_mailto_attendees() {
        let event = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nATTENDEE;CN=Room:/principals/rooms/one\r\nATTENDEE;CN=Ada:mailto:ada@example.test\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );

        assert_eq!(event.attendees.len(), 1);
        assert_eq!(event.attendees[0].address.email(), Some("ada@example.test"));
    }

    #[test]
    fn escapes_text_and_params_without_raw_line_breaks() {
        let body = create_to_ical(
            &EventCreate {
                calendar_id: CalendarId("/cal/".to_string()),
                title: Some("Plan\r\nNext".to_string()),
                description: None,
                location: None,
                start: EventTime::from_observed(
                    "2026-06-02T12:00:00Z".to_string(),
                    Some("Europe/Oslo:Main".to_string()),
                ),
                end: EventTime::from_observed(
                    "2026-06-02T13:00:00Z".to_string(),
                    Some("Europe/Oslo:Main".to_string()),
                ),
                status: EventStatus::Confirmed,
                availability: EventAvailability::Busy,
                visibility: EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: EventRecurrence::default(),
            },
            "uid-1",
        );

        assert!(body.contains("SUMMARY:Plan\\nNext"));
        assert!(body.contains("DTSTART;TZID=\"Europe/Oslo:Main\":"));
    }

    fn writable_create() -> EventCreate {
        EventCreate {
            calendar_id: CalendarId("/cal/".to_string()),
            title: Some("Plan".to_string()),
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
        }
    }

    const INJECTION: &str = "FREQ=DAILY\r\nATTENDEE:mailto:evil@example.test";

    fn attendee(email: &str, name: Option<&str>) -> EventAttendee {
        EventAttendee {
            address: CalendarAddress::Email(email.to_string()),
            name: name.map(ToString::to_string),
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        }
    }

    fn refusal(event: &EventCreate) -> WriteError {
        super::create_to_ical(event, "uid-1").expect_err("the writer must refuse this value")
    }

    /// A value type with no escape form (RECUR, DATE-TIME, CAL-ADDRESS) that
    /// holds a line break is refused and named, on the create path, instead of
    /// injecting a content line. Reverting `plain_value` to a pass-through
    /// writes the ATTENDEE line these values smuggle in.
    #[test]
    fn create_refuses_line_breaks_in_unescapable_values() {
        let mut event = writable_create();
        event.recurrence.rrule = Some(INJECTION.to_string());
        assert_eq!(refusal(&event).field, "recurrence rrule");

        // RDATE, EXDATE and RECURRENCE-ID are typed keys, which hold no text
        // to smuggle a line break in.

        let mut event = writable_create();
        event.attendees = vec![attendee("a@example.test\r\nX-EVIL:1", None)];
        assert_eq!(refusal(&event).field, "attendee address");

        let mut event = writable_create();
        event.attendees = vec![EventAttendee {
            address: CalendarAddress::Uri("urn:uuid:a\r\nX-EVIL:1".to_string()),
            ..attendee("unused@example.test", None)
        }];
        assert_eq!(refusal(&event).field, "attendee address");

        let mut event = writable_create();
        event.organizer = Some(EventOrganizer {
            address: CalendarAddress::Email("o@example.test\nX-EVIL:1".to_string()),
            name: None,
        });
        assert_eq!(refusal(&event).field, "organizer address");

        let mut event = writable_create();
        event.start = EventTime::from_observed(
            "2026-06-02T12:00:00Z\r\nX-EVIL:1".to_string(),
            event.start.timezone().map(str::to_owned),
        );
        assert_eq!(refusal(&event).field, "start");

        let mut event = writable_create();
        event.end = EventTime::from_observed(
            "2026-06-02T13:00:00Z\nX-EVIL:1".to_string(),
            event.end.timezone().map(str::to_owned),
        );
        assert_eq!(refusal(&event).field, "end");
    }

    /// Parameter values are encoded, not refused, for the characters RFC 6868
    /// can carry (DQUOTE, CR, LF), so the line stays ONE line and round-trips;
    /// a control character it cannot carry is refused and named.
    #[test]
    fn create_encodes_parameter_values_and_refuses_unencodable_ones() {
        let mut event = writable_create();
        event.attendees = vec![attendee(
            "a@example.test",
            Some("Ada \"The\" Countess\r\nX-EVIL:1"),
        )];
        event.start = event
            .start
            .clone()
            .with_timezone(Some("Europe/Oslo".to_string()));
        let body = super::create_to_ical(&event, "uid-1").expect("encodable parameters");
        assert!(!body.contains("\r\nX-EVIL"), "{body}");
        let projected = event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
            None,
        )
        .expect("the written body reads back");
        assert_eq!(
            projected.attendees[0].name.as_deref(),
            Some("Ada \"The\" Countess\nX-EVIL:1"),
            "the encoded name decodes to the value the caller gave"
        );

        let mut event = writable_create();
        event.attendees = vec![attendee("a@example.test", Some("Ada\u{0}Lovelace"))];
        assert_eq!(refusal(&event).field, "attendee name");

        let mut event = writable_create();
        event.organizer = Some(EventOrganizer {
            address: CalendarAddress::Email("o@example.test".to_string()),
            name: Some("Own\u{7f}er".to_string()),
        });
        assert_eq!(refusal(&event).field, "organizer name");

        let mut event = writable_create();
        event.start = event
            .start
            .clone()
            .with_timezone(Some("Europe/\u{1}Oslo".to_string()));
        assert_eq!(refusal(&event).field, "start timezone");
    }

    fn patch_target() -> CalendarEvent {
        parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDTEND:20260602T130000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        )
    }

    /// A non-mailto CAL-ADDRESS projects as a URI attendee, survives an edit
    /// of the other attendees, is removable, and a value that is no
    /// scheduling address at all keeps its line through an attendee edit.
    #[test]
    fn uri_attendees_project_and_survive_attendee_edits() {
        let current = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\n\
             DTEND:20260602T130000Z\r\nORGANIZER;CN=Boss:urn:uuid:boss\r\n\
             ATTENDEE;CN=Ada;PARTSTAT=ACCEPTED:mailto:ada@example.test\r\n\
             ATTENDEE;CN=Room;PARTSTAT=TENTATIVE:urn:uuid:room-1\r\n\
             ATTENDEE;CN=Odd:not a uri\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(
            current.organizer.as_ref().map(|o| o.address.clone()),
            Some(CalendarAddress::Uri("urn:uuid:boss".to_string()))
        );
        let addresses = current
            .attendees
            .iter()
            .map(|attendee| attendee.address.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            addresses,
            [
                CalendarAddress::Email("ada@example.test".to_string()),
                CalendarAddress::Uri("urn:uuid:room-1".to_string()),
            ]
        );
        assert_eq!(current.attendees[1].status, RsvpStatus::Tentative);

        let mut attendees = current.attendees.clone();
        attendees[0].name = Some("Ada L".to_string());
        let body = patch_to_ical(
            &current,
            &EventPatch {
                attendees: Some(attendees),
                ..EventPatch::default()
            },
        )
        .expect("an edit keeping the URI attendee writes");
        assert!(body.contains("CN=Ada L"), "{body}");
        assert!(
            body.contains("ATTENDEE;CN=Room;PARTSTAT=TENTATIVE:urn:uuid:room-1"),
            "{body}"
        );
        assert!(body.contains("ATTENDEE;CN=Odd:not a uri"), "{body}");

        let body = patch_to_ical(
            &current,
            &EventPatch {
                attendees: Some(vec![current.attendees[0].clone()]),
                ..EventPatch::default()
            },
        )
        .expect("removing the URI attendee writes");
        assert!(!body.contains("urn:uuid:room-1"), "{body}");
        assert!(body.contains("ATTENDEE;CN=Odd:not a uri"), "{body}");
    }

    /// The patch splice writes through the same emitters, so the same values
    /// are refused there, as `PatchError::Write`.
    #[test]
    fn patch_refuses_line_breaks_in_unescapable_values() {
        let current = patch_target();
        let recurrence = EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some(INJECTION.to_string()),
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        };
        let Err(PatchError::Write(error)) = patch_to_ical(&current, &recurrence) else {
            panic!("an injected RRULE must be refused");
        };
        assert_eq!(error.field, "recurrence rrule");

        let attendees = EventPatch {
            attendees: Some(vec![attendee("a@example.test\r\nX-EVIL:1", None)]),
            ..EventPatch::default()
        };
        let Err(PatchError::Write(error)) = patch_to_ical(&current, &attendees) else {
            panic!("an injected attendee address must be refused");
        };
        assert_eq!(error.field, "attendee address");

        let start = EventPatch {
            start: Some(EventTime::from_observed(
                "2026-06-02T12:00:00Z\nX-EVIL:1".to_string(),
                None,
            )),
            ..EventPatch::default()
        };
        let Err(PatchError::Write(error)) = patch_to_ical(&current, &start) else {
            panic!("an injected start must be refused");
        };
        assert_eq!(error.field, "start");
    }

    /// TEXT excludes control characters other than tab (RFC 5545 s3.3.11), and
    /// they have no escape form: refused and named, on create and on a patch,
    /// never stripped. CR and LF stay escaped as the `\n` line break, tab is
    /// legal. Reverting `text_value` to a plain `escape_text` writes the NUL.
    #[test]
    fn text_values_refuse_control_characters_and_still_escape_line_breaks() {
        let mut event = writable_create();
        event.title = Some("Sta\u{0}nd-up".to_string());
        assert_eq!(refusal(&event).field, "title");

        let mut event = writable_create();
        event.description = Some("bell\u{7}".to_string());
        assert_eq!(refusal(&event).field, "description");

        let mut event = writable_create();
        event.location = Some("Room\u{7f}1".to_string());
        assert_eq!(refusal(&event).field, "location");

        let error = super::create_to_ical(&writable_create(), "uid\u{1b}1")
            .expect_err("a control character in the uid is refused");
        assert_eq!(error.field, "uid");

        let current = patch_target();
        for (patch, field) in [
            (
                EventPatch {
                    title: Some(Some("a\u{0}b".to_string())),
                    ..EventPatch::default()
                },
                "title",
            ),
            (
                EventPatch {
                    description: Some(Some("a\u{8}b".to_string())),
                    ..EventPatch::default()
                },
                "description",
            ),
            (
                EventPatch {
                    location: Some(Some("a\u{c}b".to_string())),
                    ..EventPatch::default()
                },
                "location",
            ),
        ] {
            let Err(PatchError::Write(error)) = patch_to_ical(&current, &patch) else {
                panic!("a control character in {field} must be refused");
            };
            assert_eq!(error.field, field);
        }

        let mut event = writable_create();
        event.title = Some("one\r\ntwo\tthree\rfour\nfive".to_string());
        let body = super::create_to_ical(&event, "uid-1").expect("line breaks and tab are TEXT");
        assert!(
            body.contains("SUMMARY:one\\ntwo\tthree\\nfour\\nfive\r\n"),
            "{body}"
        );
    }

    /// An empty start is never written: `DTSTART:` is invalid and no reading of
    /// "no start" is honest. Refused on create and on a patch that carries it.
    #[test]
    fn an_empty_start_is_refused_on_create_and_patch() {
        let mut event = writable_create();
        event.start = EventTime::from_observed(String::new(), None);
        let error = refusal(&event);
        assert_eq!((error.field, error.reason), ("start", "is empty"));

        let patch = EventPatch {
            start: Some(EventTime::from_observed(String::new(), None)),
            ..EventPatch::default()
        };
        let Err(PatchError::Write(error)) = patch_to_ical(&patch_target(), &patch) else {
            panic!("an echoed empty start must be refused");
        };
        assert_eq!(error.field, "start");
    }

    /// An empty end means "no end stated", which iCalendar allows (neither
    /// DTEND nor DURATION): create omits the line, and the stored event reads
    /// back with no end.
    #[test]
    fn an_empty_end_on_create_writes_no_dtend() {
        let mut event = writable_create();
        event.end = EventTime::from_observed(String::new(), Some("Europe/Oslo".to_string()));
        let body = super::create_to_ical(&event, "uid-1").expect("an empty end is writable");
        assert!(!body.contains("DTEND"), "{body}");
        assert!(
            !body.contains("TZID:Europe/Oslo"),
            "no zone for no end: {body}"
        );
        let projected = event_from_ical(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            &body,
            None,
        )
        .expect("reads back");
        assert_eq!(projected.end, None);
        assert_eq!(projected.start.value(), "2026-06-02T12:00:00Z");
    }

    /// An empty end on a patch leaves the stored DTEND, and a stored DURATION
    /// the projection could not resolve, untouched: the empty value says "no
    /// end stated", and a patch must not delete what the projection could not
    /// read.
    #[test]
    fn an_empty_end_on_a_patch_leaves_the_stored_end_untouched() {
        let empty_end = EventPatch {
            title: Some(Some("Renamed".to_string())),
            end: Some(EventTime::from_observed(String::new(), None)),
            ..EventPatch::default()
        };
        let body = patch_to_ical(&patch_target(), &empty_end).expect("splices");
        assert!(body.contains("DTEND:20260602T130000Z\r\n"), "{body}");
        assert!(body.contains("SUMMARY:Renamed"), "{body}");

        let with_duration = parse_event(
            "/cal/one.ics".to_string(),
            CalendarId("/cal/".to_string()),
            None,
            "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260602T120000Z\r\nDURATION:garbage\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
        );
        assert_eq!(with_duration.end, None, "the duration did not resolve");
        let body = patch_to_ical(&with_duration, &empty_end).expect("splices");
        assert!(body.contains("DURATION:garbage\r\n"), "{body}");
        assert!(!body.contains("DTEND"), "{body}");
    }

    /// An empty TZID projects from `TZID=` and is no zone; writing it back
    /// would emit the invalid `;TZID=:`.
    #[test]
    fn an_empty_timezone_writes_no_tzid_parameter() {
        let mut event = writable_create();
        event.start = event.start.clone().with_timezone(Some(String::new()));
        let body = super::create_to_ical(&event, "uid-1").expect("writable");
        assert!(body.contains("DTSTART:20260602T120000Z\r\n"), "{body}");
    }

    /// `split_event_id` splits at the first `#`, so a percent-encoded `%23` in
    /// the resource (what a conforming server sends for a literal one) stays in
    /// the resource half, and the id a listing mints for an override splits back
    /// into the parts it was built from.
    #[test]
    fn split_event_id_keeps_an_encoded_hash_in_the_resource() {
        assert_eq!(
            split_event_id("https://h/cal/a%23b.ics"),
            ("https://h/cal/a%23b.ics", None)
        );
        let minted = event_id_for("https://h/cal/a%23b.ics", Some(key("2026-06-09T12:00:00")));
        assert_eq!(
            split_event_id(&minted.0),
            ("https://h/cal/a%23b.ics", Some("2026-06-09T12:00:00"))
        );
        // A `#` inside the instance half stays whole in it.
        assert_eq!(
            split_event_id("https://h/cal/a.ics#2026#odd"),
            ("https://h/cal/a.ics", Some("2026#odd"))
        );
    }
    #[test]
    fn recurrence_writer_uses_shared_validity() {
        let recurrence = EventRecurrence {
            rrule: Some("FREQ=DAILY;COUNT=0".into()),
            ..Default::default()
        };
        let start = EventTime::parse("2026-06-02T09:00:00Z", None).unwrap();
        let error = push_recurrence(&mut Vec::new(), &recurrence, &start).unwrap_err();
        assert_eq!(error.field, "recurrence rrule");
        let recurrence = EventRecurrence {
            rrule: Some("FREQ=DAILY;BYHOUR=9".into()),
            ..Default::default()
        };
        let mut lines = Vec::new();
        push_recurrence(&mut lines, &recurrence, &start).unwrap();
        assert_eq!(lines, ["RRULE:FREQ=DAILY;BYHOUR=9"]);
    }
}
