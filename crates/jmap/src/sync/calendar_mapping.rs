//! JSCalendar (RFC 8984) <-> shared calendar types.
//!
//! Every mapping decision in this file was derived STATICALLY, from the RFCs
//! and the crate's own types. No conforming server was ever asked, because
//! the project's testing rules keep live endpoints out of this workspace, so
//! "a conforming server accepts this shape" is a reading of the spec rather
//! than an observation. Treat the mappings accordingly: an in-process round
//! trip through these functions proves self-consistency, not interop. The
//! all-day `DATE` handling is the standing example of the class a self-round
//! trip cannot catch - it encoded and decoded symmetrically while being
//! wrong on the wire. When one of these mappings is disputed, the evidence
//! that settles it is a real server's response, and that evidence has to be
//! gathered downstream.

use super::error::invalid_argument as malformed_time;
use crate::calendar::{Calendar as JmapCalendar, CalendarId as JmapCalendarId, CalendarRights};
use crate::calendar_event::value::{Duration as CalendarDuration, InboundDuration, LocalDateTime};
use crate::calendar_event::{
    CalendarEvent as JmapCalendarEvent, CalendarEventCreate, CalendarEventId, CalendarEventPatch,
};
use crate::core::SetCreate;
use bifrost_types::calendar::recurrence_dates;
use bifrost_types::calendar::{
    OccurrenceKey, RecurrenceDate, RecurrenceEndKind, RecurrenceUntil, SeriesClock,
};
use bifrost_types::{
    AccountError, AccountOperation, AttendeeRole, Calendar, CalendarAddress, CalendarEvent,
    CalendarId, CalendarProvenance, EventAttendee, EventAvailability, EventCreate, EventId,
    EventOrganizer, EventPatch, EventRecurrence, EventReminder, EventStatus, EventTime,
    EventTimeKind, EventVisibility, ProtocolKind, ReminderRelativeTo, ReminderTrigger, RsvpStatus,
};
use jiff::tz::{Offset, TimeZone};
use jiff::{Span, Timestamp, civil};
use serde_json::{Map, Value, json};

/// A calendar without a usable id fails the listing it came from
/// (`pim_route::union`): an empty id would route to the user's own account
/// whatever account listed it, and silently dropping the row would read to
/// the consumer as a deleted calendar.
pub(super) fn calendar_from_jmap(calendar: JmapCalendar) -> crate::Result<Calendar> {
    let native = calendar
        .id()
        .cloned()
        .map(JmapCalendarId::into_string)
        .filter(|id| !id.is_empty())
        .ok_or(crate::Error::MissingResponseField("Calendar id"))?;
    let can_write = rights_can_write_events(calendar.my_rights());
    Ok(Calendar {
        id: CalendarId(native.clone()),
        native_id: native.clone(),
        name: calendar.name().unwrap_or("Calendar").to_string(),
        color: calendar.color().map(ToString::to_string),
        provenance: CalendarProvenance {
            provider: ProtocolKind::Jmap,
            native,
            calendar_native: None,
        },
        is_default: calendar.is_default().unwrap_or(false),
        can_create_events: can_write,
        can_update_events: can_write,
        can_delete_events: can_write,
    })
}

/// One JMAP object projected whole: the master event plus one event per
/// patched occurrence (an RFC 8984 `recurrenceOverrides` entry that edits the
/// occurrence rather than only excluding or adding it).
///
/// The projection is all-or-nothing. A master handed back without one of its
/// exceptions would, once expanded, put the original occurrence back at the
/// slot the exception moved it from or retitled: an Outlook user would see a
/// meeting that is not happening. So an exception that cannot be projected
/// fails the series, never just itself.
#[derive(Debug)]
pub(super) struct Series {
    pub(super) master: CalendarEvent,
    pub(super) instances: Vec<CalendarEvent>,
}

impl Series {
    pub(super) fn into_events(self) -> impl Iterator<Item = CalendarEvent> {
        std::iter::once(self.master).chain(self.instances)
    }

    pub(super) fn events_mut(&mut self) -> impl Iterator<Item = &mut CalendarEvent> {
        std::iter::once(&mut self.master).chain(self.instances.iter_mut())
    }
}

/// The consumer id of a patched occurrence: the master's native id, `#`, and
/// the override key (the occurrence's original `LocalDateTime` in the series
/// zone). The same shape bifrost-caldav mints for an override VEVENT. A JMAP
/// `Id` is limited to `A-Za-z0-9_-` (RFC 8620 s1.2), so the first `#` always
/// separates the two halves.
pub(super) fn occurrence_event_id(native: &str, key: &str) -> String {
    format!("{native}#{key}")
}

/// Split a native event id into the master's wire id and, for a patched
/// occurrence, its override key.
pub(super) fn split_occurrence_id(id: &str) -> (&str, Option<&str>) {
    match id.split_once('#') {
        Some((native, key)) => (native, Some(key)),
        None => (id, None),
    }
}

/// The master of a JMAP object, its patched occurrences validated with it
/// (see [`Series`]). The single-event read of a bare id: series details, not
/// an expansion; the occurrences are listed by the range and search lanes.
pub(super) fn event_from_jmap(
    event: JmapCalendarEvent,
    operation: AccountOperation,
) -> Result<CalendarEvent, AccountError> {
    series_from_jmap(event, operation).map(|series| series.master)
}

pub(super) fn series_from_jmap(
    event: JmapCalendarEvent,
    operation: AccountOperation,
) -> Result<Series, AccountError> {
    let ClassifiedOverrides {
        rdate,
        exdate,
        patched,
        incomplete,
    } = classify_overrides(&event).map_err(|message| unsupported(operation, message))?;
    let instances = patched
        .iter()
        .map(|(key, patch)| occurrence_from_patch(&event, key, patch, operation))
        .collect::<Result<Vec<_>, _>>()?;
    let mut master = master_from_jmap(event, rdate, exdate, operation)?;
    master.recurrence.incomplete |= incomplete;
    // An edited occurrence's key aliasing an added or excluded one (a gap
    // time and the time after the gap) is the same collision the master's own
    // lists are checked for.
    if !master.recurrence.incomplete
        && let Some(zone) = master.start.timezone().filter(|zone| !zone.is_empty())
    {
        let clock = SeriesClock::named(zone, known_zone(Some(zone)));
        let keys = recurrence_dates::rdate_keys(&master.recurrence.rdate)
            .chain(master.recurrence.exdate.iter().copied())
            .chain(
                instances
                    .iter()
                    .filter_map(|instance| instance.recurrence.recurrence_id),
            )
            .collect::<Vec<_>>();
        master.recurrence.incomplete = recurrence_dates::aliased_keys(&clock, &keys);
    }
    Ok(Series { master, instances })
}

/// The patched occurrence `key` of `event`, standing on its own: a malformed
/// sibling does not stop it. `None` when the object holds no patched
/// occurrence under that key (never one, or since excluded or reverted).
pub(super) fn occurrence_from_jmap(
    event: &JmapCalendarEvent,
    key: &str,
    operation: AccountOperation,
) -> Result<Option<CalendarEvent>, AccountError> {
    let refuse = |message| unsupported(operation, message);
    let Some(entry) = raw_overrides(event)
        .map_err(refuse)?
        .and_then(|map| map.get(key))
    else {
        return Ok(None);
    };
    match classify_override(entry).map_err(refuse)? {
        OverrideEntry::Patched(patch) => {
            occurrence_from_patch(event, key, patch, operation).map(Some)
        }
        OverrideEntry::Excluded | OverrideEntry::Added => Ok(None),
    }
}

/// The `recurrenceOverrides` map. Absent and `null` are both "no
/// overrides" (JMAP `null` is the property's default); any other non-object
/// is malformed and refused, rather than read as "no overrides" and losing
/// every exception the server holds.
pub(super) fn raw_overrides(
    event: &JmapCalendarEvent,
) -> Result<Option<&Map<String, Value>>, &'static str> {
    match event.property("recurrenceOverrides") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(_) => Err("JMAP recurrenceOverrides is not an object"),
    }
}

/// Whether the stored series holds any patched occurrence, or override data
/// this mapper cannot classify (which must be presumed to hold one).
pub(super) fn holds_patched_occurrences(event: &JmapCalendarEvent) -> bool {
    match raw_overrides(event) {
        Err(_) => true,
        Ok(None) => false,
        Ok(Some(map)) => map.values().any(|entry| {
            !matches!(
                classify_override(entry),
                Ok(OverrideEntry::Excluded | OverrideEntry::Added)
            )
        }),
    }
}

// JSCalendarbis-10 section 4.3.4 and JMAP Calendars draft-26. Keep the
// RFC 8984 exclusions too for the legacy wire properties we still read.
const IGNORED_OVERRIDE_PROPERTIES: &[&str] = &[
    "@type",
    "excludedRecurrenceRules",
    "method",
    "organizerCalendarAddress",
    "privacy",
    "prodId",
    "recurrenceId",
    "recurrenceIdTimeZone",
    "recurrenceOverrides",
    "recurrenceRule",
    "recurrenceRules",
    "relatedTo",
    "replyTo",
    "sentBy",
    "timeZones",
    "uid",
    "id",
    "calendarIds",
    "baseEventId",
    "isDraft",
    "isOrigin",
    "utcStart",
    "utcEnd",
    "mayInviteSelf",
    "mayInviteOthers",
    "hideAttendees",
];

/// Series-level properties an occurrence never inherits from its master.
const SERIES_ONLY_PROPERTIES: &[&str] = &[
    "recurrenceRule",
    "recurrenceRules",
    "excludedRecurrenceRules",
    "recurrenceOverrides",
    "excludedDates",
    "recurrenceId",
    "recurrenceIdTimeZone",
];

pub(super) fn ignored_override_pointer(pointer: &str) -> bool {
    let mut tokens = pointer.split('/').map(decode_pointer_token);
    let Some(Ok(first)) = tokens.next() else {
        return false;
    };
    // Match whole decoded tokens, including escaped participant IDs, so
    // Outlook users see the same scheduling address the server uses.
    IGNORED_OVERRIDE_PROPERTIES.contains(&first.as_str())
        || (first == "participants"
            && tokens.next().is_some_and(|id| id.is_ok())
            && matches!(tokens.next(), Some(Ok(property)) if property == "calendarAddress"))
}

enum OverrideEntry<'a> {
    Excluded,
    Added,
    Patched(&'a Map<String, Value>),
}

fn classify_override(entry: &Value) -> Result<OverrideEntry<'_>, &'static str> {
    let Some(object) = entry.as_object() else {
        return Err("JMAP recurrenceOverrides entry is not an object");
    };
    let excluded = match object.get("excluded") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(excluded)) => *excluded,
        Some(_) => return Err("JMAP recurrenceOverrides excluded is not a boolean"),
    };
    let effective = object
        .keys()
        .any(|key| key != "excluded" && !ignored_override_pointer(key));
    match (excluded, effective) {
        // RFC 8984 s4.3.5: an exclusion patches nothing else. Letting the
        // exclusion win would hide an occurrence on malformed data.
        (true, true) => Err("a JMAP recurrence override both excludes and edits its occurrence"),
        (true, false) => Ok(OverrideEntry::Excluded),
        (false, false) => Ok(OverrideEntry::Added),
        (false, true) => Ok(OverrideEntry::Patched(object)),
    }
}

/// `recurrenceOverrides` sorted by what it means for the shared model: an
/// exclusion is an EXDATE, an override with no effective edit adds an
/// unmodified occurrence (RDATE), and an override that edits its occurrence
/// is a patched occurrence projected as an event of its own.
pub(super) struct ClassifiedOverrides<'a> {
    pub(super) rdate: Vec<RecurrenceDate>,
    pub(super) exdate: Vec<OccurrenceKey>,
    pub(super) patched: Vec<(String, &'a Map<String, Value>)>,
    /// A key that is no LocalDateTime was dropped.
    pub(super) incomplete: bool,
}

pub(super) fn classify_overrides(
    event: &JmapCalendarEvent,
) -> Result<ClassifiedOverrides<'_>, &'static str> {
    let is_all_day = event.show_without_time().unwrap_or(false);
    let mut out = ClassifiedOverrides {
        rdate: Vec::new(),
        exdate: Vec::new(),
        patched: Vec::new(),
        incomplete: false,
    };
    for (key, entry) in raw_overrides(event)?.into_iter().flatten() {
        let entry = classify_override(entry)?;
        if let OverrideEntry::Patched(patch) = entry {
            out.patched.push((key.clone(), patch));
            continue;
        }
        let Some(shared) = shared_key(key, is_all_day) else {
            tracing::warn!(
                key,
                "JMAP recurrenceOverrides key is not a LocalDateTime; it is dropped"
            );
            out.incomplete = true;
            continue;
        };
        match entry {
            OverrideEntry::Excluded => out.exdate.push(shared),
            _ => out.rdate.push(shared.into()),
        }
    }
    Ok(out)
}

/// Whether the stored series holds recurrence date keys or an excluded date
/// container the read could not project. A recurrence write replaces both
/// maps from the shared lists. Refuse to discard unreadable data so an
/// Outlook user keeps their cancelled meetings excluded.
pub(super) fn stored_keys_unreadable(event: &JmapCalendarEvent) -> bool {
    let unreadable = |key: &String| key.parse::<LocalDateTime>().is_err();
    let overrides = raw_overrides(event)
        .ok()
        .flatten()
        .is_some_and(|map| map.keys().any(unreadable));
    overrides
        || match event.excluded_dates() {
            Err(_) => true,
            Ok(dates) => dates.is_some_and(|dates| dates.keys().any(unreadable)),
        }
}

/// The shared recurrence key a JSCalendar override key names. The key is a
/// LocalDateTime on the series' `timeZone` clock (RFC 8984 s4.3.5), which is
/// the shared series clock already; on an all-day (`showWithoutTime`) series a
/// midnight key is the bare date the shared model uses for all-day
/// occurrences. A non-midnight key there keeps its time, so no two keys
/// collapse into one. `None` when the key is no LocalDateTime.
pub(super) fn shared_key(key: &str, is_all_day: bool) -> Option<OccurrenceKey> {
    let local = key.parse::<LocalDateTime>().ok()?.civil();
    Some(if is_all_day && local.time() == civil::Time::MIN {
        OccurrenceKey::Date(local.date())
    } else {
        OccurrenceKey::DateTime(local)
    })
}

/// The JSCalendar override key for a shared key: a date is midnight
/// (JSCalendar has no date-only key). `None` for a key form this mapper does
/// not know.
fn jmap_key(key: OccurrenceKey) -> Option<String> {
    match key {
        OccurrenceKey::Date(date) => Some(date.to_datetime(civil::Time::MIN).to_string()),
        OccurrenceKey::DateTime(local) => Some(local.to_string()),
        _ => None,
    }
}

/// Build the patched occurrence `key`: the master with its series-only
/// properties removed, `start` seeded from the key (a title-only edit keeps
/// the occurrence's own start, not the series'), then the RFC 8984
/// PatchObject applied atomically, then the ordinary projection.
fn occurrence_from_patch(
    master: &JmapCalendarEvent,
    key: &str,
    patch: &Map<String, Value>,
    operation: AccountOperation,
) -> Result<CalendarEvent, AccountError> {
    let refuse = |message| unsupported(operation, message);
    // The occurrence's identity is on its SERIES' clock and mode: an override
    // that patches `timeZone` or `showWithoutTime` moves the occurrence's own
    // start, never the key it is filed under.
    let recurrence_id = shared_key(key, master.show_without_time().unwrap_or(false))
        .ok_or_else(|| refuse("JMAP recurrenceOverrides key is not a LocalDateTime"))?;
    let properties = occurrence_properties(master, key, patch).map_err(refuse)?;
    let native = master
        .id()
        .map(CalendarEventId::into_string)
        .unwrap_or_default();
    let mut event = master_from_jmap(
        JmapCalendarEvent { properties },
        Vec::new(),
        Vec::new(),
        operation,
    )?;
    event.id = EventId(occurrence_event_id(&native, key));
    event.recurrence = EventRecurrence {
        recurrence_id: Some(recurrence_id),
        ..EventRecurrence::default()
    };
    Ok(event)
}

/// The effective JSCalendar object of occurrence `key`: the master without
/// its series-only properties, `start` seeded from the key, then the
/// override's effective pointers applied.
fn occurrence_properties(
    master: &JmapCalendarEvent,
    key: &str,
    patch: &Map<String, Value>,
) -> Result<Map<String, Value>, &'static str> {
    let mut properties = master.as_properties().clone();
    for property in SERIES_ONLY_PROPERTIES {
        properties.remove(*property);
    }
    properties.insert("start".to_owned(), Value::String(key.to_owned()));
    let edits = patch
        .iter()
        .filter(|(pointer, _)| *pointer != "excluded" && !ignored_override_pointer(pointer))
        .collect::<Vec<_>>();
    apply_patch_object(&mut properties, &edits)?;
    if !properties
        .get("start")
        .and_then(Value::as_str)
        .is_some_and(|start| !start.is_empty())
    {
        return Err("a patched JMAP occurrence has no start");
    }
    Ok(properties)
}

/// A patched occurrence as a write to it needs it: the override entry the
/// server stores, the effective object the event encoders run against, and
/// the occurrence as a read projects it.
pub(super) struct StoredOccurrence<'a> {
    pub(super) entry: &'a Map<String, Value>,
    pub(super) effective: JmapCalendarEvent,
    pub(super) projected: CalendarEvent,
}

/// The patched occurrence `key` of `master`, for a write. `None` exactly
/// when [`occurrence_from_jmap`] reads none.
pub(super) fn stored_occurrence<'a>(
    master: &'a JmapCalendarEvent,
    key: &str,
    operation: AccountOperation,
) -> Result<Option<StoredOccurrence<'a>>, AccountError> {
    let refuse = |message| unsupported(operation, message);
    let Some(entry) = raw_overrides(master)
        .map_err(refuse)?
        .and_then(|map| map.get(key))
    else {
        return Ok(None);
    };
    let OverrideEntry::Patched(entry) = classify_override(entry).map_err(refuse)? else {
        return Ok(None);
    };
    let projected = occurrence_from_patch(master, key, entry, operation)?;
    let effective = JmapCalendarEvent {
        properties: occurrence_properties(master, key, entry).map_err(refuse)?,
    };
    Ok(Some(StoredOccurrence {
        entry,
        effective,
        projected,
    }))
}

fn decode_pointer(pointer: &str) -> Result<Vec<String>, &'static str> {
    pointer.split('/').map(decode_pointer_token).collect()
}

fn encode_pointer(path: &[String]) -> String {
    path.iter()
        .map(|token| crate::core::set::escape_json_pointer_token(token))
        .collect::<Vec<_>>()
        .join("/")
}

/// Fold event-relative `edits` into the stored override PatchObject `entry`
/// (RFC 8984 s1.4.9), producing the entry that replaces it whole. An edit at
/// the same pointer as a stored one replaces it; an edit above stored
/// pointers drops them; an edit inside a stored pointer's value is applied
/// to that value, its parents required to exist, `null` removing the leaf;
/// any other edit is added as it is, so a `null` stays in the entry and
/// removes the inherited property from the occurrence. Writing the entry
/// whole (draft-26 s5.9.1 does the same) keeps the wire free of pointers
/// nested inside a pointer-keyed map.
pub(super) fn compose_override(
    entry: &Map<String, Value>,
    edits: &Map<String, Value>,
) -> Result<Map<String, Value>, &'static str> {
    if edits
        .keys()
        .any(|pointer| ignored_override_pointer(pointer))
    {
        return Err("this edit writes a property a JMAP override cannot carry; edit the series");
    }
    let mut stored = entry
        .iter()
        .filter(|(pointer, _)| !ignored_override_pointer(pointer))
        .map(|(pointer, value)| Ok((decode_pointer(pointer)?, value.clone())))
        .collect::<Result<Vec<(Vec<String>, Value)>, &'static str>>()?;
    for (pointer, value) in edits {
        let path = decode_pointer(pointer)?;
        stored.retain(|(stored_path, _)| !stored_path.starts_with(&path));
        if let Some((stored_path, stored_value)) = stored
            .iter_mut()
            .find(|(stored_path, _)| path.starts_with(stored_path))
        {
            let inner = &path[stored_path.len()..];
            let Some((leaf, parents)) = inner.split_last() else {
                return Err("JMAP override pointer is empty");
            };
            let mut node = stored_value
                .as_object_mut()
                .ok_or("JMAP override edit reaches into a value that is not an object")?;
            for parent in parents {
                node = node
                    .get_mut(parent)
                    .and_then(Value::as_object_mut)
                    .ok_or("JMAP override edit names a parent that is not an object")?;
            }
            if value.is_null() {
                node.remove(leaf);
            } else {
                node.insert(leaf.clone(), value.clone());
            }
            continue;
        }
        stored.push((path, value.clone()));
    }
    Ok(stored
        .into_iter()
        .map(|(path, value)| (encode_pointer(&path), value))
        .collect())
}

/// RFC 6901 reference-token decoding as RFC 8984 s1.4.9 uses it: `~1` is
/// `/`, `~0` is `~`, any other `~` is malformed.
fn decode_pointer_token(token: &str) -> Result<String, &'static str> {
    let mut out = String::with_capacity(token.len());
    let mut chars = token.chars();
    while let Some(c) = chars.next() {
        if c != '~' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('0') => out.push('~'),
            Some('1') => out.push('/'),
            _ => return Err("JMAP override patch pointer has a malformed escape"),
        }
    }
    Ok(out)
}

/// Apply an RFC 8984 s1.4.9 PatchObject. Every key is a JSON pointer with an
/// implied leading `/`; each parent must already exist and be an object (a
/// pointer never reaches into an array); `null` removes the leaf; and no
/// pointer may be a prefix of another in the same patch. Any violation
/// refuses the whole patch, so a half-applied occurrence never projects.
pub(super) fn apply_patch_object(
    target: &mut Map<String, Value>,
    edits: &[(&String, &Value)],
) -> Result<(), &'static str> {
    let decoded = edits
        .iter()
        .map(|(pointer, value)| {
            pointer
                .split('/')
                .map(decode_pointer_token)
                .collect::<Result<Vec<_>, _>>()
                .map(|path| (path, *value))
        })
        .collect::<Result<Vec<_>, _>>()?;
    for (index, (path, _)) in decoded.iter().enumerate() {
        let collides = decoded.iter().enumerate().any(|(other, (other_path, _))| {
            other != index && other_path.len() > path.len() && other_path.starts_with(path)
        });
        if collides {
            return Err("JMAP override patch has a pointer inside another pointer it also sets");
        }
    }
    for (path, value) in decoded {
        let Some((leaf, parents)) = path.split_last() else {
            return Err("JMAP override patch pointer is empty");
        };
        let mut node = &mut *target;
        for parent in parents {
            node = node
                .get_mut(parent)
                .and_then(Value::as_object_mut)
                .ok_or("JMAP override patch pointer names a parent that is not an object")?;
        }
        if value.is_null() {
            node.remove(leaf);
        } else {
            node.insert(leaf.clone(), value.clone());
        }
    }
    Ok(())
}

fn master_from_jmap(
    event: JmapCalendarEvent,
    rdate: Vec<RecurrenceDate>,
    mut exdate: Vec<OccurrenceKey>,
    operation: AccountOperation,
) -> Result<CalendarEvent, AccountError> {
    let native = event
        .id()
        .map(CalendarEventId::into_string)
        .unwrap_or_default();
    let calendar_id = event
        .calendar_ids()
        .and_then(|ids| ids.into_iter().min_by(|a, b| a.as_str().cmp(b.as_str())))
        .map(|id| CalendarId(id.into_string()))
        .unwrap_or_else(|| CalendarId(String::new()));
    let is_all_day = event.show_without_time().unwrap_or(false);
    let raw_start = event.start().unwrap_or_default();
    // List and range reads report projection failures through failed_ids and
    // keep valid siblings: an Outlook user must still see the rest of the calendar.
    // Missing duration means PT0S. Malformed or unrepresentable duration is
    // not zero: users must not see a different end silently fabricated.
    let raw_duration = event.duration().unwrap_or("PT0S");
    let duration = raw_duration
        .parse::<InboundDuration>()
        .map_err(|message| to_acct_err(operation)(crate::Error::NotParsable(message.into())))?;
    if duration.signed().is_none() {
        return Err(to_acct_err(operation)(crate::Error::NotParsable(
            "JSCalendar duration is outside the representable range".into(),
        )));
    }
    let timezone = event.time_zone().as_value().map(ToString::to_string);
    let (start, end) = projected_times(raw_start, raw_duration, is_all_day, timezone.as_deref())
        .ok_or_else(|| {
            to_acct_err(operation)(crate::Error::NotParsable(
                "JSCalendar event start is invalid or its end is outside the representable range"
                    .into(),
            ))
        })?;
    let dates = event.excluded_dates();
    // Keep the readable schedule visible and flag the missing exclusions so
    // an Outlook user can tell that the occurrence list may be incomplete.
    let mut incomplete = dates.is_err();
    if let Err(message) = dates {
        tracing::warn!("{message}");
    }
    if let Ok(Some(dates)) = dates {
        for key in dates.keys() {
            match shared_key(key, is_all_day) {
                // `excludedDates` and an excluded override can name the same
                // occurrence; the shared list holds it once.
                Some(key) if exdate.contains(&key) => {}
                Some(key) => exdate.push(key),
                None => {
                    tracing::warn!(
                        key,
                        "JMAP excludedDates key is not a LocalDateTime; it is dropped"
                    );
                    incomplete = true;
                }
            }
        }
    }
    // Two keys naming one instant (a spring-forward gap time and the time
    // after it) leave a consumer matching keys with the wrong set.
    let clock = SeriesClock::named(
        timezone.clone().unwrap_or_default(),
        known_zone(timezone.as_deref()),
    );
    if timezone.is_some()
        && recurrence_dates::aliased_keys(
            &clock,
            recurrence_dates::rdate_keys(&rdate)
                .collect::<Vec<_>>()
                .iter()
                .chain(&exdate),
        )
    {
        incomplete = true;
    }
    let alerts = event.alerts();
    let reminders = reminders_from_alerts(alerts.as_value().copied());
    let recurrence = recurrence_from_jmap(&event, raw_start, is_all_day, timezone.as_deref())
        .map_err(|message| unsupported(operation, message))?;
    let attendees =
        attendees(event.participants()).map_err(|message| unsupported(operation, message))?;
    Ok(CalendarEvent {
        id: EventId(native.clone()),
        calendar_id: calendar_id.clone(),
        native_id: native.clone(),
        uid: event.uid().map(ToString::to_string),
        // Type state belongs to /get, not this object. Response adapters
        // attach the selected account and state after projection.
        version: None,
        provenance: CalendarProvenance {
            provider: ProtocolKind::Jmap,
            native,
            calendar_native: Some(calendar_id.0),
        },
        title: event.title().map(ToString::to_string),
        description: event.description().map(ToString::to_string),
        location: first_location(event.locations()),
        start,
        end,
        status: event_status(event.status()),
        availability: availability(event.free_busy_status()),
        visibility: visibility(event.privacy()),
        self_response: RsvpStatus::Unknown,
        organizer: organizer(
            event
                .property("organizerCalendarAddress")
                .and_then(Value::as_str),
            event.participants(),
        ),
        attendees,
        reminders,
        recurrence: EventRecurrence {
            rdate,
            exdate,
            incomplete: incomplete || recurrence.incomplete,
            ..recurrence
        },
        html_link: None,
        raw_ical: None,
    })
}

/// The shared start and end a JSCalendar `start`, `duration`, `showWithoutTime`
/// and `timeZone` project to, or `None` when the end cannot be computed.
///
/// A timed wall clock in a zone the tz database knows carries the instant it
/// names (`timeZone` is an IANA name by RFC 8984): the start its compatible
/// resolution, the end the exact instant the duration lands on. That is what
/// lets an end in the second pass of a fall-back hour (Oslo 02:45 plus PT30M
/// is the second 02:15) survive a read-modify-write, and the range guard
/// compare a zoned row at all. An empty start projects the shared empty time
/// and no end.
fn projected_times(
    raw_start: &str,
    duration: &str,
    is_all_day: bool,
    timezone: Option<&str>,
) -> Option<(EventTime, Option<EventTime>)> {
    let raw_end = end_from_start_duration(raw_start, duration, is_all_day, timezone)?;
    let zone = known_zone(timezone);
    // Keep the provider's all-day mode even without a start: the user should
    // still see an all-day row, without a fabricated date.
    let start = EventTime::from_observed(
        shared_time_from_jmap(raw_start, is_all_day),
        timezone.map(str::to_owned),
    )
    .converted(is_all_day);
    let start = match &zone {
        Some(zone) => start.resolved_in(zone),
        None => start,
    };
    // An absent `duration` is RFC 8984's `PT0S`, a real zero-length end; only
    // an event with no `start` to measure from has no end at all.
    let end = EventTime::from_observed(
        shared_time_from_jmap(&raw_end, is_all_day),
        timezone.map(str::to_owned),
    )
    .converted(is_all_day);
    let end = match (&zone, end.kind(), timezone) {
        (Some(zone), EventTimeKind::Zoned(local), Some(name)) => {
            let exact = start
                .local_datetime()
                .and_then(|start| local_end_at(start, duration, zone));
            match exact {
                Some(at) => EventTime::zoned_at(local, name, at),
                None => end.resolved_in(zone),
            }
        }
        _ => end,
    };
    Some((start, Some(end).filter(|end| !end.value().is_empty())))
}

/// The exact instant a timed JSCalendar duration lands on from `start` in
/// `zone`: whole days on the wall clock, compatibly resolved, then the time
/// part as elapsed time.
fn local_end_at(start: civil::DateTime, duration: &str, zone: &TimeZone) -> Option<Timestamp> {
    let (days, exact) = duration
        .parse::<InboundDuration>()
        .ok()?
        .nominal_days_and_exact()?;
    let anchor = start.checked_add(Span::new().try_days(days).ok()?).ok()?;
    resolve_wall(anchor, Some(zone))?.checked_add(exact).ok()
}

/// A write-side bound with the instant its zone gives it, when the tz
/// database knows the zone and the bound carries none yet. Range bounds and
/// both halves of a written pair go through here, so the wire query, the guard
/// and the ordering check all read the same instant.
pub(super) fn resolve_bound(time: EventTime) -> EventTime {
    match known_zone(time.timezone()) {
        Some(zone) => time.resolved_in(&zone),
        None => time,
    }
}

/// Whether two bounds say the same thing on the wire: the same mode, wall
/// clock and zone, and the same instant once each is resolved. A caller that
/// rebuilt a read's bounds from their wall clock and zone matches the read; a
/// rebuilt second-pass end does not (it resolves to the first pass), and that
/// is a real edit.
fn same_time(left: &EventTime, right: &EventTime) -> bool {
    let left = resolve_bound(left.clone());
    let right = resolve_bound(right.clone());
    left.is_all_day() == right.is_all_day()
        && left.local_datetime() == right.local_datetime()
        && left.timezone() == right.timezone()
        && left.resolved_instant() == right.resolved_instant()
}

/// Whether a resolved zoned bound names an instant its own wall clock, written
/// in its zone, would not: the second pass of a fall-back hour (or an
/// attachment that disagrees with the tz database). JSCalendar resolves the
/// written wall clock compatibly, so such a value cannot go on the wire as a
/// `start`.
fn wall_clock_loses_instant(time: &EventTime) -> bool {
    let (EventTimeKind::Zoned(local), Some(at)) = (time.kind(), time.resolved_instant()) else {
        return false;
    };
    known_zone(time.timezone()).is_some_and(|zone| resolve_wall(local, Some(&zone)) != Some(at))
}

// An Outlook user expects exclusions to stay attached to their series.
// A malformed container gives us no basis to treat those exclusions as empty.
fn has_excluded_rules(event: &JmapCalendarEvent) -> bool {
    match event.property("excludedRecurrenceRules") {
        None | Some(Value::Null) => false,
        Some(Value::Array(rules)) => !rules.is_empty(),
        Some(_) => true,
    }
}

pub(super) fn recurrence_from_jmap(
    event: &JmapCalendarEvent,
    start: &str,
    is_all_day: bool,
    timezone: Option<&str>,
) -> Result<EventRecurrence, &'static str> {
    if has_excluded_rules(event) {
        return Err(
            "JMAP excludedRecurrenceRules cannot be represented by the shared recurrence model",
        );
    }
    let rrule = single_stored_rule(event)?
        .map(|rule| rrule_from_jmap_recurrence_rule(rule, start, is_all_day, timezone))
        .transpose()?
        .flatten();
    // A split-off instance's `recurrenceId` is a LocalDateTime in
    // `recurrenceIdTimeZone`, the main event's zone (RFC 8984 s4.3.1): it is
    // on the series clock already, the shared key as written.
    //
    // Whether a midnight key is a date or a date-time follows the series'
    // all-day mode, and a split-off row carries only its own. The series
    // mode cannot be looked up: draft-26 s1.4.1 lets same-`uid` objects share
    // an account only when each has a distinct non-null `recurrenceId`, so a
    // stored split-off never has its base in the account (with the base
    // present, the edit is a patched override, typed by the base's mode in
    // `occurrence_from_patch`). Sibling split-offs describe only their own
    // mode, and `recurrenceIdTimeZone` only the clock (a zoned series may be
    // all-day). The row's mode is the fallback: an all-day instance split off
    // and still all-day is the common case, and dropping every midnight key
    // would leave that row unmatched and the day shown twice. Accepted limit,
    // recorded in reference/types/calendar.md, "Occurrence identity": a
    // split-off whose all-day mode differs from its series' and whose key is
    // midnight gets the other key type.
    let recurrence_id = event
        .recurrence_id()
        .and_then(|key| shared_key(key, is_all_day));
    Ok(EventRecurrence {
        rrule,
        // A split-off instance whose `recurrenceId` is no LocalDateTime lost
        // its link to the series.
        incomplete: event.recurrence_id().is_some() && recurrence_id.is_none(),
        recurrence_id,
        ..EventRecurrence::default()
    })
}

pub(super) fn jmap_create_from_event(
    event: &EventCreate,
    operation: AccountOperation,
) -> Result<CalendarEventCreate, AccountError> {
    let mut create = CalendarEventCreate::new(None);
    write_event_create(&mut create, event, operation)?;
    Ok(create)
}

/// The event start and all-day flag that JSCalendar conversion needs but an
/// `EventPatch` is not required to carry, plus the owner participants an
/// attendee patch must preserve.
#[derive(Debug, Default, Clone)]
pub(super) struct EventContext<'a> {
    current: Option<&'a JmapCalendarEvent>,
    pub(super) start: Option<EventTime>,
    pub(super) is_all_day: bool,
    /// The stored event's projected start, end and all-day mode, when the
    /// update read it. A patch whose time fields equal these is an echo of
    /// the read, and leaves the stored `start`, `timeZone` and `duration`
    /// alone rather than re-deriving a duration from the two bounds.
    pub(super) stored_times: Option<(EventTime, Option<EventTime>, bool)>,
}

pub(super) fn event_context_from_patch<'a>(
    patch: &EventPatch,
    current: Option<&'a JmapCalendarEvent>,
) -> EventContext<'a> {
    let is_all_day = patch
        .is_all_day
        .or_else(|| {
            patch
                .start
                .as_ref()
                .filter(|time| !time.is_unspecified())
                .map(EventTime::is_all_day)
        })
        .or_else(|| {
            patch
                .end
                .as_ref()
                .filter(|time| !time.is_unspecified())
                .map(EventTime::is_all_day)
        })
        .or_else(|| current.map(|event| event.show_without_time().unwrap_or(false)))
        .unwrap_or(false);
    let start = patch.start.clone().or_else(|| {
        current.map(|event| {
            resolve_bound(
                EventTime::from_observed(
                    shared_time_from_jmap(event.start().unwrap_or_default(), is_all_day),
                    event.time_zone().as_value().map(ToString::to_string),
                )
                .converted(is_all_day),
            )
        })
    });
    let stored_times = current.and_then(|event| {
        let stored_all_day = event.show_without_time().unwrap_or(false);
        let (start, end) = projected_times(
            event.start().unwrap_or_default(),
            event.duration().unwrap_or("PT0S"),
            stored_all_day,
            event
                .time_zone()
                .as_value()
                .map(ToString::to_string)
                .as_deref(),
        )?;
        Some((start, end, stored_all_day))
    });
    EventContext {
        current,
        start,
        is_all_day,
        stored_times,
    }
}

pub(super) fn jmap_patch_from_event_patch(
    patch: &EventPatch,
    context: &EventContext<'_>,
    operation: AccountOperation,
) -> Result<CalendarEventPatch, AccountError> {
    let mut out = CalendarEventPatch::default();
    if let Some(calendar) = &patch.calendar_id {
        out.calendar_ids([calendar.0.clone()]);
    }
    if let Some(title) = &patch.title {
        match title {
            Some(title) => {
                out.title(title.clone());
            }
            None => {
                out.set_property("title", Value::Null);
            }
        }
    }
    if let Some(description) = &patch.description {
        match description {
            Some(description) => {
                out.description(description.clone());
            }
            None => {
                out.set_property("description", Value::Null);
            }
        }
    }
    if let Some(location) = &patch.location {
        match location {
            Some(location) => {
                out.locations(single_location(location));
            }
            None => {
                out.set_property("locations", Value::Null);
            }
        }
    }
    // JSCalendar models the end as `start` + `duration`; there is no
    // standalone end property. Recomputing one bound requires the other, so a
    // patch carrying only `start` or only `end` cannot be applied losslessly
    // without reading the current event. Reject rather than silently keep a
    // stale duration (start-only) or drop the change entirely (end-only).
    //
    // An empty or unparseable `start` is refused (see `validate_start`), and a
    // non-empty `end` that cannot be parsed, or precedes the start, is refused
    // by `event_duration`. An empty `end`
    // is the projection's "the provider did not say" echoed back by a
    // read-modify-write, and on a patch it honestly means "no duration
    // change": JSCalendar stores the end as `duration`, and a patch that omits
    // `duration` leaves the stored one alone. Encoding it instead would send
    // `PT0S` (`duration` cannot parse an empty end), silently collapsing the
    // event to zero length. So a blank end is dropped from the patch: start
    // and timeZone still apply, duration is untouched, and a blank end with
    // no start is a no-op for the time fields.
    validate_start(patch.start.as_ref(), context.is_all_day, operation)?;
    let end_is_blank = patch.end.as_ref().is_some_and(is_blank_time);
    let end = patch.end.as_ref().filter(|end| !is_blank_time(end));
    let stored_mode = context
        .current
        .and_then(JmapCalendarEvent::show_without_time)
        .unwrap_or(false);
    // An Outlook user changing the event kind expects explicit new bounds.
    // Converting an old timed interval could guess the wrong all-day dates.
    if context.is_all_day != stored_mode && (patch.start.is_none() || end.is_none()) {
        return Err(unsupported(
            operation,
            "JMAP event mode changes must set both start and end",
        ));
    }
    // A read-modify-write that sends the read's own bounds back changes no
    // time field. Re-deriving the duration from them would re-encode it: a
    // stored `PT24H` comes back `P1D`, and later occurrences of the series
    // shift an hour across a DST change. The update's pre-read supplies the
    // stored projection and pins the /set to that read's state.
    let recurrence = patch.recurrence_write();
    let parsed = parsed_rule(recurrence, operation)?;
    let rule = patch.rule_edit().or(parsed.as_ref());
    let partial = patch.rule_edit().is_some() || patch.end_edit().is_some();
    let stored_rule = if partial {
        validate_partial_recurrence(patch, context.current, operation)?
    } else {
        None
    };
    let stored_start = context
        .stored_times
        .as_ref()
        .and_then(|(start, _, mode)| (*mode == context.is_all_day).then_some(start));
    let fixed_echo = patch
        .start
        .as_ref()
        .zip(stored_start)
        .is_some_and(|(start, stored)| fixed_start_echo(start, stored));
    let utc_echo = patch
        .start
        .as_ref()
        .zip(context.current)
        .is_some_and(|(start, event)| keeps_utc_start(start, event, context.is_all_day));
    let written_start = match &patch.start {
        Some(_) if fixed_echo => stored_start.cloned(),
        Some(start) if utc_echo => Some(start.clone().with_timezone(Some("Etc/UTC".into()))),
        Some(start) => Some(start_on_written_clock(
            start,
            rule,
            context.current.filter(|_| !patch.changes_recurrence()),
            operation,
        )?),
        None => context.start.clone(),
    };
    let echoed = match (&patch.start, end, &context.stored_times) {
        (Some(start), Some(end), Some((stored_start, Some(stored_end), stored_all_day))) => {
            (fixed_echo || same_time(start, stored_start))
                && same_time(end, stored_end)
                && context.is_all_day == *stored_all_day
        }
        _ => false,
    };
    match (&patch.start, end) {
        _ if echoed => {}
        (Some(start), Some(end)) => {
            let all_day = context.is_all_day;
            let written = written_start.as_ref().expect("patch supplies a start");
            let value = duration_on_written_clock(start, written, end, all_day, operation)?;
            if !fixed_echo {
                let (start, zone) = jmap_time_from_shared(written, all_day, operation)?;
                out.start(start);
                out.time_zone(zone);
            }
            out.duration(value);
        }
        (Some(_), None) if end_is_blank => {
            if !fixed_echo {
                let written = written_start.as_ref().expect("patch supplies a start");
                let (start, zone) = jmap_time_from_shared(written, context.is_all_day, operation)?;
                out.start(start);
                out.time_zone(zone);
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(unsupported(
                operation,
                "JMAP event time patches must set both start and end; JSCalendar derives the end from start + duration",
            ));
        }
        (None, None) => {}
    }
    if patch.is_all_day.is_some() || patch.start.is_some() || end.is_some() {
        out.show_without_time(context.is_all_day);
    }
    if let Some(status) = patch.status {
        out.status(jmap_event_status(status));
    }
    if let Some(availability) = patch.availability {
        out.free_busy_status(jmap_availability(availability));
    }
    if let Some(visibility) = patch.visibility {
        out.set_property("privacy", json!(jmap_visibility(visibility)));
    }
    if let Some(attendees) = &patch.attendees {
        out.participants(
            reconcile_participants(
                context.current.and_then(JmapCalendarEvent::participants),
                attendees,
            )
            .map_err(|message| unsupported(operation, message))?,
        );
    }
    if let Some(rule) = rule {
        let wire_start = out
            .properties
            .get("start")
            .or_else(|| context.current.and_then(|event| event.property("start")))
            .and_then(Value::as_str);
        refuse_unsynchronized_rule(rule, wire_start, context.is_all_day, operation)?;
    }
    let legacy = if recurrence.is_some() || partial {
        context
            .current
            .map(uses_legacy_rule)
            .transpose()
            .map_err(|message| unsupported(operation, message))?
            .unwrap_or(false)
    } else {
        false
    };
    if let Some(recurrence) = recurrence {
        let rule = encode_shared_rule(rule, written_start.as_ref(), context.is_all_day, operation)?;
        write_rule_patch(&mut out, legacy, rule);
        let key_start = if utc_echo {
            written_start.as_ref()
        } else {
            context.start.as_ref()
        };
        let overrides =
            overrides_on_written_clock(recurrence, key_start, written_start.as_ref(), operation)?;
        if overrides.is_empty() {
            out.set_property("recurrenceOverrides", Value::Null);
        } else {
            out.recurrence_overrides(overrides);
        }
        // The read folds `excludedDates` into the shared `exdate`, and the
        // replacement writes every exclusion as an override, so the stored
        // `excludedDates` would otherwise keep excluding an occurrence the
        // caller just removed from the list.
        out.set_property("excludedDates", Value::Null);
    } else if partial {
        let zone = if patch.start.is_some() {
            Some(written_start.as_ref().and_then(wire_time_zone))
        } else {
            match context.current.and_then(|event| event.property("timeZone")) {
                None | Some(Value::Null) => Some(None),
                Some(value) => value.as_str().map(Some),
            }
        };
        let encode_until = |until| exact_partial_until(until, zone?);
        let rule = if let Some(rule) = patch.rule_edit() {
            jmap_recurrence_rule_with_until(rule, encode_until).ok_or_else(|| {
                unsupported(
                    operation,
                    "JMAP cannot encode the replacement recurrence rule on the series clock",
                )
            })?
        } else {
            let mut rule = stored_rule
                .expect("validated end edit has a stored rule")
                .clone();
            rule.remove("count");
            rule.remove("until");
            match patch
                .end_edit()
                .expect("partial edit is Rule or End")
                .kind()
            {
                RecurrenceEndKind::Never => {}
                RecurrenceEndKind::Count(count) => {
                    rule.insert("count".into(), json!(count));
                }
                RecurrenceEndKind::Until(until) => {
                    let until = encode_until(until).ok_or_else(|| {
                        unsupported(
                            operation,
                            "JMAP cannot encode the recurrence cutoff on the stored series clock",
                        )
                    })?;
                    rule.insert("until".into(), Value::String(until));
                }
                _ => return Err(unsupported(operation, "unknown recurrence end")),
            }
            Value::Object(rule)
        };
        // An Outlook user expects individually added and cancelled meetings
        // to survive a rule edit, even when their stored dates cannot be read.
        write_rule_patch(&mut out, legacy, Some(rule));
    }
    Ok(out)
}

// The calendars capability gives no recurrence dialect. Use the stored
// spelling on edits because an Outlook user expects the same series to change.
// With no spelling to follow, use the draft-26 singular property.
fn uses_legacy_rule(event: &JmapCalendarEvent) -> Result<bool, &'static str> {
    let legacy = event.property("recurrenceRules");
    let has_legacy_rule = legacy.is_some_and(|value| {
        !value.is_null() && value.as_array().is_none_or(|rules| !rules.is_empty())
    });
    if event.recurrence_rule().is_some() {
        if has_legacy_rule {
            return Err("JMAP event contains both recurrenceRule and recurrenceRules");
        }
        return Ok(false);
    }
    Ok(legacy.is_some() && (has_legacy_rule || event.property("recurrenceRule").is_none()))
}

fn single_stored_rule(event: &JmapCalendarEvent) -> Result<Option<&Value>, &'static str> {
    if !uses_legacy_rule(event)? {
        return Ok(event.recurrence_rule());
    }
    match event.property("recurrenceRules") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => match value.as_array().map(Vec::as_slice) {
            Some([]) => Ok(None),
            Some([rule]) => Ok(Some(rule)),
            _ => Err("JMAP recurrenceRules must contain at most one rule"),
        },
    }
}

fn write_rule_patch(out: &mut CalendarEventPatch, legacy: bool, rule: Option<Value>) {
    match (legacy, rule) {
        (true, Some(rule)) => {
            out.recurrence_rules(vec![rule]);
        }
        (true, None) => {
            out.set_property("recurrenceRules", Value::Null);
        }
        (false, rule) => {
            out.recurrence_rule(rule.unwrap_or(Value::Null));
        }
    }
}

/// Inspect shapes without projecting the dates or decoding the stored pattern.
fn validate_partial_recurrence<'a>(
    patch: &EventPatch,
    stored: Option<&'a JmapCalendarEvent>,
    operation: AccountOperation,
) -> Result<Option<&'a Map<String, Value>>, AccountError> {
    let stored = stored.ok_or_else(|| {
        unsupported(
            operation,
            "JMAP partial recurrence edits require a stored event",
        )
    })?;
    let unsupported_shape =
        || unsupported(operation, "JMAP event contains unmodelled recurrence data");
    // A split-off row (`recurrenceId`) is refused for every recurrence edit
    // in `update`, before this runs.
    if has_excluded_rules(stored) {
        return Err(unsupported_shape());
    }
    let rule = single_stored_rule(stored)
        .map_err(|message| unsupported(operation, message))?
        .map(|rule| rule.as_object().ok_or_else(unsupported_shape))
        .transpose()?;
    let overrides = raw_overrides(stored).map_err(|_| unsupported_shape())?;
    let excluded = stored.excluded_dates().map_err(|_| unsupported_shape())?;
    let has_dates = [overrides, excluded]
        .into_iter()
        .flatten()
        .any(|map| !map.is_empty());
    let end = patch.end_edit().is_some();
    if (patch.start.is_some() || patch.is_all_day.is_some()) && (end || has_dates) {
        return Err(unsupported(
            operation,
            "JMAP partial recurrence edit must keep the clock of the stored rule or dates",
        ));
    }
    if end && rule.is_none() {
        return Err(unsupported(
            operation,
            "JMAP end-only recurrence edit requires a stored rule",
        ));
    }
    Ok(rule)
}

/// Keep scheduling identities and provider fields when an Outlook user
/// edits the attendee list. The list controls every participant with a
/// projected scheduling address (mailbox or other URI), matched by that
/// address, while the organizer and participants outside that projection stay
/// on the event.
pub(super) fn reconcile_participants(
    stored: Option<&Map<String, Value>>,
    attendees: &[EventAttendee],
) -> Result<Map<String, Value>, &'static str> {
    let empty = Map::new();
    let stored = stored.unwrap_or(&empty);
    let mut participants = Map::new();
    let mut next_key = 0_usize;
    for attendee in attendees {
        let calendar_address = attendee_calendar_address(&attendee.address)?;
        let mut matches = stored.iter().filter_map(|(key, value)| {
            let entry = value.as_object()?;
            participant_is(entry, &attendee.address, &calendar_address).then_some((key, entry))
        });
        if let Some((key, stored_entry)) = matches.next() {
            if matches.next().is_some() || participants.contains_key(key) {
                return Err("JMAP attendee edit matches an ambiguous stored participant");
            }
            // Outlook users expect to edit invitees without inventing a role
            // for a retained participant whose stored role projects as unknown.
            let role_changed = attendee_role(stored_entry.get("roles")) != Ok(attendee.role);
            if role_changed && attendee.role == AttendeeRole::Unknown {
                return Err("JMAP cannot serialize an unknown attendee role");
            }
            let mut entry = stored_entry.clone();
            if let Some(name) = &attendee.name {
                entry.insert("name".into(), json!(name));
            } else {
                entry.remove("name");
            }
            // An Outlook user editing the invitees expects an unanswered status
            // field on a retained participant to stay as the server stored it.
            if rsvp_status(entry.get("participationStatus").and_then(Value::as_str))
                != Ok(attendee.status)
            {
                if attendee.status == RsvpStatus::Unknown {
                    return Err("JMAP cannot serialize an unknown participation status");
                }
                entry.insert(
                    "participationStatus".into(),
                    json!(rsvp_value(attendee.status)),
                );
            }
            if !is_owner(stored_entry)
                && role_changed
                && let Some(mut roles) = roles_from_attendee(attendee.role)
            {
                if let Some(stored_roles) = entry.get("roles").and_then(Value::as_object) {
                    roles.extend(
                        stored_roles
                            .iter()
                            .filter(|(role, _)| {
                                !PROJECTED_PARTICIPANT_ROLES.contains(&role.as_str())
                            })
                            .map(|(role, value)| (role.clone(), value.clone())),
                    );
                }
                entry.insert("roles".into(), Value::Object(roles));
                // Moving a recipient into or out of an information-only copy
                // changes whether they are asked to reply; any other role
                // change keeps the stored reply request.
                let was_informational =
                    attendee_role(stored_entry.get("roles")) == Ok(AttendeeRole::Informational);
                if was_informational != (attendee.role == AttendeeRole::Informational) {
                    entry.insert(
                        "expectReply".into(),
                        Value::Bool(expects_reply(attendee.role)),
                    );
                }
            }
            participants.insert(key.clone(), Value::Object(entry));
        } else {
            if attendee.role == AttendeeRole::Unknown {
                return Err("JMAP cannot serialize an unknown attendee role");
            }
            if attendee.status == RsvpStatus::Unknown {
                return Err("JMAP cannot serialize an unknown participation status");
            }
            let key = loop {
                let key = format!("p{next_key}");
                next_key += 1;
                if !stored.contains_key(&key) {
                    break key;
                }
            };
            participants.insert(key, new_participant(attendee)?);
        }
    }
    for (key, value) in stored {
        if value
            .as_object()
            .is_some_and(|entry| is_owner(entry) || matches!(projected_attendee(entry), Ok(None)))
        {
            participants
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
    }
    Ok(participants)
}

fn is_owner(entry: &Map<String, Value>) -> bool {
    entry
        .get("roles")
        .and_then(Value::as_object)
        .is_some_and(|roles| role_enabled(roles, "owner"))
}

/// Build a status patch for exactly one scheduling identity. An Outlook
/// user answering an invitation must never change a different attendee's status.
pub(super) fn jmap_rsvp_patch_from_participants(
    participants: Option<&Map<String, Value>>,
    addresses: &[String],
    status: RsvpStatus,
) -> Result<CalendarEventPatch, &'static str> {
    let participant_id = rsvp_participant_id(participants, addresses)?;
    let mut patch = CalendarEventPatch::default();
    patch.set_property(
        format!(
            "participants/{}/participationStatus",
            crate::core::set::escape_json_pointer_token(participant_id)
        ),
        json!(rsvp_value(status)),
    );
    Ok(patch)
}

fn rsvp_participant_id<'a>(
    participants: Option<&'a Map<String, Value>>,
    addresses: &[String],
) -> Result<&'a str, &'static str> {
    if addresses.is_empty() {
        return Err("JMAP calendar account lists no participant identity to answer as");
    }
    let Some(participants) = participants else {
        return Err("JMAP event has no participants to RSVP");
    };
    let matches = participants
        .iter()
        .filter_map(|(id, value)| {
            let address = value.as_object()?.get("calendarAddress")?.as_str()?;
            addresses
                .iter()
                .any(|identity| same_calendar_address(identity, address))
                .then_some(id.as_str())
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [id] => Ok(id),
        [] => Err("no participant of this JMAP event is an identity of the calendar account"),
        _ => Err("several participants of this JMAP event match the calendar account"),
    }
}

/// URI equality after the syntax normalisation draft-26 s3 asks for (RFC
/// 3986 s6.2.2): the scheme is case-insensitive, percent-encodings of
/// unreserved characters are decoded and the rest compare with upper-case
/// hex, and for `mailto:` the domain is case-insensitive. The local part keeps
/// its case (RFC 5321 s2.4 lets `Manager@` and `manager@` be two mailboxes).
/// Other URIs compare host case-insensitively and remove path dot
/// segments, so spelling changes keep the same invitee and their response.
pub(super) fn same_calendar_address(a: &str, b: &str) -> bool {
    fn split(uri: &str) -> Option<(&str, String)> {
        uri.split_once(':')
            .map(|(scheme, rest)| (scheme, normalize_percent(rest)))
    }
    let (Some((scheme_a, rest_a)), Some((scheme_b, rest_b))) = (split(a), split(b)) else {
        return a == b;
    };
    if !scheme_a.eq_ignore_ascii_case(scheme_b) {
        return false;
    }
    if !scheme_a.eq_ignore_ascii_case("mailto") {
        return same_non_mailto_uri(&rest_a, &rest_b);
    }
    let (recipients_a, headers_a) = rest_a.split_once('?').unzip();
    let (recipients_b, headers_b) = rest_b.split_once('?').unzip();
    // Header values keep their case, and an @ in a header is outside the
    // recipient list. Split only at literal delimiters, leaving escapes intact.
    let recipients_a = recipients_a.unwrap_or(&rest_a).split(',');
    let recipients_b = recipients_b.unwrap_or(&rest_b).split(',');
    headers_a == headers_b
        && recipients_a.clone().count() == recipients_b.clone().count()
        && recipients_a
            .zip(recipients_b)
            .all(|(a, b)| same_mailto_recipient(a, b))
}

fn same_mailto_recipient(a: &str, b: &str) -> bool {
    match (a.rsplit_once('@'), b.rsplit_once('@')) {
        (Some((local_a, domain_a)), Some((local_b, domain_b))) => {
            local_a == local_b && domain_a.eq_ignore_ascii_case(domain_b)
        }
        _ => a == b,
    }
}

fn same_non_mailto_uri(a: &str, b: &str) -> bool {
    fn split(rest: &str) -> (Option<&str>, &str, &str) {
        let (hierarchy, suffix) = rest.split_at(rest.find(['?', '#']).unwrap_or(rest.len()));
        if let Some(authority_and_path) = hierarchy.strip_prefix("//") {
            let (authority, path) = authority_and_path.split_at(
                authority_and_path
                    .find('/')
                    .unwrap_or(authority_and_path.len()),
            );
            (Some(authority), path, suffix)
        } else {
            (None, hierarchy, suffix)
        }
    }

    fn authority_parts(authority: &str) -> (Option<&str>, &str, &str) {
        let (userinfo, host_port) = authority
            .rsplit_once('@')
            .map_or((None, authority), |(userinfo, rest)| (Some(userinfo), rest));
        let port_start = if host_port.starts_with('[') {
            host_port.find(']').map(|end| end + 1)
        } else {
            host_port.find(':')
        };
        let (host, port) = host_port.split_at(port_start.unwrap_or(host_port.len()));
        (userinfo, host, port)
    }

    let (authority_a, path_a, suffix_a) = split(a);
    let (authority_b, path_b, suffix_b) = split(b);
    let same_authority = match (authority_a, authority_b) {
        (Some(a), Some(b)) => {
            let (user_a, host_a, port_a) = authority_parts(a);
            let (user_b, host_b, port_b) = authority_parts(b);
            user_a == user_b && host_a.eq_ignore_ascii_case(host_b) && port_a == port_b
        }
        _ => authority_a == authority_b,
    };
    same_authority
        && suffix_a == suffix_b
        && (path_a == path_b || remove_dot_segments(path_a) == remove_dot_segments(path_b))
}

/// RFC 3986 section 5.2.4. Move ordinary segments verbatim, including
/// empty segments, and remove only the segments named "." or "..".
fn remove_dot_segments(mut input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    while !input.is_empty() {
        if let Some(rest) = input
            .strip_prefix("../")
            .or_else(|| input.strip_prefix("./"))
        {
            input = rest;
        } else if input.starts_with("/./") || input == "/." {
            input = if input == "/." { "/" } else { &input[2..] };
        } else if input.starts_with("/../") || input == "/.." {
            input = if input == "/.." { "/" } else { &input[3..] };
            output.truncate(output.rfind('/').unwrap_or(0));
        } else if matches!(input, "." | "..") {
            break;
        } else {
            let start = usize::from(input.starts_with('/'));
            let end = input[start..]
                .find('/')
                .map_or(input.len(), |end| start + end);
            output.push_str(&input[..end]);
            input = &input[end..];
        }
    }
    output
}

/// RFC 3986 s6.2.2.1 and s6.2.2.2: decode `%XX` that encodes an unreserved
/// character, and upper-case the hex of every other escape.
fn normalize_percent(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escape = (bytes[index] == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match escape {
            Some(byte) if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) => {
                out.push(byte);
                index += 3;
            }
            Some(byte) => {
                out.extend(format!("%{byte:02X}").into_bytes());
                index += 3;
            }
            None => {
                out.push(bytes[index]);
                index += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_owned())
}

pub(super) fn write_event_create(
    target: &mut CalendarEventCreate,
    event: &EventCreate,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    target.set_property("@type", json!("Event"));
    target.calendar_ids([event.calendar_id.0.clone()]);
    if let Some(title) = &event.title {
        target.title(title.clone());
    }
    if let Some(description) = &event.description {
        target.description(description.clone());
    }
    if let Some(location) = &event.location {
        target.locations(single_location(location));
    }
    // Neither bound may be empty on a create. An empty start is not a
    // LocalDateTime (`Request(Malformed)`). An empty end cannot be encoded:
    // `duration` would fall back to `PT0S`, and RFC 8984 also defaults an
    // absent `duration` to `PT0S`, so either way the server would store a
    // zero-length event the caller never asked for. The caller must supply the
    // end it wants (`Unsupported`, matching bifrost-google's create).
    validate_start(Some(&event.start), event.is_all_day(), operation)?;
    if is_blank_time(&event.end) {
        return Err(unsupported(
            operation,
            "JMAP cannot create an event with no end: JSCalendar derives the end from start + duration, so an empty end would be stored as a zero-length event; a create needs an explicit end",
        ));
    }
    let rule = parsed_rule(Some(&event.recurrence), operation)?;
    let written = start_on_written_clock(&event.start, rule.as_ref(), None, operation)?;
    let (start, zone) = jmap_time_from_shared(&written, event.is_all_day(), operation)?;
    if let Some(rule) = &rule {
        refuse_unsynchronized_rule(
            rule,
            Some(&start.to_string()),
            event.is_all_day(),
            operation,
        )?;
    }
    target.start(start);
    target.time_zone(zone);
    target.duration(duration_on_written_clock(
        &event.start,
        &written,
        &event.end,
        event.is_all_day(),
        operation,
    )?);
    target.show_without_time(event.is_all_day());
    target.status(jmap_event_status(event.status));
    target.free_busy_status(jmap_availability(event.availability));
    target.set_property("privacy", json!(jmap_visibility(event.visibility)));
    let participants =
        participants_from_event_create(event).map_err(|message| unsupported(operation, message))?;
    // An explicit organizer controls where replies go. With no explicit
    // organizer, draft-26 section 5.9 leaves address selection to the server.
    if let Some(address) = participants
        .get("owner")
        .and_then(|owner| owner.get("calendarAddress"))
    {
        target.set_property("organizerCalendarAddress", address.clone());
    }
    if !participants.is_empty() {
        target.participants(participants);
    }
    if let Some(rule) =
        encode_shared_rule(rule.as_ref(), Some(&written), event.is_all_day(), operation)?
    {
        target.recurrence_rule(rule);
    }
    let overrides = overrides_on_written_clock(
        &event.recurrence,
        Some(&event.start),
        Some(&written),
        operation,
    )?;
    if !overrides.is_empty() {
        target.recurrence_overrides(overrides);
    }
    Ok(())
}

/// Whether writing `patch` over `current` would rebase or orphan a patched
/// occurrence the stored series holds.
///
/// A patched occurrence is keyed by its original start and edits the master
/// by JSON pointer. Changing the series start, zone or all-day mode moves
/// the occurrences the keys name; replacing a recurrence rule or
/// `recurrenceOverrides` drops or rebases them (the shared model carries no
/// patch to write back); and the whole-map `locations` and `participants`
/// writes re-key entries that an override may point into or reference. An
/// Outlook user editing the series expects the moved meeting to stay moved,
/// so such a write is refused rather than silently undoing the exception.
/// Judged on the effect: a property written back with the value it already
/// holds (JMAP `null` being absence) changes nothing and passes, so a
/// duration-only edit or an unchanged echo goes through.
pub(super) fn patch_disturbs_occurrences(
    patch: &CalendarEventPatch,
    current: &JmapCalendarEvent,
) -> bool {
    const GUARDED: [&str; 8] = [
        "start",
        "timeZone",
        "showWithoutTime",
        "recurrenceRule",
        "recurrenceRules",
        "recurrenceOverrides",
        "locations",
        "participants",
    ];
    fn effective<'a>(name: &str, value: Option<&'a Value>) -> Option<&'a Value> {
        static FALSE: Value = Value::Bool(false);
        match value {
            None | Some(Value::Null) if name == "showWithoutTime" => Some(&FALSE),
            None | Some(Value::Null) => None,
            Some(value) => Some(value),
        }
    }
    holds_patched_occurrences(current)
        && GUARDED.iter().any(|name| {
            patch.properties.get(*name).is_some_and(|written| {
                effective(name, Some(written)) != effective(name, current.property(name))
            })
        })
}

/// The clock JSCalendar override keys are written on for a series whose
/// `start` the caller spelled: the zone `wire_time_zone` writes beside the
/// start, floating without one.
fn wire_clock(start: &EventTime) -> SeriesClock {
    match wire_time_zone(start) {
        Some(name) => SeriesClock::named(name, known_zone(Some(name))),
        None => SeriesClock::floating(),
    }
}

/// The `recurrenceOverrides` the shared RDATE / EXDATE keys write as, for a
/// series whose start is `start`.
///
/// The shared keys are on the clock `start` names (`SeriesClock::of_start`),
/// and a JSCalendar key is a LocalDateTime on the clock the start is WRITTEN
/// in. When a zoneless explicit-offset start is written in `Etc/UTC`, a
/// caller who spelled the start `09:00+01:00` and excluded the `09:00`
/// occurrence has the exclusion written
/// as the `08:00` key the UTC series generates, rather than one that names no
/// occurrence and brings the cancelled meeting back.
///
/// A period RDATE is refused: an override can only add an occurrence of the
/// series' own length, and one carrying a `duration` reads back as an edited
/// occurrence, not as the period written. The same key both added and
/// excluded is refused as a contradiction; a key repeated in one list is
/// written once.
#[cfg(test)]
pub(super) fn recurrence_overrides_from_shared(
    recurrence: &EventRecurrence,
    start: Option<&EventTime>,
    operation: AccountOperation,
) -> Result<Map<String, Value>, AccountError> {
    overrides_on_written_clock(recurrence, start, start, operation)
}

fn overrides_on_written_clock(
    recurrence: &EventRecurrence,
    start: Option<&EventTime>,
    written: Option<&EventTime>,
    operation: AccountOperation,
) -> Result<Map<String, Value>, AccountError> {
    let keys = start.map_or_else(SeriesClock::floating, |start| {
        SeriesClock::of_start(start, |name| known_zone(Some(name)))
    });
    let wire = written.map_or_else(SeriesClock::floating, wire_clock);
    let write_key = |key: OccurrenceKey| {
        keys.rekey(key, &wire).and_then(jmap_key).ok_or_else(|| {
            unsupported(
                operation,
                "a JMAP recurrence date key cannot be converted to the clock the event start is written in",
            )
        })
    };
    let mut overrides = Map::new();
    for date in &recurrence.rdate {
        let RecurrenceDate::Occurrence(key) = date else {
            return Err(unsupported(
                operation,
                "JMAP recurrenceOverrides cannot carry an RDATE period; an added occurrence has the series' own length",
            ));
        };
        overrides.insert(write_key(*key)?, Value::Object(Map::new()));
    }
    for key in &recurrence.exdate {
        let written = write_key(*key)?;
        if overrides
            .get(&written)
            .is_some_and(|entry| entry.get("excluded").is_none())
        {
            return Err(malformed_time(
                operation,
                "recurrence.exdate",
                format!("{key} is both added and excluded"),
            ));
        }
        overrides.insert(written, json!({ "excluded": true }));
    }
    Ok(overrides)
}

const RULE_OFF_CLOCK: &str = "JMAP cannot preserve this recurrence on its zoneless offset start: UTC changes the rule and the offset has no supported fixed time zone; supply an explicit time zone and compatible cutoff";

fn parsed_rule(
    recurrence: Option<&EventRecurrence>,
    operation: AccountOperation,
) -> Result<Option<bifrost_types::calendar::RecurrenceRule>, AccountError> {
    recurrence.map_or(Ok(None), |recurrence| {
        recurrence
            .parsed_rule()
            .map_err(|error| malformed_time(operation, "recurrence.rrule", error.to_string()))
    })
}

/// Refuse a written rule whose pattern does not generate the series start
/// the server will hold (`wire_start`, the JSCalendar `start` label on the
/// series clock). RFC 8984 s4.3.3.1 would add that start as an extra
/// occurrence, but the shared projection is RRULE plus DTSTART, which RFC
/// 5545 leaves undefined for such a pair and Graph expands without the
/// start: an Outlook user who asks for every Tuesday from a Monday start
/// does not expect a Monday meeting, and would get one here. A stored
/// series of that shape still reads; only a write that sends the rule is
/// refused, and a pattern the predicate cannot judge passes.
fn refuse_unsynchronized_rule(
    rule: &bifrost_types::calendar::RecurrenceRule,
    wire_start: Option<&str>,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let Some(start) = wire_start.and_then(|start| start.parse::<LocalDateTime>().ok()) else {
        return Ok(());
    };
    if rule.admits_start(start.civil(), is_all_day) == Some(false) {
        return Err(malformed_time(
            operation,
            "recurrence.rrule",
            "the recurrence rule does not generate the series start; move the start onto the pattern".into(),
        ));
    }
    Ok(())
}

/// Whether the default wire clock preserves the caller's rule.
fn rule_on_written_clock(
    rule: &bifrost_types::calendar::RecurrenceRule,
    start: &EventTime,
) -> bool {
    bifrost_types::calendar::recurrence_dates::rule_survives_rekey(
        rule,
        start,
        &SeriesClock::of_start(start, |name| known_zone(Some(name))),
        &wire_clock(start),
    )
}

/// An Outlook user expects a Monday meeting to stay on Monday's fixed-offset
/// clock when moving the start into Sunday UTC would change its rule.
fn start_on_written_clock(
    start: &EventTime,
    supplied: Option<&bifrost_types::calendar::RecurrenceRule>,
    retained: Option<&JmapCalendarEvent>,
    operation: AccountOperation,
) -> Result<EventTime, AccountError> {
    let supplied_off_clock = supplied.is_some_and(|rule| !rule_on_written_clock(rule, start));
    if !start_clock_moves(start) {
        return if supplied_off_clock {
            Err(unsupported(operation, RULE_OFF_CLOCK))
        } else {
            Ok(start.clone())
        };
    }
    let needs_fixed =
        supplied_off_clock || retained.is_some_and(|event| stored_rule_off_clock(event, start));
    if !needs_fixed {
        return Ok(start.clone());
    }
    let name = SeriesClock::of_start(start, |name| known_zone(Some(name)))
        .zone()
        .and_then(|zone| zone.to_fixed_offset().ok())
        .and_then(bifrost_types::calendar::recurrence_dates::fixed_offset_iana_name)
        .ok_or_else(|| unsupported(operation, RULE_OFF_CLOCK))?;
    Ok(start.clone().with_timezone(Some(name)))
}

/// An offset spelling that lands on the stored UTC pair keeps that series
/// clock. An Outlook user editing exclusions expects a Sunday rule to stay
/// on Sunday even when the supplied start spells the same instant as Monday.
fn keeps_utc_start(start: &EventTime, event: &JmapCalendarEvent, is_all_day: bool) -> bool {
    start_clock_moves(start)
        && is_all_day == event.show_without_time().unwrap_or(false)
        && event.property("timeZone").and_then(Value::as_str) == Some("Etc/UTC")
        && event
            .start()
            .and_then(|start| start.parse::<LocalDateTime>().ok())
            .map(|start| start.civil())
            == start.instant().map(|at| Offset::UTC.to_datetime(at))
}

/// A fixed-zone series saved with the same offset, wall clock and instant
/// keeps its stored clock even when the caller clears or replaces its rule.
fn fixed_start_echo(start: &EventTime, stored: &EventTime) -> bool {
    if start.timezone().is_some()
        || start.is_all_day()
        || stored.is_all_day()
        || wire_time_zone(start) == stored.timezone()
    {
        return false;
    }
    let Some(at) = start.instant() else {
        return false;
    };
    known_zone(stored.timezone()).is_some_and(|zone| {
        (zone.to_fixed_offset().is_ok() || zone.following(Timestamp::MIN).next().is_none())
            && stored.local_datetime() == start.local_datetime()
            && stored.resolved_instant() == Some(at)
    })
}

fn encode_shared_rule(
    rule: Option<&bifrost_types::calendar::RecurrenceRule>,
    written: Option<&EventTime>,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<Option<Value>, AccountError> {
    rule.map(|rule| {
        jmap_recurrence_rule(rule, written, is_all_day).ok_or_else(|| {
            unsupported(
                operation,
                "JMAP shared recurrence contains RRULE fields unsupported by the JSCalendar mapper",
            )
        })
    })
    .transpose()
}

#[cfg(test)]
pub(super) fn validate_shared_recurrence(
    recurrence: &EventRecurrence,
    start: Option<&EventTime>,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    let parsed = parsed_rule(Some(recurrence), operation)?;
    let written = start
        .map(|start| start_on_written_clock(start, parsed.as_ref(), None, operation))
        .transpose()?;
    encode_shared_rule(parsed.as_ref(), written.as_ref(), is_all_day, operation).map(|_| ())
}

#[cfg(test)]
pub(super) fn jmap_recurrence_rule_from_rrule(
    rrule: &str,
    start: Option<&EventTime>,
    is_all_day: bool,
) -> Option<Value> {
    jmap_recurrence_rule(&rrule.parse().ok()?, start, is_all_day)
}

/// The supported RRULE part set is exactly the match arms below: `FREQ`,
/// `INTERVAL`, `COUNT`, `UNTIL`, `BYDAY`, `BYMONTH`, `BYMONTHDAY`. Every
/// other part returns `None`, which the callers turn into a loud
/// `Unsupported` rather than a silently narrowed rule - a dropped `BYHOUR`
/// would hand the server a recurrence that expands to different occurrences
/// than the caller asked for, which is worse than a refusal.
///
/// This narrowness is an accepted state, not a gap awaiting a bug report.
/// Widening the set (and the inbound direction in
/// `rrule_from_jmap_recurrence_rule`, which must stay symmetric with it) is
/// tracked as deferred work in `reference/jmap/DEFERRED.md`; do not re-file
/// it as a defect. Anything added here needs its inbound counterpart in the
/// same change, or a round trip starts losing the new part.
fn jmap_recurrence_rule(
    parsed: &bifrost_types::calendar::RecurrenceRule,
    start: Option<&EventTime>,
    is_all_day: bool,
) -> Option<Value> {
    jmap_recurrence_rule_with_until(parsed, |until| {
        jmap_until_from_ical(until, start, is_all_day)
    })
}

fn jmap_recurrence_rule_with_until(
    parsed: &bifrost_types::calendar::RecurrenceRule,
    encode_until: impl Fn(RecurrenceUntil) -> Option<String>,
) -> Option<Value> {
    let mut object = Map::new();
    object.insert("@type".to_string(), json!("RecurrenceRule"));
    for (key, value) in parsed.parts() {
        match key.to_ascii_uppercase().as_str() {
            "FREQ" => {
                let frequency = value.to_ascii_lowercase();
                object.insert("frequency".to_string(), Value::String(frequency));
            }
            "INTERVAL" => {
                object.insert("interval".to_string(), json!(value.parse::<u64>().ok()?));
            }
            "COUNT" => {
                object.insert("count".to_string(), json!(value.parse::<u64>().ok()?));
            }
            "UNTIL" => {
                object.insert(
                    "until".to_string(),
                    Value::String(encode_until(parsed.until()?)?),
                );
            }
            "BYDAY" => {
                object.insert(
                    "byDay".to_string(),
                    Value::Array(jmap_by_day(parsed.by_day())),
                );
            }
            "BYMONTH" => {
                // RFC 8984 section 4.3.3 types byMonth as String[] (month
                // numbers as strings, optionally "L"-suffixed for leap
                // months). Emitting integers here fed spec-conforming
                // servers a shape they may reject.
                object.insert(
                    "byMonth".to_string(),
                    Value::Array(month_string_list(value)?),
                );
            }
            "BYMONTHDAY" => {
                object.insert("byMonthDay".to_string(), Value::Array(integer_list(value)?));
            }
            _ => return None,
        }
    }
    object
        .contains_key("frequency")
        .then_some(Value::Object(object))
}

pub(super) fn rrule_from_jmap_recurrence_rule(
    rule: &Value,
    start: &str,
    is_all_day: bool,
    timezone: Option<&str>,
) -> Result<Option<String>, &'static str> {
    let object = rule
        .as_object()
        .ok_or("JMAP recurrence rule is not an object")?;
    const SUPPORTED: &[&str] = &[
        "@type",
        "frequency",
        "interval",
        "count",
        "until",
        "byDay",
        "byMonth",
        "byMonthDay",
    ];
    if object.keys().any(|key| !SUPPORTED.contains(&key.as_str())) {
        return Err("JMAP recurrence rule contains an unsupported component");
    }
    let mut parts = Vec::new();
    let frequency = object
        .get("frequency")
        .and_then(Value::as_str)
        .ok_or("JMAP recurrence frequency is missing or invalid")?;
    parts.push(format!("FREQ={}", frequency.to_ascii_uppercase()));
    if let Some(interval) = object.get("interval") {
        parts.push(format!(
            "INTERVAL={}",
            interval
                .as_u64()
                .ok_or("JMAP recurrence interval is invalid")?
        ));
    }
    if let Some(count) = object.get("count") {
        parts.push(format!(
            "COUNT={}",
            count.as_u64().ok_or("JMAP recurrence count is invalid")?
        ));
    }
    if object.contains_key("count") && object.contains_key("until") {
        return Err("JMAP recurrence rule contains both count and until");
    }
    if let Some(until) = object.get("until") {
        parts.push(format!(
            "UNTIL={}",
            ical_until_from_jmap(
                until
                    .as_str()
                    .ok_or("JMAP recurrence until is not a string")?,
                start,
                is_all_day,
                timezone,
            )?
        ));
    }
    if let Some(by_day) = object.get("byDay") {
        parts.push(format!(
            "BYDAY={}",
            rrule_by_day(by_day).ok_or("JMAP recurrence byDay is invalid")?
        ));
    }
    if let Some(by_month) = object.get("byMonth") {
        parts.push(format!(
            "BYMONTH={}",
            rrule_month_list(by_month).ok_or("JMAP recurrence byMonth is invalid")?
        ));
    }
    if let Some(by_month_day) = object.get("byMonthDay") {
        parts.push(format!(
            "BYMONTHDAY={}",
            rrule_integer_list(by_month_day).ok_or("JMAP recurrence byMonthDay is invalid")?
        ));
    }
    let text = parts.join(";");
    text.parse::<bifrost_types::calendar::RecurrenceRule>()
        .map_err(|_| "JMAP recurrence rule is invalid")?;
    Ok(Some(text))
}

pub(super) fn jmap_until_from_ical(
    until: bifrost_types::calendar::RecurrenceUntil,
    start: Option<&EventTime>,
    is_all_day: bool,
) -> Option<String> {
    use bifrost_types::calendar::RecurrenceUntil;
    match until {
        RecurrenceUntil::Date(date) if is_all_day => Some(format!("{date}T00:00:00")),
        RecurrenceUntil::DateTime {
            date,
            hour,
            minute,
            second,
            utc,
        } if !is_all_day => {
            let time = civil::Time::new(
                i8::try_from(hour).ok()?,
                i8::try_from(minute).ok()?,
                i8::try_from(second).ok()?,
                0,
            )
            .ok()?;
            let datetime = date.to_datetime(time);
            if utc {
                // The wire `until` is a wall label the server resolves
                // compatibly (a fold takes the earlier pass). An instant in
                // the second pass of a fall-back hour has no label naming it:
                // its wall clock would resolve an hour early and cut the
                // meetings between, which an Outlook user set the cutoff to
                // keep. `None` refuses it; a first-pass instant reads back
                // exactly and is written.
                let timezone = TimeZone::get(wire_time_zone(start?)?).ok()?;
                let instant = Offset::UTC.to_timestamp(datetime).ok()?;
                let label = timezone.to_datetime(instant);
                (timezone.to_timestamp(label).ok()? == instant).then(|| label.to_string())
            } else {
                start.filter(|start| wire_time_zone(start).is_none())?;
                Some(datetime.to_string())
            }
        }
        _ => None,
    }
}

/// A cutoff must name an exact wall time on the series clock. A DATE
/// includes the entire local day, including occurrences with fractional times.
fn exact_partial_until(until: RecurrenceUntil, zone: Option<&str>) -> Option<String> {
    let zone = zone.map(TimeZone::get).transpose().ok()?;
    let local = match until {
        RecurrenceUntil::Date(date) => date.to_datetime(civil::Time::MAX),
        RecurrenceUntil::DateTime {
            date,
            hour,
            minute,
            second,
            utc,
        } => {
            let time = civil::Time::new(
                hour.try_into().ok()?,
                minute.try_into().ok()?,
                second.try_into().ok()?,
                0,
            )
            .ok()?;
            let label = date.to_datetime(time);
            if utc {
                zone.as_ref()?
                    .to_datetime(Offset::UTC.to_timestamp(label).ok()?)
            } else {
                label
            }
        }
        _ => return None,
    };
    if let Some(zone) = zone {
        zone.to_ambiguous_timestamp(local).unambiguous().ok()?;
    }
    Some(LocalDateTime::from_civil(local).ok()?.to_string())
}

pub(super) fn ical_until_from_jmap(
    value: &str,
    start: &str,
    is_all_day: bool,
    timezone: Option<&str>,
) -> Result<String, &'static str> {
    let until = value
        .parse::<LocalDateTime>()
        .map_err(|_| "JMAP recurrence until is not a LocalDateTime")?
        .civil();
    if until.time() == civil::Time::MAX {
        return Ok(until.date().strftime("%Y%m%d").to_string());
    }
    if until.subsec_nanosecond() != 0 {
        return Err("an RFC 5545 UNTIL cannot express fractional seconds");
    }
    if is_all_day || EventTime::from_observed(start, None).is_all_day() {
        if until.time() != civil::Time::MIN {
            return Err("an all-day JMAP recurrence until must be midnight");
        }
        return Ok(until.date().strftime("%Y%m%d").to_string());
    }
    if let Some(timezone) = timezone {
        let timezone = TimeZone::get(timezone)
            .map_err(|_| "JMAP event timeZone is unknown; recurrence until cannot be normalized")?;
        let instant = timezone
            .to_timestamp(until)
            .map_err(|_| "JMAP recurrence until is ambiguous or invalid in the event timeZone")?;
        return Ok(Offset::UTC
            .to_datetime(instant)
            .strftime("%Y%m%dT%H%M%SZ")
            .to_string());
    }
    Ok(until.strftime("%Y%m%dT%H%M%S").to_string())
}

pub(super) fn jmap_by_day(days: &[bifrost_types::calendar::RecurrenceDay]) -> Vec<Value> {
    days.iter()
        .map(|day| {
            use jiff::civil::Weekday::*;
            let name = match day.weekday {
                Monday => "mo",
                Tuesday => "tu",
                Wednesday => "we",
                Thursday => "th",
                Friday => "fr",
                Saturday => "sa",
                Sunday => "su",
            };
            let mut object = Map::new();
            object.insert("@type".into(), json!("NDay"));
            object.insert("day".into(), json!(name));
            if let Some(ordinal) = day.ordinal {
                object.insert("nthOfPeriod".into(), json!(ordinal));
            }
            Value::Object(object)
        })
        .collect()
}

pub(super) fn integer_list(value: &str) -> Option<Vec<Value>> {
    value
        .split(',')
        .map(|item| Some(json!(item.parse::<i64>().ok()?)))
        .collect()
}

/// RRULE `BYMONTH=6,12` -> JSCalendar `byMonth: ["6", "12"]`. Validated as
/// integers (RRULE months are numeric), emitted as the String[] RFC 8984
/// section 4.3.3 requires.
pub(super) fn month_string_list(value: &str) -> Option<Vec<Value>> {
    value
        .split(',')
        .map(|item| Some(Value::String(item.parse::<i64>().ok()?.to_string())))
        .collect()
}

/// JSCalendar `byMonth` -> RRULE `BYMONTH` list. RFC 8984 types the entries
/// as strings ("6", "12", optionally "L"-suffixed for leap months); an "L"
/// suffix has no RRULE representation and is refused rather than silently
/// dropped. Bare integers are also accepted - bifrost's own write side
/// emitted them until the RFC shape landed, and lenient reads keep such
/// events convertible.
pub(super) fn rrule_month_list(value: &Value) -> Option<String> {
    value
        .as_array()?
        .iter()
        .map(|item| {
            if let Some(number) = item.as_i64() {
                return Some(number.to_string());
            }
            let text = item.as_str()?;
            text.parse::<i64>().ok().map(|number| number.to_string())
        })
        .collect::<Option<Vec<_>>>()
        .map(|items| items.join(","))
}

pub(super) fn rrule_by_day(value: &Value) -> Option<String> {
    let days = value.as_array()?;
    days.iter()
        .map(|day| {
            let object = day.as_object()?;
            if object
                .keys()
                .any(|key| !["@type", "day", "nthOfPeriod"].contains(&key.as_str()))
            {
                return None;
            }
            let day = object.get("day")?.as_str()?;
            if day.len() != 2 {
                return None;
            }
            let prefix = match object.get("nthOfPeriod") {
                Some(nth) => nth.as_i64()?.to_string(),
                None => String::new(),
            };
            Some(format!("{}{}", prefix, day.to_ascii_uppercase()))
        })
        .collect::<Option<Vec<_>>>()
        .map(|days| days.join(","))
}

pub(super) fn rrule_integer_list(value: &Value) -> Option<String> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_i64().map(|item| item.to_string()))
        .collect::<Option<Vec<_>>>()
        .map(|items| items.join(","))
}

pub(super) fn participants_from_attendees(
    attendees: &[EventAttendee],
) -> Result<Map<String, Value>, &'static str> {
    attendees
        .iter()
        .enumerate()
        .map(|(index, attendee)| Ok((format!("p{index}"), new_participant(attendee)?)))
        .collect()
}

/// An Outlook user who copies a recipient for information only expects them
/// not to be asked for a reply; every other invitee is.
fn expects_reply(role: AttendeeRole) -> bool {
    role != AttendeeRole::Informational
}

fn new_participant(attendee: &EventAttendee) -> Result<Value, &'static str> {
    let mut value = Map::new();
    value.insert("@type".into(), json!("Participant"));
    write_participant_address(&mut value, &attendee.address)?;
    if let Some(name) = &attendee.name {
        value.insert("name".into(), json!(name));
    }
    value.insert(
        "participationStatus".into(),
        json!(rsvp_value(attendee.status)),
    );
    value.insert(
        "expectReply".into(),
        Value::Bool(expects_reply(attendee.role)),
    );
    if let Some(roles) = roles_from_attendee(attendee.role) {
        value.insert("roles".into(), Value::Object(roles));
    }
    Ok(Value::Object(value))
}

fn participants_from_event_create(event: &EventCreate) -> Result<Map<String, Value>, &'static str> {
    let mut participants = participants_from_attendees(&event.attendees)?;
    if let Some(organizer) = &event.organizer {
        let address = attendee_calendar_address(&organizer.address)?;
        let mut matches = event.attendees.iter().enumerate().filter(|(_, attendee)| {
            attendee_calendar_address(&attendee.address)
                .is_ok_and(|attendee| same_calendar_address(&address, &attendee))
        });
        let mut value = Map::new();
        if let Some((index, _)) = matches.next() {
            if matches.next().is_some() {
                return Err("JMAP event create matches multiple attendees to the organizer");
            }
            // Outlook users expect one scheduling identity with the organizer's
            // ownership and the attendee's participation details.
            if let Some(Value::Object(attendee)) = participants.remove(&format!("p{index}")) {
                value = attendee;
            }
        }
        value.insert("@type".into(), json!("Participant"));
        write_participant_address(&mut value, &organizer.address)?;
        if let Some(name) = &organizer.name {
            value.insert("name".into(), json!(name));
        }
        let mut roles = match value.remove("roles") {
            Some(Value::Object(roles)) => roles,
            _ => Map::new(),
        };
        roles.insert("owner".into(), Value::Bool(true));
        value.insert("roles".into(), Value::Object(roles));
        participants.insert("owner".into(), Value::Object(value));
    }
    Ok(participants)
}

pub(super) fn roles_from_attendee(role: AttendeeRole) -> Option<Map<String, Value>> {
    let role = match role {
        AttendeeRole::Required => "attendee",
        AttendeeRole::Optional => "optional",
        AttendeeRole::Resource => "resource",
        AttendeeRole::Chair => "chair",
        AttendeeRole::Informational => "informational",
        _ => return None,
    };
    let mut roles = Map::new();
    roles.insert(role.to_string(), Value::Bool(true));
    Some(roles)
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
    .remove(b':')
    .remove(b'@');

fn mailto_calendar_address(email: &str) -> String {
    format!(
        "mailto:{}",
        percent_encoding::utf8_percent_encode(email, MAILTO_ENCODE)
    )
}

fn write_participant_address(
    value: &mut Map<String, Value>,
    address: &CalendarAddress,
) -> Result<(), &'static str> {
    // The shared address is the only scheduling destination the caller gives
    // us. An Outlook user expects invitations to reach that mailbox, or the
    // calendar user a non-mailbox URI names; a URI is never written as email.
    if let CalendarAddress::Email(email) = address {
        value.insert("email".into(), json!(email));
    }
    value.insert(
        "calendarAddress".into(),
        json!(attendee_calendar_address(address)?),
    );
    Ok(())
}

fn mailto_email(address: &str) -> Option<std::borrow::Cow<'_, str>> {
    let (scheme, target) = address.split_once(':')?;
    let mailbox = target
        .split_once('?')
        .map_or(target, |(mailbox, _)| mailbox);
    if !scheme.eq_ignore_ascii_case("mailto")
        || target.contains('#')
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
    Some(email)
}

/// The scheduling identity of a stored participant. JSCalendar makes
/// `calendarAddress` the identity and `email` contact information, and the
/// two may differ: an Outlook user expects invitations to keep reaching the
/// address the server schedules, never a contact mailbox beside it. So a
/// present `calendarAddress` decides: a single-mailbox `mailto:` is
/// [`CalendarAddress::Email`], another valid URI is [`CalendarAddress::Uri`],
/// and an unusable one projects nothing (the participant stays in the stored
/// map, untouched by attendee edits) rather than falling back to `email`.
/// Only a participant with no scheduling address projects its `email`, as
/// every email-only participant always has.
fn participant_address(
    entry: &Map<String, Value>,
) -> Result<Option<CalendarAddress>, &'static str> {
    let email = match entry.get("email") {
        Some(Value::String(email)) if !email.is_empty() => Some(email),
        None | Some(Value::Null | Value::String(_)) => None,
        Some(_) => return Err("JMAP participant email is not a string"),
    };
    Ok(match entry.get("calendarAddress") {
        None | Some(Value::Null) => email.map(|email| CalendarAddress::Email(email.clone())),
        Some(Value::String(address)) => scheduling_address(address),
        Some(_) => None,
    })
}

/// A `mailto:` with header fields projects as its one mailbox, so a copy
/// writes the bare `mailto:` and leaves `?subject=` and its kin behind: they
/// tell a mail composer what to write, not who is invited, and the shared
/// identity is the mailbox (see [`CalendarAddress`]). An edit still matches
/// the stored row by that mailbox and keeps its stored spelling; RSVP
/// identity checks compare the full URI and are a separate rule.
/// Likewise a contact `email` beside a non-mailbox `calendarAddress` is not
/// projected, and a copy writes the URI alone.
fn scheduling_address(address: &str) -> Option<CalendarAddress> {
    if let Some(mailbox) = mailto_email(address) {
        Some(CalendarAddress::Email(mailbox.into_owned()))
    } else {
        bifrost_types::is_scheduling_uri(address).then(|| CalendarAddress::Uri(address.to_owned()))
    }
}

/// The `calendarAddress` an attendee is scheduled at.
fn attendee_calendar_address(address: &CalendarAddress) -> Result<String, &'static str> {
    match address {
        CalendarAddress::Email(email) => Ok(mailto_calendar_address(email)),
        CalendarAddress::Uri(uri) if bifrost_types::is_scheduling_uri(uri) => Ok(uri.clone()),
        _ => Err("JMAP attendee scheduling address is not a valid URI"),
    }
}

pub(super) fn same_attendee_echo(a: &EventAttendee, b: &EventAttendee) -> bool {
    a.name == b.name
        && a.role == b.role
        && a.status == b.status
        && (a.address == b.address
            || match (
                attendee_calendar_address(&a.address),
                attendee_calendar_address(&b.address),
            ) {
                (Ok(a), Ok(b)) => same_calendar_address(&a, &b),
                _ => false,
            })
}

/// Whether a stored participant is the calendar user `address` names: by its
/// `calendarAddress` when it has one, by its `email` only when it has none.
fn participant_is(entry: &Map<String, Value>, address: &CalendarAddress, target: &str) -> bool {
    match entry.get("calendarAddress") {
        Some(Value::String(stored)) => {
            same_calendar_address(target, stored)
                || matches!(
                    (address, mailto_email(stored)),
                    (CalendarAddress::Email(email), Some(mailbox)) if *email == mailbox
                )
        }
        None | Some(Value::Null) => match address {
            CalendarAddress::Email(email) => entry
                .get("email")
                .and_then(Value::as_str)
                .is_some_and(|stored| stored.eq_ignore_ascii_case(email)),
            _ => false,
        },
        // A malformed scheduling address is not absent: the participant is
        // hidden from the projection and never matched by its contact email.
        Some(_) => false,
    }
}

/// The shared attendee a stored participant projects as, or `None` when it
/// stays outside the projection (kept untouched by attendee edits).
///
/// A mailbox participant with roles or a status the shared model cannot
/// carry fails the read, as it always has. A URI participant with them is
/// left out instead: such participants were outside the projection before
/// URI identities were modelled, and an Outlook user expects the rest of the
/// meeting to stay readable rather than lose it to one exotic invitee.
fn projected_attendee(object: &Map<String, Value>) -> Result<Option<EventAttendee>, &'static str> {
    let Some(address) = participant_address(object)? else {
        return Ok(None);
    };
    let fields = attendee_role(object.get("roles")).and_then(|role| {
        rsvp_status(object.get("participationStatus").and_then(Value::as_str))
            .map(|status| (role, status))
    });
    let (role, status) = match (fields, &address) {
        (Ok(fields), _) => fields,
        (Err(_), CalendarAddress::Uri(_)) => return Ok(None),
        (Err(message), _) => return Err(message),
    };
    Ok(Some(EventAttendee {
        address,
        name: object
            .get("name")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        role,
        status,
    }))
}

pub(super) fn attendees(
    participants: Option<&Map<String, Value>>,
) -> Result<Vec<EventAttendee>, &'static str> {
    let mut attendees = Vec::new();
    for object in participants
        .into_iter()
        .flat_map(Map::values)
        .filter_map(Value::as_object)
    {
        if let Some(attendee) = projected_attendee(object)? {
            attendees.push(attendee);
        }
    }
    Ok(attendees)
}

const PROJECTED_PARTICIPANT_ROLES: [&str; 7] = [
    "chair",
    "owner",
    "required",
    "optional",
    "resource",
    "attendee",
    "informational",
];

pub(super) fn attendee_role(value: Option<&Value>) -> Result<AttendeeRole, &'static str> {
    let Some(roles) = value.and_then(Value::as_object) else {
        return Ok(AttendeeRole::Unknown);
    };
    if roles.iter().any(|(role, enabled)| {
        enabled.as_bool() == Some(true) && !PROJECTED_PARTICIPANT_ROLES.contains(&role.as_str())
    }) {
        return Err("JMAP participant has an unsupported role");
    }
    Ok(
        if role_enabled(roles, "chair") || role_enabled(roles, "owner") {
            AttendeeRole::Chair
        } else if role_enabled(roles, "required") {
            AttendeeRole::Required
        } else if role_enabled(roles, "optional") {
            AttendeeRole::Optional
        } else if role_enabled(roles, "resource") {
            AttendeeRole::Resource
        } else if role_enabled(roles, "attendee") {
            AttendeeRole::Required
        } else if role_enabled(roles, "informational") {
            AttendeeRole::Informational
        } else {
            AttendeeRole::Unknown
        },
    )
}

pub(super) fn role_enabled(roles: &Map<String, Value>, role: &str) -> bool {
    roles.get(role).and_then(Value::as_bool).unwrap_or(false)
}

pub(super) fn organizer(
    organizer_address: Option<&str>,
    participants: Option<&Map<String, Value>>,
) -> Option<EventOrganizer> {
    let objects = participants
        .into_iter()
        .flat_map(Map::values)
        .filter_map(Value::as_object);
    let name = |object: &Map<String, Value>| {
        object
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned)
    };

    // Outlook users expect the address that receives scheduling replies.
    // A separate owner row may name someone entitled to edit the meeting.
    if let Some(uri) = organizer_address
        && let Some(address) = scheduling_address(uri)
    {
        let name = objects
            .filter(|object| participant_is(object, &address, uri))
            .find_map(name);
        return Some(EventOrganizer { address, name });
    }

    // Legacy events identify the organizer by an enabled owner role.
    objects
        .filter(|object| is_owner(object))
        .find_map(|object| {
            Some(EventOrganizer {
                address: participant_address(object).ok().flatten()?,
                name: name(object),
            })
        })
}

/// Project JSCalendar `alerts` into `EventReminder`s. Each alert's
/// `trigger` is either an `OffsetTrigger` (relative to the event start or
/// end) or an `AbsoluteTrigger` (a UTC instant); the alert `action`
/// (`display` / `email`) is carried through uppercased.
pub(super) fn reminders_from_alerts(alerts: Option<&Map<String, Value>>) -> Vec<EventReminder> {
    alerts
        .into_iter()
        .flat_map(Map::values)
        .filter_map(reminder_from_alert)
        .collect()
}

pub(super) fn reminder_from_alert(value: &Value) -> Option<EventReminder> {
    let alert = value.as_object()?;
    let trigger = alert.get("trigger").and_then(Value::as_object)?;
    let action = alert
        .get("action")
        .and_then(Value::as_str)
        .map(str::to_ascii_uppercase);
    let trigger = match trigger.get("@type").and_then(Value::as_str) {
        Some("AbsoluteTrigger") => {
            ReminderTrigger::absolute(trigger.get("when").and_then(Value::as_str)?)
        }
        // OffsetTrigger is the default when @type is absent.
        _ => {
            let offset = trigger.get("offset").and_then(Value::as_str)?;
            let relative_to = match trigger.get("relativeTo").and_then(Value::as_str) {
                Some("end") => ReminderRelativeTo::End,
                _ => ReminderRelativeTo::Start,
            };
            ReminderTrigger::relative(offset, relative_to)
        }
    };
    Some(EventReminder { trigger, action })
}

pub(super) fn first_location(locations: Option<&Map<String, Value>>) -> Option<String> {
    locations
        .and_then(|locations| locations.values().next())
        .and_then(Value::as_object)
        .and_then(|location| location.get("name"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

pub(super) fn single_location(value: &str) -> Map<String, Value> {
    let mut location = Map::new();
    location.insert("@type".to_string(), json!("Location"));
    location.insert("name".to_string(), json!(value));
    let mut locations = Map::new();
    locations.insert("loc1".to_string(), Value::Object(location));
    locations
}

pub(super) fn is_blank_time(time: &EventTime) -> bool {
    time.is_unspecified()
}

/// The shapes of event time this crate maps onto JSCalendar.
pub(super) enum Moment {
    /// A bare date (`2026-06-02`).
    Date(civil::Date),
    /// A zoneless date-time (`2026-06-02T10:00:00`).
    Local(civil::DateTime),
    /// A UTC or offset date-time (`2026-06-02T10:00:00Z`, `...+02:00`).
    Instant(Timestamp),
}

impl Moment {
    /// The calendar date the value falls on, used for all-day arithmetic.
    fn date(&self) -> civil::Date {
        match self {
            Self::Date(date) => *date,
            Self::Local(datetime) => datetime.date(),
            Self::Instant(instant) => Offset::UTC.to_datetime(*instant).date(),
        }
    }
}

pub(super) fn moment(time: &EventTime) -> Option<Moment> {
    match time.kind() {
        EventTimeKind::Date(date) => Some(Moment::Date(date)),
        EventTimeKind::Floating(local) | EventTimeKind::Zoned(local) => Some(Moment::Local(local)),
        EventTimeKind::Offset(instant) => Some(Moment::Instant(instant)),
        _ => None,
    }
}

/// Parse one event bound, refusing anything this crate cannot map. An empty
/// value is refused as its own case: JSCalendar `start` is a mandatory
/// LocalDateTime, and the shared model's empty time is what a provider
/// projects for "did not say" (this crate's own read path produces one when a
/// server omits `start`), so a consumer echoing it back would send
/// `start: ""`. An all-day event accepts only a bare date or a zoneless
/// date-time, since its wire form is midnight on the date.
pub(super) fn parse_time(
    time: &EventTime,
    field: &'static str,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<Moment, AccountError> {
    if is_blank_time(time) {
        return Err(malformed_time(
            operation,
            field,
            format!("JMAP calendar event `{field}` must not be empty"),
        ));
    }
    match moment(time) {
        Some(Moment::Instant(_)) if is_all_day => Err(malformed_time(
            operation,
            field,
            format!("JMAP all-day event `{field}` must be a date or a zoneless date-time"),
        )),
        Some(moment) => Ok(moment),
        None => Err(malformed_time(
            operation,
            field,
            format!(
                "JMAP calendar event `{field}` is not a date, a local date-time or an RFC 3339 date-time"
            ),
        )),
    }
}

/// Validate an event `start` on its own. Refused before any request, as
/// `Request(Malformed)` naming `start`.
pub(super) fn validate_start(
    start: Option<&EventTime>,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if let Some(start) = start {
        parse_time(start, "start", is_all_day, operation)?;
    }
    Ok(())
}

/// The JSCalendar `duration` for a shared start and (exclusive) end.
///
/// Both bounds must parse and the end must not precede the start; anything
/// else is `Request(Malformed)` naming the offending field. There is no
/// fallback duration: a zero-length event is never written for a time this
/// crate could not read.
#[cfg(test)]
pub(super) fn event_duration(
    start: &EventTime,
    end: &EventTime,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<CalendarDuration, AccountError> {
    duration_on_written_clock(start, start, end, is_all_day, operation)
}

fn duration_on_written_clock(
    start: &EventTime,
    written: &EventTime,
    end: &EventTime,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<CalendarDuration, AccountError> {
    let start_time = resolve_bound(start.clone());
    let effective_start = start.converted(is_all_day);
    let effective_end = end.converted(is_all_day);
    let start = parse_time(start, "start", is_all_day, operation)?;
    let end_moment = parse_time(end, "end", is_all_day, operation)?;
    let before_start = || {
        malformed_time(
            operation,
            "end",
            "JMAP calendar event `end` is before `start`".to_string(),
        )
    };
    let days = |start: civil::Date, end: civil::Date| {
        let days = (end - start).get_days();
        if days < 0 {
            return Err(before_start());
        }
        // `EventTime`'s all-day end is exclusive, so the JSCalendar
        // duration is exactly end - start days (a single all-day event,
        // start D / end D+1, is P1D).
        format!("P{days}D")
            .parse::<CalendarDuration>()
            .map_err(|error| malformed_time(operation, "end", error.into()))
    };
    if is_all_day {
        if start_time.instant().is_none() && end.instant().is_none() {
            effective_start
                .validate_end(&effective_end)
                .map_err(|_| same_domain(operation))?;
        }
        return days(start.date(), end_moment.date());
    }
    let render = |days: i64, elapsed: jiff::SignedDuration| {
        if elapsed.is_negative() {
            return Err(before_start());
        }
        let seconds = elapsed.as_secs();
        let fraction = elapsed.subsec_nanos();
        let day_part = if days > 0 {
            format!("{days}D")
        } else {
            String::new()
        };
        let text = if days > 0 && elapsed.is_zero() {
            format!("P{day_part}")
        } else if fraction == 0 {
            format!("P{day_part}T{seconds}S")
        } else {
            // RFC 8984 fractional seconds carry no trailing zeros.
            let digits = format!("{fraction:09}");
            format!("P{day_part}T{seconds}.{}S", digits.trim_end_matches('0'))
        };
        text.parse::<CalendarDuration>()
            .map_err(|error| malformed_time(operation, "end", error.into()))
    };
    let out_of_range = || {
        malformed_time(
            operation,
            "end",
            "JMAP calendar event time is outside the representable range".to_string(),
        )
    };
    // RFC 8984 section 1.4.6, the inverse of `local_end`: as many whole days
    // as land the written start's wall clock, resolved in `zone`, at or
    // before the end, then the exact time that remains. Subtracting the two
    // wall clocks as if both were UTC would make an overnight event across a
    // DST change an hour long or short on the server. Without a zone the
    // arithmetic is civil (both clocks read at UTC).
    let local = |start: civil::DateTime, end_at: Timestamp, zone: Option<&TimeZone>| {
        let anchor = |days: i64| {
            let wall = start.checked_add(Span::new().try_days(days).ok()?).ok()?;
            resolve_wall(wall, zone)
        };
        let start_at = anchor(0).ok_or_else(out_of_range)?;
        if end_at < start_at {
            return Err(before_start());
        }
        // The search only counts down, so it is seeded above any answer: a
        // day anchor never lands more than a day and a bit of zone shift
        // (a gap, a fold, a differing end zone) away from the elapsed time,
        // so elapsed whole days plus two always bounds it.
        let elapsed_days = end_at.duration_since(start_at).as_secs() / 86_400;
        let mut days = elapsed_days.saturating_add(2);
        let anchor_at = loop {
            match anchor(days) {
                Some(at) if at <= end_at => break at,
                _ if days > 0 => days -= 1,
                _ => break start_at,
            }
        };
        render(days, end_at.duration_since(anchor_at))
    };
    // Two explicit instants are exact seconds, whatever the zones: the
    // writer refuses a start its wire clock cannot carry.
    if let (Moment::Instant(start_at), Moment::Instant(end_at)) = (&start, &end_moment) {
        effective_start
            .validate_end(&effective_end)
            .map_err(|_| same_domain(operation))?;
        return render(0, end_at.duration_since(*start_at));
    }
    if let (Moment::Date(start), Moment::Date(end)) = (&start, &end_moment) {
        effective_start
            .validate_end(&effective_end)
            .map_err(|_| same_domain(operation))?;
        return days(*start, *end);
    }
    if matches!(start, Moment::Date(_)) || matches!(end_moment, Moment::Date(_)) {
        return Err(malformed_time(
            operation,
            "end",
            "JMAP calendar event `start` and `end` must use the same time shape".to_string(),
        ));
    }
    // The start goes on the wire as a wall clock in `wire_time_zone`; that
    // clock, in that zone, is what the server measures the duration from.
    let (start_wall, _) = jmap_time_from_shared(&resolve_bound(written.clone()), false, operation)?;
    let start_wall = start_wall.civil();
    let named = |time: &EventTime| {
        time.timezone()
            .filter(|zone| !zone.is_empty())
            .map(str::to_owned)
    };
    let start_zone = wire_time_zone(written)
        .filter(|zone| !zone.is_empty())
        .map(str::to_owned);
    // JSCalendar has one `timeZone` per event, so an end that names no zone
    // of its own is read in the zone the start names. Only a zone the start
    // names: the UTC or fixed-offset zone selected for a zoneless explicit
    // start cannot supply a clock for an unanchored end.
    let end_zone = named(end).or_else(|| named(&start_time));
    let zone = known_zone(start_zone.as_deref());
    let end_time = resolve_bound(match named(end) {
        Some(_) => end.clone(),
        None => end.clone().with_timezone(end_zone.clone()),
    });
    // A real time basis on both sides: the start in a zone the tz database
    // knows, the end an explicit instant or a wall clock resolved in its
    // zone (a fall-back end keeps the pass its read attached).
    if let (Some(zone), Some(end_at)) = (zone.as_ref(), end_time.resolved_instant()) {
        return local(start_wall, end_at, Some(zone));
    }
    // Both bounds carry instants some provider resolved in a zone the tz
    // database here lacks: exact seconds land the server on the same end
    // whatever that zone's rules, where wall-clock arithmetic would not (a
    // fall-back end would read as before its start).
    if start_zone == end_zone
        && let (Some(start_at), Some(end_at)) =
            (start_time.resolved_instant(), end_time.resolved_instant())
    {
        return render(0, end_at.duration_since(start_at));
    }
    // A shared civil basis: both floating, or both in the same zone nobody
    // knows, where each value keeps its own wall clock. Anything else (a
    // floating start with a zoned end, or a known zone measured against an
    // unknown one) has no common clock, and a duration derived from it
    // would be invented.
    if start_zone == end_zone
        && zone.is_none()
        && (start_zone.is_some() || end_time.instant().is_none())
    {
        let end_wall = end_time.local_datetime().ok_or_else(out_of_range)?;
        let end_at = resolve_wall(end_wall, None).ok_or_else(out_of_range)?;
        return local(start_wall, end_at, None);
    }
    let message = if start_zone.is_none() && end_time.instant().is_none() {
        "JMAP calendar event `end` names a time zone but `start` is floating"
    } else {
        "JMAP calendar event `start` and `end` have no common time basis"
    };
    Err(malformed_time(operation, "end", message.to_string()))
}

fn same_domain(operation: AccountOperation) -> AccountError {
    malformed_time(
        operation,
        "end",
        "JMAP calendar event end must follow start in the same time domain".to_string(),
    )
}

pub(super) fn shared_time_from_jmap(value: &str, is_all_day: bool) -> String {
    if is_all_day {
        return EventTime::from_observed(value, None)
            .converted(true)
            .value()
            .to_owned();
    }
    // A JSCalendar LocalDateTime is a wall clock, never an instant: the
    // caller pairs it with the event `timeZone`, so it projects `Zoned`
    // with a zone and `Floating` without one. Anchoring it to UTC here
    // would move a zoned event by its whole offset and make a floating
    // 09:00 show at the UTC hour; an Outlook user expects 09:00.
    value.to_string()
}

/// The JSCalendar `start` LocalDateTime for a shared event time.
///
/// The value is parsed here rather than trusted to a prior `validate_start`,
/// so no caller can put raw, unparsed text on the wire: an empty or
/// unparseable time is `Request(Malformed)` naming `start`.
pub(super) fn jmap_time_from_shared(
    time: &EventTime,
    is_all_day: bool,
    operation: AccountOperation,
) -> Result<(LocalDateTime, Option<String>), AccountError> {
    let wall = match parse_time(time, "start", is_all_day, operation)? {
        // JSCalendar has no DATE type: RFC 8984 `start` is always a
        // LocalDateTime, and an all-day event is midnight on its date with
        // `showWithoutTime` carrying the all-day sense. Writing the shared
        // bare DATE straight through emits a value no conforming server
        // accepts, and only reads back because our own read path truncates
        // the same way.
        Moment::Date(date) => date.to_datetime(civil::Time::MIN),
        // A zoned start that carries the second pass of a fall-back hour is
        // refused for the reason an explicit one is (`instant_wall`).
        Moment::Local(_) if wall_clock_loses_instant(time) => {
            return Err(unsupported(operation, REPEATED_HOUR_START));
        }
        Moment::Local(datetime) => datetime,
        Moment::Instant(instant) => instant_wall(time, instant, operation)?,
    };
    let start = LocalDateTime::from_civil(wall)
        .map_err(|error| malformed_time(operation, "start", error.into()))?;
    Ok((start, wire_time_zone(time).map(str::to_owned)))
}

/// The JSCalendar `timeZone` written beside `start`.
///
/// An explicit instant with no zone annotation is written in `Etc/UTC`: the
/// wire `start` is a wall clock, and leaving `timeZone` null would make a
/// `09:00+01:00` meeting floating, shown at 09:00 in every viewer's zone, when
/// an Outlook user expects it at the instant they set. Every other start keeps
/// its own annotation. The recurrence `UNTIL` conversion reads the zone
/// through here too, so it is taken in the clock the series is written in.
pub(super) fn wire_time_zone(start: &EventTime) -> Option<&str> {
    match start.timezone() {
        None if start.instant().is_some() => Some("Etc/UTC"),
        zone => zone,
    }
}

/// The wall clock an explicit-instant `start` is written as, in the zone
/// `wire_time_zone` sends beside it, so the server resolves the same instant.
///
/// A known zone takes the instant's wall clock in that zone, whatever numeric
/// offset the value was spelled in: writing the value's own clock under a zone
/// whose offset differs at that instant would move the meeting. JSCalendar
/// resolves a repeated wall clock to its earlier instant, so a start in the
/// second pass of a fall-back hour cannot be written in its zone and is
/// refused; rewriting it in UTC instead would silently drop the zone the
/// series recurs in. An unknown zone name is kept with the value's own wall
/// clock, the only clock the caller stated, matching the wall-clock arithmetic
/// unknown zones get elsewhere. No zone means UTC.
const REPEATED_HOUR_START: &str = "JMAP calendar event `start` falls in the repeated hour of a daylight-saving change in its time zone; JSCalendar resolves that wall clock to the earlier hour";

fn instant_wall(
    time: &EventTime,
    instant: Timestamp,
    operation: AccountOperation,
) -> Result<civil::DateTime, AccountError> {
    match time.timezone() {
        None => Ok(Offset::UTC.to_datetime(instant)),
        Some(name) => {
            let Some(zone) = known_zone(Some(name)) else {
                return Ok(time.local_datetime().expect("parsed offset wall clock"));
            };
            let wall = zone.to_datetime(instant);
            if resolve_wall(wall, Some(&zone)) != Some(instant) {
                return Err(unsupported(operation, REPEATED_HOUR_START));
            }
            Ok(wall)
        }
    }
}

/// Whether writing `start` moves it off the clock the caller's keys are on:
/// a zoneless explicit instant whose own offset is not UTC, written in
/// `Etc/UTC` (`wire_time_zone`). A start that names a zone is on that zone's
/// clock however its instant is spelled: the zone is the clock its supplied
/// keys are read on (`SeriesClock::of_start`) and the clock it is written in,
/// so `10:00+01:00` annotated `Etc/UTC` is the same write as `09:00+00:00`
/// annotated `Etc/UTC`, and the spelled offset proves nothing about which
/// clock the caller means kept keys on.
fn start_clock_moves(start: &EventTime) -> bool {
    if start.timezone().is_some_and(|name| !name.is_empty()) {
        return false;
    }
    let Some(instant) = start.instant() else {
        return false;
    };
    Some(Offset::UTC.to_datetime(instant)) != start.local_datetime()
}

/// Refuse an update that moves the series' written `start` or `timeZone`
/// while the series KEEPS stored recurrence data written on the old clock.
///
/// Judged on the encoded `patch`, the values that will actually reach the
/// server: a member the patch omits keeps its stored value, an explicit
/// `null` clears it. A start that lands on the stored pair passes however
/// the caller spelled it (`09:00+01:00` annotated `Etc/UTC` over a stored
/// `08:00 Etc/UTC` start changes nothing), and so does a `showWithoutTime`
/// toggle that leaves the start alone, unless a kept rule that read before
/// it would no longer read after it.
///
/// Keys the write supplies are on the clock of the start the caller spelled
/// (the shared rule) and are rekeyed onto the written clock
/// (`recurrence_overrides_from_shared`), so a restated recurrence passes.
/// Data the write leaves stored is another matter: a JSCalendar override key
/// and a rule's `until` are LocalDateTimes on the stored series' clock, and
/// nothing in the write says what the caller means them to name once the
/// series moves. A `09:00 Europe/Paris` series moved to `10:00` (or to
/// `10:00 America/New_York`) keeps a `09:00` exclusion that names no
/// occurrence any more, so the cancelled meeting comes back; an `until` at
/// `09:00` on its last day drops the last meeting. Shifting every key by the
/// start's delta is a guess too: keys are not all occurrence-aligned (an
/// added date at its own time, a date move under `byDay`), and a uniform
/// shift can turn a deliberate extra meeting into a different one. An
/// Outlook user moving a series expects its exceptions to stay attached to
/// the meetings they were made on, which only the caller can say, so the
/// write is refused and the caller restates the recurrence on the new clock.
/// The refusal rests on that ambiguity, not on every kept key being orphaned,
/// so a date-only move is refused the same way. `excludedRecurrenceRules`,
/// which the shared model does not carry, stays stored even when the
/// recurrence is restated and refuses the move either way.
///
/// An undecodable kept rule also refuses a zoneless offset move that would
/// need a UTC-equivalence proof.
pub(super) fn refuse_rekeyed_overrides(
    patch: &CalendarEventPatch,
    start: Option<&EventTime>,
    supplied: Option<&EventRecurrence>,
    stored: &JmapCalendarEvent,
    operation: AccountOperation,
) -> Result<(), AccountError> {
    fn effective_value<'a>(
        patch: &'a CalendarEventPatch,
        stored: &'a JmapCalendarEvent,
        name: &str,
    ) -> Option<&'a Value> {
        match patch.properties.get(name) {
            Some(Value::Null) => None,
            Some(written) => Some(written),
            None => stored.property(name).filter(|value| !value.is_null()),
        }
    }
    let effective = |name: &str| effective_value(patch, stored, name);
    let wall = |value: Option<&Value>| {
        value.and_then(Value::as_str).map(|text| {
            text.parse::<LocalDateTime>()
                .map(|value| value.civil())
                .ok()
        })
    };
    fn zone(value: Option<&Value>) -> Option<&str> {
        value.and_then(Value::as_str)
    }
    let stored_start = stored.property("start").filter(|value| !value.is_null());
    let stored_zone = stored.property("timeZone").filter(|value| !value.is_null());
    // An all-day toggle is no move: `showWithoutTime` is display only (RFC
    // 8984 s4.2.4), and kept override keys and `until` keep naming the
    // labels they name (a midnight key reads as a date on an all-day
    // series and as a date-time otherwise, as the occurrences it matches
    // do). What it can break is the read of a kept rule: a non-midnight
    // `until` has no all-day form. A rule that read before the toggle and
    // would not after is refused, since an Outlook user would see the
    // series' schedule vanish from view.
    //
    // A toggle that RESTATES the recurrence is exempt, keys included, and
    // judging its keys against the new mode was considered and refused:
    // the toggle leaves the start label alone, so a restated key encodes to
    // the same JSCalendar key with or without it (a date key is midnight
    // either way, the rekey runs on the stored zone on both sides), and the
    // key is the caller's own authored data, which an untoggled `Set` does
    // not check against its occurrences either (a non-midnight added date on
    // an all-day series is a real extra occurrence). Re-raise only with a
    // write whose keys a toggle makes mean something an untoggled `Set` of
    // the same keys would not.
    let all_day = |value: Option<&Value>| value.and_then(Value::as_bool).unwrap_or(false);
    let stored_mode = all_day(stored.property("showWithoutTime"));
    let mode = all_day(effective("showWithoutTime"));
    if supplied.is_none() && mode != stored_mode {
        fn text(value: Option<&Value>) -> &str {
            value.and_then(Value::as_str).unwrap_or_default()
        }
        let reads = |start, mode, zone| {
            stored_repeat_rules(stored)
                .all(|rule| rrule_from_jmap_recurrence_rule(rule, start, mode, zone).is_ok())
        };
        if reads(text(stored_start), stored_mode, zone(stored_zone))
            && !reads(text(effective("start")), mode, zone(effective("timeZone")))
        {
            return Err(unsupported(
                operation,
                "JMAP cannot change the all-day mode of this series while it keeps a recurrence cutoff with no form in the new mode; send the recurrence with the change",
            ));
        }
    }
    let moved = wall(effective("start")) != wall(stored_start)
        || zone(effective("timeZone")) != zone(stored_zone);
    if !moved {
        return Ok(());
    }
    // A start moved under a kept rule onto a date the rule does not select
    // (a `byDay` Monday series moved to a Tuesday) would hold a start its
    // rule does not generate, which JSCalendar keeps as an extra occurrence
    // and the shared RRULE + DTSTART projection cannot say. Refused on
    // `start` as the caller's malformed move, as every provider refuses it:
    // an Outlook user moving a series onto another weekday restates the
    // pattern. Only where the stored start was itself on the pattern, so a
    // series already held that way is not refused for what it held.
    if supplied.is_none()
        && let (Some(Some(new)), Some(Some(old))) = (wall(effective("start")), wall(stored_start))
    {
        for rule in stored_repeat_rules(stored).filter_map(decoded_stored_rule) {
            if rule.admits_start(new, mode) == Some(false)
                && rule.admits_start(old, stored_mode) != Some(false)
            {
                return Err(malformed_time(
                    operation,
                    "start",
                    "the moved start falls on a date the series' repeat pattern does not select; move the start onto the pattern or send the recurrence with the move".into(),
                ));
            }
        }
    }
    let excluded = match stored.excluded_dates() {
        // Unreadable exclusions may name occurrences on the stored clock.
        Err(_) => true,
        Ok(dates) => dates.is_some_and(|keys| !keys.is_empty()),
    };
    let kept_rule_unsafe = || {
        stored_repeat_rules(stored).any(|rule| {
            rule.get("until").is_some()
                || (start.is_some_and(start_clock_moves) && decoded_stored_rule(rule).is_none())
        })
    };
    if has_excluded_rules(stored) {
        return Err(unsupported(
            operation,
            "JMAP cannot move the series clock while the event retains unprojectable excludedRecurrenceRules",
        ));
    }
    let keyed = supplied.is_none()
        && (stored
            .recurrence_overrides()
            .is_some_and(|keys| !keys.is_empty())
            || excluded
            || kept_rule_unsafe());
    if keyed {
        return Err(unsupported(
            operation,
            "JMAP calendar event `start` or `timeZone` moves a series with retained recurrence data that cannot be carried onto the new clock; send the recurrence with the move",
        ));
    }
    Ok(())
}

// The move guards inspect every supplied rule, even when hydration would
// refuse the event. Either wire property can hold a cutoff on the old clock.
fn stored_repeat_rules(event: &JmapCalendarEvent) -> impl Iterator<Item = &Value> {
    event
        .recurrence_rule()
        .into_iter()
        .chain(event.recurrence_rules().into_iter().flatten())
}

fn decoded_stored_rule(rule: &Value) -> Option<bifrost_types::calendar::RecurrenceRule> {
    rrule_from_jmap_recurrence_rule(rule, "", false, None)
        .ok()
        .flatten()?
        .parse()
        .ok()
}

// A kept cutoff belongs to the old clock. As with an undecodable rule,
// the move guard handles it independently of the UTC-equivalence proof.
fn stored_rule_off_clock(event: &JmapCalendarEvent, start: &EventTime) -> bool {
    stored_repeat_rules(event)
        .filter(|rule| rule.get("until").is_none())
        .filter_map(decoded_stored_rule)
        .any(|rule| !rule_on_written_clock(&rule, start))
}

// The JSCalendar event-query `after`/`before` filter conditions are
// LocalDateTime values (draft-ietf-jmap-calendars-26 section 5.11.1): a bare
// wall-clock string with no zone and no trailing `Z`, interpreted in the
// query's `timeZone` argument, which defaults to Etc/UTC. An offset-bearing
// RFC 3339 input is normalized to UTC and rendered bare, matching that
// Etc/UTC default; a bare date is midnight on that date, and a zoneless
// date-time is already a LocalDateTime. An empty or unparseable bound is
// `Request(Malformed)` naming `field`, refused before any request as the
// google and caldav range reads refuse theirs, never sent to the server raw.
/// A range window's planning failure, named on the bound at fault.
pub(super) fn range_window_error(error: bifrost_types::calendar::RangeWindowError) -> AccountError {
    malformed_time(
        AccountOperation::EventsInRange,
        error.field().unwrap_or("end"),
        error.to_string(),
    )
}

/// A range filter label: a wall clock on the query's `timeZone` clock.
pub(super) fn jmap_filter_label(
    wall: civil::DateTime,
    field: &'static str,
) -> Result<LocalDateTime, AccountError> {
    LocalDateTime::from_civil(wall)
        .map_err(|error| malformed_time(AccountOperation::EventsInRange, field, error.into()))
}

/// Render an instant for the shared `EventTime` layer, which spells the
/// UTC offset out as `+00:00` rather than `Z`.
pub(super) fn shared_rfc3339(at: Timestamp) -> String {
    format!("{}+00:00", Offset::UTC.to_datetime(at))
}

/// The zone a JSCalendar `timeZone` names, when the tz database knows it.
/// An unknown or absent zone leaves the wall clock floating, and its
/// arithmetic civil.
fn known_zone(timezone: Option<&str>) -> Option<TimeZone> {
    TimeZone::get(timezone?).ok()
}

/// A wall clock resolved in `zone` with RFC 8984's disambiguation, which is
/// Temporal's `compatible`: a fold takes the earlier instant, a gap moves the
/// time forward by the gap's length. Without a zone the wall clock is read at
/// UTC, where civil and exact arithmetic agree.
fn resolve_wall(datetime: civil::DateTime, zone: Option<&TimeZone>) -> Option<Timestamp> {
    match zone {
        Some(zone) => zone.to_timestamp(datetime).ok(),
        None => Offset::UTC.to_timestamp(datetime).ok(),
    }
}

/// RFC 8984 section 1.4.6: the whole days of a duration are added to the
/// wall clock, the time part as exact elapsed time to the instant that
/// results. Flattening both into one civil addition ends any exact-hours
/// event crossing a DST change an hour off.
///
/// The days count from the WRITTEN start wall clock, as `local_end_at` and
/// the inverse in `event_duration` do too: RFC 8984 adds them to the
/// LocalDateTime's date before resolving it in the zone. That deliberately
/// differs from bifrost-types `zoned_end`, which counts from the RESOLVED
/// start under RFC 5545 for iCalendar. The two part only for a start written
/// inside a gap: Oslo `2026-03-29T02:30` plus `P1D` ends at `02:30` on March
/// 30 here, where resolving first (`03:30`) would end at `03:30`. A JMAP
/// server computes the RFC 8984 end, so following it keeps a read-modify-write
/// on the server's own meaning.
fn local_end(
    start: civil::DateTime,
    days: i64,
    exact: jiff::SignedDuration,
    zone: Option<&TimeZone>,
) -> Option<civil::DateTime> {
    let anchor = start.checked_add(Span::new().try_days(days).ok()?).ok()?;
    match zone {
        Some(zone) => {
            let at = resolve_wall(anchor, Some(zone))?.checked_add(exact).ok()?;
            Some(zone.to_datetime(at))
        }
        None => anchor.checked_add(exact).ok(),
    }
}

pub(super) fn end_from_start_duration(
    start: &str,
    duration: &str,
    is_all_day: bool,
    timezone: Option<&str>,
) -> Option<String> {
    let parsed = duration.parse::<InboundDuration>().ok()?;
    let offset = parsed.signed()?;
    let (days, exact) = parsed.nominal_days_and_exact()?;
    if start.is_empty() {
        return Some(String::new());
    }
    let start = EventTime::from_observed(start, None);
    start.validate().ok()?;
    // Overflow must reject this event, not fabricate a zero-length appointment.
    if is_all_day || start.is_all_day() {
        let date = start.local_datetime()?.date();
        // All-day ends are exclusive and round partial days upward.
        let nanos = offset.as_nanos();
        let nanos_per_day = 86_400_i128 * 1_000_000_000;
        let days = nanos / nanos_per_day + i128::from(nanos % nanos_per_day != 0);
        let span = Span::new().try_days(i64::try_from(days).ok()?).ok()?;
        return Some(date.checked_add(span).ok()?.to_string());
    }
    if let Some(at) = start.instant() {
        return Some(shared_rfc3339(at.checked_add(offset).ok()?));
    }
    Some(
        local_end(
            start.local_datetime()?,
            days,
            exact,
            known_zone(timezone).as_ref(),
        )?
        .to_string(),
    )
}

#[cfg(test)]
pub(super) fn parse_duration_seconds(value: &str) -> Option<u64> {
    value.parse::<InboundDuration>().ok()?.whole_seconds()
}

/// Event create, update and delete all come from the event-write rights
/// (JMAP Calendars draft 26 section 4): `mayWriteAll`, or `mayWriteOwn`
/// for events the user owns or that have no owner. Either one granted is
/// enough; a `false` on one never masks a `true` on the other.
///
/// `mayDelete` is the right to delete the CALENDAR, not its events, so it
/// plays no part here. A writer share serves `mayWriteAll: true` with
/// `mayDelete: false`, and an Outlook user who can edit a team calendar
/// expects to delete an event in it too. The shared `Calendar` has one
/// flag per operation with no per-event owner test, so an own-only grant
/// reports delete the same as create and update: the user may delete the
/// events they could have written, and the server refuses the rest.
pub(super) fn rights_can_write_events(rights: Option<&CalendarRights>) -> bool {
    rights.is_some_and(|rights| {
        rights.may_write_all == Some(true) || rights.may_write_own == Some(true)
    })
}

pub(super) fn event_status(value: Option<&str>) -> EventStatus {
    // An absent status is `confirmed`, the JMAP calendars default, so
    // `Unknown` means only an unrecognized value.
    match value.unwrap_or("confirmed") {
        "confirmed" => EventStatus::Confirmed,
        "tentative" => EventStatus::Tentative,
        "cancelled" => EventStatus::Cancelled,
        _ => EventStatus::Unknown,
    }
}

pub(super) fn jmap_event_status(value: EventStatus) -> &'static str {
    match value {
        EventStatus::Tentative => "tentative",
        EventStatus::Cancelled => "cancelled",
        _ => "confirmed",
    }
}

pub(super) fn availability(value: Option<&str>) -> EventAvailability {
    match value.unwrap_or_default() {
        "free" => EventAvailability::Free,
        "busy" => EventAvailability::Busy,
        _ => EventAvailability::Unknown,
    }
}

pub(super) fn jmap_availability(value: EventAvailability) -> &'static str {
    match value {
        EventAvailability::Free => "free",
        _ => "busy",
    }
}

pub(super) fn visibility(value: Option<&str>) -> EventVisibility {
    match value.unwrap_or_default() {
        "public" => EventVisibility::Public,
        "private" => EventVisibility::Private,
        "secret" => EventVisibility::Confidential,
        _ => EventVisibility::Default,
    }
}

pub(super) fn jmap_visibility(value: EventVisibility) -> &'static str {
    match value {
        EventVisibility::Public => "public",
        EventVisibility::Private => "private",
        EventVisibility::Confidential => "secret",
        EventVisibility::Default => "public",
        _ => "public",
    }
}

pub(super) fn rsvp_value(value: RsvpStatus) -> &'static str {
    match value {
        RsvpStatus::Accepted => "accepted",
        RsvpStatus::Declined => "declined",
        RsvpStatus::Tentative => "tentative",
        RsvpStatus::Delegated => "delegated",
        RsvpStatus::NeedsAction | RsvpStatus::Unknown => "needs-action",
        _ => "needs-action",
    }
}

pub(super) fn rsvp_status(value: Option<&str>) -> Result<RsvpStatus, &'static str> {
    match value {
        Some("accepted") => Ok(RsvpStatus::Accepted),
        Some("declined") => Ok(RsvpStatus::Declined),
        Some("tentative") => Ok(RsvpStatus::Tentative),
        Some("delegated") => Ok(RsvpStatus::Delegated),
        Some("needs-action") => Ok(RsvpStatus::NeedsAction),
        None => Ok(RsvpStatus::Unknown),
        Some(_) => Err("JMAP participant has an unsupported participationStatus"),
    }
}

pub(super) fn validate_shared_attendees(
    attendees: &[EventAttendee],
    operation: AccountOperation,
) -> Result<(), AccountError> {
    if attendees.iter().any(|attendee| {
        matches!(attendee.role, AttendeeRole::Unknown)
            || matches!(attendee.status, RsvpStatus::Unknown)
    }) {
        return Err(unsupported(
            operation,
            "JMAP cannot serialize an unknown attendee role or participation status",
        ));
    }
    for attendee in attendees {
        attendee_calendar_address(&attendee.address)
            .map_err(|message| unsupported(operation, message))?;
    }
    Ok(())
}

fn unsupported(operation: AccountOperation, message: &str) -> AccountError {
    super::error::unsupported_error(
        operation,
        None,
        bifrost_types::UnsupportedReason::DataRepresentation,
        message,
    )
}

fn to_acct_err(operation: AccountOperation) -> impl Fn(crate::Error) -> AccountError {
    move |error| {
        super::error::into_account_error(error, super::error::JmapErrorContext::new(operation))
    }
}
