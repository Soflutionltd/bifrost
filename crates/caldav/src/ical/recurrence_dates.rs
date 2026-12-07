//! RDATE / EXDATE / RECURRENCE-ID content lines <-> the shared recurrence
//! keys.
//!
//! The value rules (every value put on the series clock, date and period
//! forms, the second pass of a fall-back hour dropped, the writer converting
//! from the caller's clock to the written DTSTART's, the RFC 5545 duration
//! split) live in `bifrost_types::calendar::recurrence_dates`, which every
//! provider shares. What stays here is the CalDAV side: the line's parameters
//! off the caldata tokenizer, and `TZID` resolution through the resource's
//! zone context (`super::vtimezone::Zones`: its own VTIMEZONE, else the tz
//! database through the Windows alias table), the context `DTSTART` is read
//! by. A line's clock is named by its TZID exactly as spelled, as the series
//! clock is, so a value under another spelling is converted through instants.
//!
//! A value in the series' own zone keeps its written wall clock without
//! resolving the zone, so it reads even under a definition this crate cannot
//! evaluate. A value that must be converted through a zone nothing resolves is
//! dropped. A drop is reported in [`DateValues::dropped`], and the
//! patch writer refuses to REPLACE the recurrence of a resource whose dates
//! did not all read: the replacement is built from the projection, so it would
//! silently delete the dropped exclusion and an Outlook-style user who only
//! changed the repeat rule would see the meeting they cancelled come back.

use bifrost_dav_core::content_line::WriteError;
pub(super) use bifrost_types::calendar::recurrence_dates::DateProperty;
use bifrost_types::calendar::recurrence_dates::{
    self as rules, DateValueType, DateWriteRefusal, LineZone,
};
use bifrost_types::calendar::{OccurrenceKey, RecurrenceDate, SeriesClock};
use jiff::tz::Offset;

use super::Prop;
use super::vtimezone::Zones;

fn field(property: DateProperty) -> &'static str {
    match property {
        DateProperty::Exdate => "recurrence exdate",
        _ => "recurrence rdate",
    }
}

/// The values of one property on the series clock, whether any was dropped
/// for meaning (`lost`: the projection is partial), and whether a replacement
/// built from them would lose anything the lines held (`dropped`, which also
/// counts a parameter the writer would not emit back).
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct DateValues {
    pub(super) values: Vec<RecurrenceDate>,
    pub(super) lost: bool,
    pub(super) dropped: bool,
}

/// Every value of every `property` line among `props`, on `series`.
pub(super) fn read<'a>(
    props: impl IntoIterator<Item = &'a Prop>,
    property: DateProperty,
    series: &SeriesClock,
    zones: &Zones,
) -> DateValues {
    let mut out = DateValues::default();
    for prop in props {
        if !prop.name.eq_ignore_ascii_case(property.name()) {
            continue;
        }
        read_line(prop, property, series, zones, &mut out);
    }
    out
}

fn read_line(
    prop: &Prop,
    property: DateProperty,
    series: &SeriesClock,
    zones: &Zones,
    out: &mut DateValues,
) {
    let tzid = prop.text_param("TZID");
    let zone = tzid.as_deref().and_then(|name| zones.zone(name));
    let Some(value_type) = DateValueType::from_param(property, prop.param("VALUE")) else {
        tracing::warn!(
            property = property.name(),
            value_type = prop.param("VALUE"),
            "CalDAV recurrence line has a value type the property does not allow; its values are dropped"
        );
        out.lost = true;
        out.dropped = true;
        return;
    };
    // Any other parameter (an `X-` one, an IANA one this reader does not
    // model), or a repeated or multi-valued `TZID` / `VALUE`, is not carried by
    // the parameter-free projection: the values still read, but the line
    // counts as not carried whole, so a recurrence replacement - which rewrites
    // every date line from the projection - is refused rather than silently
    // stripping data another client may rely on. RFC 5545 tells a reader to
    // ignore an unknown parameter, not a writer to delete it, and nothing in
    // its name says whether some client still reads it.
    if !prop.has_only_params(&["TZID", "VALUE"]) {
        tracing::warn!(
            property = property.name(),
            "CalDAV recurrence line carries a parameter the projection does not keep"
        );
        out.dropped = true;
    }
    // A `TZID` or `VALUE` given two different values (`TZID=A;TZID=B`,
    // `TZID=A,B`) leaves the line with no one meaning: the values are read
    // under the first, but under the other they may name other occurrences,
    // so the read is partial, not merely lossy on rewrite. Google marks the
    // same shape incomplete. A restated identical value has one meaning and
    // is only not carried whole. For a `RECURRENCE-ID` this makes the key
    // unreadable, as an unresolvable zone does: an override cannot be filed
    // under a guessed instant without risking the wrong meeting.
    if prop.param_conflicts(&["TZID", "VALUE"]) {
        tracing::warn!(
            property = property.name(),
            "CalDAV recurrence line gives TZID or VALUE conflicting values; the read is incomplete"
        );
        out.lost = true;
    }
    let line = tzid.as_deref().map(|name| LineZone {
        name,
        zone: zone.as_ref(),
    });
    // An empty member (`A,,B`, or an empty property) is a drop too: it is a
    // value the server sent that the projection cannot carry.
    for value in prop.value.split(',').map(str::trim) {
        match rules::read_value(property, value_type, line, series, value) {
            Some(read) => out.values.push(read),
            None => {
                tracing::warn!(
                    property = property.name(),
                    value,
                    tzid = tzid.as_deref(),
                    "CalDAV recurrence value cannot be put on the series clock; it is dropped"
                );
                out.lost = true;
                out.dropped = true;
            }
        }
    }
}

/// A `RECURRENCE-ID` property as the key it names on `series`, or `None` when
/// it cannot be represented there.
pub(super) fn read_key(prop: &Prop, series: &SeriesClock, zones: &Zones) -> Option<OccurrenceKey> {
    let mut values = DateValues::default();
    read_line(prop, DateProperty::Exdate, series, zones, &mut values);
    match values.values.as_slice() {
        [RecurrenceDate::Occurrence(key)] if !values.lost => Some(*key),
        _ => None,
    }
}

/// The clock a `RECURRENCE-ID` states for itself: its `TZID`, `Z`, or
/// floating. A lone override (no master in the resource) is read on it, since
/// RFC 5545 has the identifier spelled in the master's `DTSTART` basis.
pub(super) fn own_clock(prop: &Prop, zones: &Zones) -> SeriesClock {
    match prop.text_param("TZID") {
        Some(name) => {
            let zone = zones.zone(&name);
            SeriesClock::named(name, zone)
        }
        None if prop.value.ends_with(['Z', 'z']) => SeriesClock::fixed(Offset::UTC),
        None => SeriesClock::floating(),
    }
}

/// The content lines for one property's values, converted from the clock the
/// event's start names to the clock its `DTSTART` is written in.
pub(super) fn write_lines(
    lines: &mut Vec<String>,
    values: &[RecurrenceDate],
    property: DateProperty,
    keys: &SeriesClock,
    wire: &SeriesClock,
) -> Result<(), WriteError> {
    let field = field(property);
    let written =
        rules::write_lines(property, values, keys, wire).map_err(|refusal: DateWriteRefusal| {
            WriteError {
                field,
                reason: refusal.reason(),
            }
        })?;
    lines.extend(written);
    Ok(())
}
