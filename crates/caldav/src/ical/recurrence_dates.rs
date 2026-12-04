//! RDATE / EXDATE content lines <-> the shared `EventRecurrence` lists.
//!
//! The value rules (zoned value to UTC instant, date and period forms, the
//! writer refusing what the reader drops, the RFC 5545 duration split) live in
//! `bifrost_types::calendar::recurrence_dates`, which every provider shares.
//! What stays here is the CalDAV side: the line's parameters off the caldata
//! tokenizer, and `TZID` resolution through the Windows alias table `DTSTART`
//! uses.
//!
//! A `TZID` the tzdb cannot resolve drops the line's values, including a zone
//! the resource defines only in its own VTIMEZONE: `parse_vevents` does not
//! read VTIMEZONE components. A drop is reported in [`DateValues::dropped`],
//! and the patch writer refuses to REPLACE the recurrence of a resource whose
//! dates did not all read: the replacement is built from the projection, so
//! it would silently delete the dropped exclusion and an Outlook-style user who
//! only changed the repeat rule would see the meeting they cancelled come back.

use bifrost_dav_core::content_line::WriteError;
pub(super) use bifrost_types::calendar::recurrence_dates::DateProperty;
use bifrost_types::calendar::recurrence_dates::{self as rules, DateValueType, DateWriteRefusal};
use jiff::tz::TimeZone;

use super::{Prop, canonical_tzid, plain_value};

fn field(property: DateProperty) -> &'static str {
    match property {
        DateProperty::Exdate => "recurrence exdate",
        _ => "recurrence rdate",
    }
}

/// The normalised values of one property, and whether a replacement built
/// from them would lose anything the lines held (`dropped`).
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct DateValues {
    pub(super) values: Vec<String>,
    pub(super) dropped: bool,
}

/// Every value of every `property` line among `props`, normalised to a
/// parameter-free RFC 5545 value.
pub(super) fn read<'a>(
    props: impl IntoIterator<Item = &'a Prop>,
    property: DateProperty,
) -> DateValues {
    let mut out = DateValues::default();
    for prop in props {
        if !prop.name.eq_ignore_ascii_case(property.name()) {
            continue;
        }
        if !read_line(prop, property, &mut out.values) {
            out.dropped = true;
        }
    }
    out
}

/// Pushes the line's values; false when the projection does not carry the
/// line whole (a value or a parameter was dropped).
fn read_line(prop: &Prop, property: DateProperty, out: &mut Vec<String>) -> bool {
    let zone = match prop.text_param("TZID") {
        Some(id) => match zone_for(&id) {
            Some(zone) => Some(zone),
            None => {
                tracing::warn!(
                    property = property.name(),
                    tzid = id,
                    "CalDAV recurrence line names a zone the tzdb cannot resolve; its values are dropped"
                );
                return false;
            }
        },
        None => None,
    };
    let Some(value_type) = DateValueType::from_param(property, prop.param("VALUE")) else {
        tracing::warn!(
            property = property.name(),
            value_type = prop.param("VALUE"),
            "CalDAV recurrence line has a value type the property does not allow; its values are dropped"
        );
        return false;
    };
    // Any other parameter (an `X-` one, an IANA one this reader does not
    // model), or a repeated or multi-valued `TZID` / `VALUE`, is not carried by
    // the parameter-free projection: the values still read, but the line
    // counts as not carried whole, so a recurrence replacement - which rewrites
    // every date line from the projection - is refused rather than silently
    // stripping data another client may rely on. RFC 5545 tells a reader to
    // ignore an unknown parameter, not a writer to delete it, and nothing in
    // its name says whether some client still reads it.
    let mut complete = prop.has_only_params(["TZID", "VALUE"]);
    if !complete {
        tracing::warn!(
            property = property.name(),
            "CalDAV recurrence line carries a parameter the projection does not keep"
        );
    }
    // An empty member (`A,,B`, or an empty property) is a drop too: it is a
    // value the server sent that the projection cannot carry.
    for value in prop.value.split(',').map(str::trim) {
        match rules::normalise_value(property, value_type, zone.as_ref(), value) {
            Some(normalised) => out.push(normalised),
            None => {
                tracing::warn!(
                    property = property.name(),
                    value,
                    "CalDAV recurrence value is malformed; it is dropped"
                );
                complete = false;
            }
        }
    }
    complete
}

/// The content lines for one property's stored values. A stored string is
/// checked whole by `plain_value` first (a control character must not vanish
/// in the split), then written by the shared writer, which refuses an empty
/// member, a period in EXDATE and anything its reader would drop.
pub(super) fn write_lines(
    lines: &mut Vec<String>,
    values: &[String],
    property: DateProperty,
) -> Result<(), WriteError> {
    let field = field(property);
    for packed in values {
        let written = rules::write_lines(property, plain_value(field, packed)?).map_err(
            |refusal: DateWriteRefusal| WriteError {
                field,
                reason: refusal.reason(),
            },
        )?;
        lines.extend(written);
    }
    Ok(())
}

/// The tzdb zone for a TZID, through the Windows alias table.
pub(super) fn zone_for(tzid: &str) -> Option<TimeZone> {
    TimeZone::get(&canonical_tzid(tzid)).ok()
}
