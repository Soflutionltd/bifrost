//! RDATE / EXDATE values <-> the shared `EventRecurrence` lists, and the
//! RFC 5545 duration arithmetic the VEVENT end and an RDATE period share.
//!
//! The shared `EventRecurrence.rdate` / `exdate` hold bare RFC 5545 values with
//! no parameters, so the reader normalises each value to a form that keeps its
//! meaning without one, and the writer restores the one parameter a bare value
//! cannot imply. These are the rules bifrost-google applies to the same lists,
//! so an event reads the same through either provider:
//!
//! - A zoned date-time (`TZID=`) is resolved to the UTC instant it names
//!   (`YYYYMMDDTHHMMSSZ`). RFC 5545 allows UTC values on a zoned series and an
//!   occurrence is identified by its instant, so the exclusion still names the
//!   same meeting after a read and a later write. A fold takes the earlier
//!   instant and a gap the pre-transition offset (jiff's `compatible`), the
//!   RFC 5545 date-time rule. Windows zone names resolve through the same
//!   alias table `DTSTART` uses.
//! - A date (`VALUE=DATE`, eight digits) stays a bare date and is written back
//!   as `;VALUE=DATE:`; without the parameter a server reads a malformed
//!   date-time.
//! - A period (`VALUE=PERIOD`, RDATE only) keeps both ends, resolved like a
//!   date-time. A duration end with a nominal (day or week) part under a zone
//!   becomes an explicit UTC end, because a UTC start plus `P1D` is 24 hours
//!   where the zone's day across a DST change is 23 or 25. An exact duration
//!   is carried as written.
//! - UTC and floating values are kept as they are; a comma-packed line yields
//!   one value per member.
//!
//! A value that cannot be normalised is DROPPED, never guessed: a `TZID` the
//! tzdb cannot resolve (including a zone the resource defines only in its own
//! VTIMEZONE), a value type the property does not allow, a malformed or empty
//! member. Guessing a zone as floating would read it in the viewer's zone and
//! can name a different occurrence. A drop is reported in
//! [`DateValues::dropped`], and the patch writer refuses to REPLACE the
//! recurrence of a resource whose dates did not all read: the replacement is
//! built from the projection, so it would silently delete the dropped
//! exclusion and an Outlook-style user who only changed the repeat rule would
//! see the meeting they cancelled come back.

use bifrost_dav_core::content_line::WriteError;
use jiff::civil::{Date, DateTime, Time};
use jiff::tz::{Offset, TimeZone};
use jiff::{SignedDuration, Span, Timestamp};

use super::{Prop, canonical_tzid, plain_value};

/// Which recurrence-date property a line carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DateProperty {
    Rdate,
    Exdate,
}

impl DateProperty {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Rdate => "RDATE",
            Self::Exdate => "EXDATE",
        }
    }

    fn field(self) -> &'static str {
        match self {
            Self::Rdate => "recurrence rdate",
            Self::Exdate => "recurrence exdate",
        }
    }
}

/// The normalised values of one property, and whether any were dropped.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct DateValues {
    pub(super) values: Vec<String>,
    pub(super) dropped: bool,
}

/// Every value of every `property` line among `props`, normalised to a
/// parameter-free RFC 5545 value (see the module doc).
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

/// Pushes the line's values; false when any of them was dropped.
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
    let kind = match prop.param("VALUE") {
        None => ValueKind::Inferred,
        Some(kind) if kind.eq_ignore_ascii_case("DATE") => ValueKind::Date,
        Some(kind) if kind.eq_ignore_ascii_case("DATE-TIME") => ValueKind::DateTime,
        Some(kind) if kind.eq_ignore_ascii_case("PERIOD") && property == DateProperty::Rdate => {
            ValueKind::Period
        }
        Some(kind) => {
            tracing::warn!(
                property = property.name(),
                value_type = kind,
                "CalDAV recurrence line has a value type the property does not allow; its values are dropped"
            );
            return false;
        }
    };
    let mut complete = true;
    // An empty member (`A,,B`, or an empty property) is a drop too: it is a
    // value the server sent that the projection cannot carry.
    for value in prop.value.split(',').map(str::trim) {
        match normalise_value(value, kind, property, zone.as_ref()) {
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

/// The content lines for one property's stored values. A stored string may be
/// a comma-packed list, so it is checked whole by `plain_value` (a control
/// character must not vanish in the split) and then split; an empty member is
/// refused, and so is a period in EXDATE, which has no PERIOD value type.
pub(super) fn write_lines(
    lines: &mut Vec<String>,
    values: &[String],
    property: DateProperty,
) -> Result<(), WriteError> {
    let name = property.name();
    let field = property.field();
    for packed in values {
        for value in plain_value(field, packed)?.split(',').map(str::trim) {
            if value.is_empty() {
                return Err(WriteError {
                    field,
                    reason: "has an empty member",
                });
            }
            if value.contains('/') && property == DateProperty::Exdate {
                return Err(WriteError {
                    field,
                    reason: "is a period, which EXDATE does not allow",
                });
            }
            // The reader's own rules: a value it would drop on the next fetch
            // (malformed, a backwards period) is refused rather than stored.
            if normalise_value(value, ValueKind::Inferred, property, None).is_none() {
                return Err(WriteError {
                    field,
                    reason: "is not a valid date, date-time or period",
                });
            }
            if value.contains('/') {
                lines.push(format!("{name};VALUE=PERIOD:{value}"));
            } else if is_date(value) {
                lines.push(format!("{name};VALUE=DATE:{value}"));
            } else {
                lines.push(format!("{name}:{value}"));
            }
        }
    }
    Ok(())
}

/// The `VALUE` parameter a line declared, or `Inferred` when it named none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ValueKind {
    Inferred,
    Date,
    DateTime,
    Period,
}

fn normalise_value(
    value: &str,
    kind: ValueKind,
    property: DateProperty,
    zone: Option<&TimeZone>,
) -> Option<String> {
    if let Some((start, end)) = value.split_once('/') {
        // A period without `VALUE=PERIOD` is tolerated on RDATE only.
        let allowed = kind == ValueKind::Period
            || (kind == ValueKind::Inferred && property == DateProperty::Rdate);
        return allowed.then(|| normalise_period(start, end, zone))?;
    }
    if kind == ValueKind::Period {
        return None;
    }
    if is_date(value) {
        if !matches!(kind, ValueKind::Date | ValueKind::Inferred) {
            return None;
        }
        parse_date(value)?;
        return Some(value.to_owned());
    }
    if !matches!(kind, ValueKind::DateTime | ValueKind::Inferred) {
        return None;
    }
    let (civil, utc) = parse_date_time(value)?;
    if utc {
        return Some(value.to_ascii_uppercase());
    }
    match zone {
        Some(zone) => Some(utc_text(resolve(zone, civil)?)),
        None => Some(value.to_owned()),
    }
}

/// One end of a period, in the time domain it can be compared in.
enum PeriodEnd {
    Instant(Timestamp),
    Floating(DateTime),
}

fn period_end(text: &str, zone: Option<&TimeZone>) -> Option<(PeriodEnd, String)> {
    let (civil, utc) = parse_date_time(text)?;
    if utc {
        let at = Offset::UTC.to_timestamp(civil).ok()?;
        return Some((PeriodEnd::Instant(at), text.to_ascii_uppercase()));
    }
    match zone {
        Some(zone) => {
            let at = resolve(zone, civil)?;
            Some((PeriodEnd::Instant(at), utc_text(at)))
        }
        None => Some((PeriodEnd::Floating(civil), text.to_owned())),
    }
}

fn normalise_period(start: &str, end: &str, zone: Option<&TimeZone>) -> Option<String> {
    let (start_at, start_text) = period_end(start, zone)?;
    if end.starts_with(['P', 'p', '+', '-']) {
        let duration = parse_duration(end)?;
        if duration.negative || duration.is_zero() {
            return None;
        }
        return match (start_at, zone) {
            // A nominal part under a zone runs on the zone's wall clock; the
            // UTC end written out keeps that length once the zone is gone.
            (PeriodEnd::Instant(at), Some(zone)) if duration.days != 0 => {
                let end = zoned_end(zone, at, &duration)?;
                (end > at).then(|| format!("{start_text}/{}", utc_text(end)))
            }
            _ => Some(format!("{start_text}/{}", end.to_ascii_uppercase())),
        };
    }
    let (end_at, end_text) = period_end(end, zone)?;
    // The ends must be ordered in a shared time domain; a floating end against
    // a UTC start (or the reverse) has none without a zone to resolve it.
    let ordered = match (start_at, end_at) {
        (PeriodEnd::Instant(start), PeriodEnd::Instant(end)) => end > start,
        (PeriodEnd::Floating(start), PeriodEnd::Floating(end)) => end > start,
        _ => false,
    };
    ordered.then(|| format!("{start_text}/{end_text}"))
}

/// An RFC 5545 duration split the way section 3.3.6 reads it: `days` (weeks
/// counted as seven) are NOMINAL, kept on the wall clock across a DST change;
/// `exact` (hours, minutes, seconds) is elapsed time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Duration {
    pub(super) negative: bool,
    pub(super) days: i64,
    pub(super) exact: SignedDuration,
    /// A `T` time part was written, even one of zero length.
    pub(super) has_time: bool,
}

impl Duration {
    pub(super) fn is_zero(&self) -> bool {
        self.days == 0 && self.exact.is_zero()
    }

    /// The whole duration as elapsed time, for a start that is an instant
    /// (UTC has no DST, so a nominal day is 24 hours there).
    pub(super) fn as_exact(&self) -> Option<SignedDuration> {
        let days = SignedDuration::from_secs(self.days.checked_mul(86_400)?);
        let total = days.checked_add(self.exact)?;
        Some(if self.negative { -total } else { total })
    }

    /// The nominal part as a calendar span, signed.
    pub(super) fn day_span(&self) -> Option<Span> {
        let days = if self.negative { -self.days } else { self.days };
        Span::new().try_days(days).ok()
    }

    /// The exact part, signed.
    pub(super) fn signed_exact(&self) -> SignedDuration {
        if self.negative {
            -self.exact
        } else {
            self.exact
        }
    }
}

/// The strict RFC 5545 `dur-value` grammar: `[+|-]P` then weeks and days,
/// then optionally `T` with hours, minutes, seconds, each an integer and in
/// that order. A week combined with days is tolerated (RFC 5545 makes the
/// week form exclusive, but the meaning is unambiguous). Fractions, years and
/// months are refused.
pub(super) fn parse_duration(text: &str) -> Option<Duration> {
    let upper = text.trim().to_ascii_uppercase();
    let (negative, rest) = match upper.as_bytes().first()? {
        b'-' => (true, &upper[1..]),
        b'+' => (false, &upper[1..]),
        _ => (false, upper.as_str()),
    };
    let rest = rest.strip_prefix('P')?;
    let (date_part, time_part) = match rest.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (rest, None),
    };
    let mut days: i64 = 0;
    let mut any = false;
    for (amount, unit) in components(date_part, &['W', 'D'])? {
        let factor = if unit == 'W' { 7 } else { 1 };
        days = days.checked_add(amount.checked_mul(factor)?)?;
        any = true;
    }
    let mut seconds: i64 = 0;
    if let Some(time) = time_part {
        let parts = components(time, &['H', 'M', 'S'])?;
        if parts.is_empty() {
            return None;
        }
        for (amount, unit) in parts {
            let factor = match unit {
                'H' => 3600,
                'M' => 60,
                _ => 1,
            };
            seconds = seconds.checked_add(amount.checked_mul(factor)?)?;
        }
        any = true;
    }
    any.then_some(Duration {
        negative,
        days,
        exact: SignedDuration::from_secs(seconds),
        has_time: time_part.is_some(),
    })
}

/// `<digits><unit>` pairs, units strictly in the order `allowed` lists.
fn components(text: &str, allowed: &[char]) -> Option<Vec<(i64, char)>> {
    let mut out = Vec::new();
    let mut next_unit = 0;
    let mut digits = String::new();
    for ch in text.chars() {
        if ch.is_ascii_digit() {
            digits.push(ch);
            continue;
        }
        let position = allowed.iter().position(|unit| *unit == ch)?;
        if digits.is_empty() || position < next_unit {
            return None;
        }
        out.push((digits.parse().ok()?, ch));
        digits.clear();
        next_unit = position + 1;
    }
    digits.is_empty().then_some(out)
}

/// The end of `duration` from the instant `start` in `zone`: the nominal days
/// on the zone's wall clock, from the RESOLVED start's wall time (a start
/// inside a gap has already moved forward, and adding days to the written
/// wall time could land on the start instant itself), resolved with
/// `compatible`, then the exact part as elapsed time.
pub(super) fn zoned_end(
    zone: &TimeZone,
    start: Timestamp,
    duration: &Duration,
) -> Option<Timestamp> {
    let end_civil = zone
        .to_datetime(start)
        .checked_add(duration.day_span()?)
        .ok()?;
    resolve(zone, end_civil)?
        .checked_add(duration.signed_exact())
        .ok()
}

/// The tzdb zone for a TZID, through the Windows alias table.
pub(super) fn zone_for(tzid: &str) -> Option<TimeZone> {
    TimeZone::get(&canonical_tzid(tzid)).ok()
}

/// A wall clock in `zone` as an instant: a fold takes the earlier instant and
/// a gap the pre-transition offset, the RFC 5545 date-time rule.
pub(super) fn resolve(zone: &TimeZone, civil: DateTime) -> Option<Timestamp> {
    zone.to_ambiguous_timestamp(civil).compatible().ok()
}

fn is_date(value: &str) -> bool {
    value.len() == 8 && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn parse_date(value: &str) -> Option<Date> {
    let number = |range: std::ops::Range<usize>| value.get(range)?.parse::<i16>().ok();
    Date::new(
        number(0..4)?,
        i8::try_from(number(4..6)?).ok()?,
        i8::try_from(number(6..8)?).ok()?,
    )
    .ok()
}

/// `YYYYMMDDTHHMMSS[Z]` as a civil date-time and whether it carried `Z`.
fn parse_date_time(value: &str) -> Option<(DateTime, bool)> {
    let (body, utc) = match value.strip_suffix(['Z', 'z']) {
        Some(body) => (body, true),
        None => (value, false),
    };
    if body.len() != 15 || !body.is_ascii() || !matches!(&body[8..9], "T" | "t") {
        return None;
    }
    let date = parse_date(&body[..8])?;
    let time = &body[9..];
    if !time.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let part = |range: std::ops::Range<usize>| time[range].parse::<i8>().ok();
    // RFC 5545 allows a leap second (60); jiff does not, so clamp it. Anything
    // past 60 is malformed and must drop, not become a different instant.
    let second = match part(4..6)? {
        60 => 59,
        second => second,
    };
    let time = Time::new(part(0..2)?, part(2..4)?, second, 0).ok()?;
    Some((date.to_datetime(time), utc))
}

fn utc_text(at: Timestamp) -> String {
    Offset::UTC
        .to_datetime(at)
        .strftime("%Y%m%dT%H%M%SZ")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn duration(text: &str) -> Option<(bool, i64, i64, bool)> {
        parse_duration(text).map(|d| (d.negative, d.days, d.exact.as_secs(), d.has_time))
    }

    #[test]
    fn duration_grammar_is_strict_and_splits_nominal_from_exact() {
        assert_eq!(duration("P1DT1H"), Some((false, 1, 3600, true)));
        assert_eq!(duration("p2w"), Some((false, 14, 0, false)));
        assert_eq!(duration("P1W2D"), Some((false, 9, 0, false)));
        assert_eq!(duration("-PT15M"), Some((true, 0, 900, true)));
        assert_eq!(duration("+PT1H30M5S"), Some((false, 0, 5405, true)));
        assert_eq!(duration("P1DT0S"), Some((false, 1, 0, true)));
        for bad in [
            "", "P", "PT", "P1D1W", "PT1S1H", "P1.5D", "P1Y", "P1M", "1D", "P1DT", "PD", "P1H",
            "PT1D",
        ] {
            assert_eq!(parse_duration(bad), None, "{bad:?}");
        }
    }
}
