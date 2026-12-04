//! RDATE / EXDATE values <-> the shared [`EventRecurrence`] lists, and the
//! RFC 5545 duration arithmetic a period and a VEVENT end share.
//!
//! [`EventRecurrence::rdate`] and [`EventRecurrence::exdate`] hold bare RFC 5545
//! values with no parameters. A provider that reads iCalendar content lines
//! normalises each value through this module to a form that keeps its meaning
//! without a parameter, and its writer restores the one parameter a bare value
//! cannot imply. Every provider applies the same rules, so an event reads the
//! same through any of them:
//!
//! - A zoned date-time (`TZID=`) is resolved to the UTC instant it names
//!   (`YYYYMMDDTHHMMSSZ`). RFC 5545 allows UTC values on a zoned series and an
//!   occurrence is identified by its instant, so an exclusion still names the
//!   same meeting after a read and a later write. A fold takes the earlier
//!   instant and a gap the pre-transition offset (jiff's `compatible`), the
//!   RFC 5545 date-time rule.
//! - A date (`VALUE=DATE`, eight digits) stays a bare date and is written back
//!   as `;VALUE=DATE:`; without the parameter a server reads a malformed
//!   date-time.
//! - A period (`VALUE=PERIOD`, RDATE only) keeps both ends, resolved like a
//!   date-time, and must run forwards. A duration end with a nominal (day or
//!   week) part under a zone becomes an explicit UTC end, because a UTC start
//!   plus `P1D` is 24 hours where the zone's day across a DST change is 23 or
//!   25. An exact duration is carried as written.
//! - UTC and floating values are kept as they are.
//!
//! A value that cannot be normalised is DROPPED, never guessed: a value type
//! the property does not allow, a malformed or empty member. Zone lookup is
//! the provider's (each has its own alias table and tzdb), and a `TZID` it
//! cannot resolve drops the line's values the same way: guessing it as
//! floating would read it in the viewer's zone and can name a different
//! occurrence. A provider that replaces a whole recurrence from its projection
//! must refuse to do so over a read that dropped anything, since the
//! replacement would silently delete the dropped exclusion and an
//! Outlook-style user who only changed the repeat rule would see the meeting
//! they cancelled come back.
//!
//! [`EventRecurrence`]: super::EventRecurrence
//! [`EventRecurrence::rdate`]: super::EventRecurrence::rdate
//! [`EventRecurrence::exdate`]: super::EventRecurrence::exdate

use jiff::civil::{Date, DateTime, Time};
use jiff::tz::{Offset, TimeZone};
use jiff::{SignedDuration, Span, Timestamp};

/// Which recurrence-date property a line carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DateProperty {
    /// `RDATE`: extra occurrences.
    Rdate,
    /// `EXDATE`: excluded occurrences. Never a period.
    Exdate,
}

impl DateProperty {
    /// The iCalendar property name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Rdate => "RDATE",
            Self::Exdate => "EXDATE",
        }
    }
}

/// The `VALUE` parameter a line declared, or `Inferred` when it named none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DateValueType {
    /// No `VALUE` parameter: the form is read off each value.
    Inferred,
    /// `VALUE=DATE`.
    Date,
    /// `VALUE=DATE-TIME`.
    DateTime,
    /// `VALUE=PERIOD` (RDATE only).
    Period,
}

impl DateValueType {
    /// The value type a line's `VALUE` parameter declares, or `None` when the
    /// property does not allow it (every value of such a line is dropped).
    #[must_use]
    pub fn from_param(property: DateProperty, param: Option<&str>) -> Option<Self> {
        match param {
            None => Some(Self::Inferred),
            Some(kind) if kind.eq_ignore_ascii_case("DATE") => Some(Self::Date),
            Some(kind) if kind.eq_ignore_ascii_case("DATE-TIME") => Some(Self::DateTime),
            Some(kind)
                if kind.eq_ignore_ascii_case("PERIOD") && property == DateProperty::Rdate =>
            {
                Some(Self::Period)
            }
            Some(_) => None,
        }
    }
}

/// One member of a line's value list, normalised to a parameter-free RFC 5545
/// value (see the module doc), or `None` when it must be dropped. `zone` is
/// the line's resolved `TZID`; `None` means the line named none. An empty
/// member is a drop.
#[must_use]
pub fn normalise_value(
    property: DateProperty,
    value_type: DateValueType,
    zone: Option<&TimeZone>,
    value: &str,
) -> Option<String> {
    if let Some((start, end)) = value.split_once('/') {
        // A period is RDATE only, declared or not.
        let allowed = property == DateProperty::Rdate
            && matches!(value_type, DateValueType::Period | DateValueType::Inferred);
        return allowed.then(|| normalise_period(start, end, zone))?;
    }
    if value_type == DateValueType::Period {
        return None;
    }
    if is_date(value) {
        if !matches!(value_type, DateValueType::Date | DateValueType::Inferred) {
            return None;
        }
        parse_date(value)?;
        return Some(value.to_owned());
    }
    if !matches!(
        value_type,
        DateValueType::DateTime | DateValueType::Inferred
    ) {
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

/// Why [`write_lines`] refused a stored value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DateWriteRefusal {
    /// A comma-packed list held an empty member.
    EmptyMember,
    /// A period in `exdate`: EXDATE has no PERIOD value type.
    PeriodInExdate,
    /// A value the reader would drop on the next fetch (malformed, a
    /// backwards period, a fractional duration).
    Malformed,
}

impl DateWriteRefusal {
    /// A short reason, phrased to follow the field name.
    #[must_use]
    pub fn reason(self) -> &'static str {
        match self {
            Self::EmptyMember => "has an empty member",
            Self::PeriodInExdate => "is a period, which EXDATE does not allow",
            Self::Malformed => "is not a valid date, date-time or period",
        }
    }
}

/// The content lines for one stored value of `property`. A stored string may
/// be a comma-packed list, so it is split and each member written on its own
/// line with the `VALUE` parameter its bare form cannot imply. The writer
/// refuses anything its own reader would drop, so a value never reaches the
/// server only to vanish from the next read.
pub fn write_lines(property: DateProperty, packed: &str) -> Result<Vec<String>, DateWriteRefusal> {
    let name = property.name();
    packed
        .split(',')
        .map(str::trim)
        .map(|value| {
            if value.is_empty() {
                return Err(DateWriteRefusal::EmptyMember);
            }
            if value.contains('/') && property == DateProperty::Exdate {
                return Err(DateWriteRefusal::PeriodInExdate);
            }
            if normalise_value(property, DateValueType::Inferred, None, value).is_none() {
                return Err(DateWriteRefusal::Malformed);
            }
            Ok(if value.contains('/') {
                format!("{name};VALUE=PERIOD:{value}")
            } else if is_date(value) {
                format!("{name};VALUE=DATE:{value}")
            } else {
                format!("{name}:{value}")
            })
        })
        .collect()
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
        let duration = RfcDuration::parse(end)?;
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
pub struct RfcDuration {
    /// A leading `-`.
    pub negative: bool,
    /// Nominal days, weeks counted as seven.
    pub days: i64,
    /// Elapsed hours, minutes and seconds.
    pub exact: SignedDuration,
    /// A `T` time part was written, even one of zero length.
    pub has_time: bool,
}

impl RfcDuration {
    /// The RFC 5545 `dur-value` grammar: `[+|-]P` then weeks and days, then
    /// optionally `T` with hours, minutes, seconds, each an integer and in
    /// that order. Two departures are tolerated on purpose because the meaning
    /// stays unambiguous and dropping the value would lose data: a week
    /// combined with days or a time part (`P1W2D`, `P1WT1H`; RFC 5545 makes
    /// the week form exclusive), and a skipped middle unit (`PT1H1S`; RFC 5545
    /// wants `PT1H0M1S`). The writer passes these through as written. Fractions,
    /// years and months are refused: they are not iCalendar, and a reader that
    /// accepted them would store a value another client cannot read.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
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
        any.then_some(Self {
            negative,
            days,
            exact: SignedDuration::from_secs(seconds),
            has_time: time_part.is_some(),
        })
    }

    /// No length at all.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        self.days == 0 && self.exact.is_zero()
    }

    /// The whole duration as elapsed time, for a start that is an instant
    /// (UTC has no DST, so a nominal day is 24 hours there).
    #[must_use]
    pub fn as_exact(&self) -> Option<SignedDuration> {
        let days = SignedDuration::from_secs(self.days.checked_mul(86_400)?);
        let total = days.checked_add(self.exact)?;
        Some(if self.negative { -total } else { total })
    }

    /// The nominal part as a calendar span, signed.
    #[must_use]
    pub fn day_span(&self) -> Option<Span> {
        let days = if self.negative { -self.days } else { self.days };
        Span::new().try_days(days).ok()
    }

    /// The exact part, signed.
    #[must_use]
    pub fn signed_exact(&self) -> SignedDuration {
        if self.negative {
            -self.exact
        } else {
            self.exact
        }
    }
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
#[must_use]
pub fn zoned_end(zone: &TimeZone, start: Timestamp, duration: &RfcDuration) -> Option<Timestamp> {
    let end_civil = zone
        .to_datetime(start)
        .checked_add(duration.day_span()?)
        .ok()?;
    resolve(zone, end_civil)?
        .checked_add(duration.signed_exact())
        .ok()
}

/// A wall clock in `zone` as an instant: a fold takes the earlier instant and
/// a gap the pre-transition offset, the RFC 5545 date-time rule.
#[must_use]
pub fn resolve(zone: &TimeZone, civil: DateTime) -> Option<Timestamp> {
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
        RfcDuration::parse(text).map(|d| (d.negative, d.days, d.exact.as_secs(), d.has_time))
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
            "PT1D", "PT1.5H",
        ] {
            assert_eq!(RfcDuration::parse(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn leap_second_clamps_and_past_sixty_drops() {
        let plus_one = TimeZone::fixed(Offset::constant(1));
        let value =
            |text, zone| normalise_value(DateProperty::Exdate, DateValueType::Inferred, zone, text);
        // Resolved through a zone, the clamp is visible in the instant.
        assert_eq!(
            value("20261231T235960", Some(&plus_one)).as_deref(),
            Some("20261231T225959Z")
        );
        assert_eq!(
            value("20261231T235960Z", None).as_deref(),
            Some("20261231T235960Z")
        );
        assert_eq!(value("20261231T235961Z", None), None);
        assert_eq!(value("20261231T235999", None), None);
        assert_eq!(value("20261231T235961", Some(&plus_one)), None);
        assert_eq!(
            RfcDuration::parse("P1WT1H").map(|d| (d.days, d.exact.as_secs())),
            Some((7, 3600))
        );
        assert_eq!(
            RfcDuration::parse("PT1H1S").map(|d| d.exact.as_secs()),
            Some(3601)
        );
    }

    #[test]
    fn exdate_never_reads_a_period() {
        for value_type in [DateValueType::Period, DateValueType::Inferred] {
            assert_eq!(
                normalise_value(
                    DateProperty::Exdate,
                    value_type,
                    None,
                    "20260501T090000Z/PT1H"
                ),
                None
            );
        }
    }

    #[test]
    fn periods_must_run_forwards_and_be_icalendar() {
        let value = |text| normalise_value(DateProperty::Rdate, DateValueType::Period, None, text);
        assert!(value("20260501T090000Z/20260501T100000Z").is_some());
        assert_eq!(value("20260501T100000Z/20260501T090000Z"), None);
        assert_eq!(value("20260501T090000Z/PT0S"), None);
        assert_eq!(value("20260501T090000Z/-PT1H"), None);
        assert_eq!(value("20260501T090000Z/PT1.5H"), None);
        assert_eq!(value("20260501T090000/20260501T100000Z"), None);
    }

    #[test]
    fn writer_refuses_what_its_reader_drops() {
        assert_eq!(
            write_lines(
                DateProperty::Rdate,
                "20260406, 20260420T070000Z,20260501T070000Z/PT1H"
            ),
            Ok(vec![
                "RDATE;VALUE=DATE:20260406".to_owned(),
                "RDATE:20260420T070000Z".to_owned(),
                "RDATE;VALUE=PERIOD:20260501T070000Z/PT1H".to_owned(),
            ])
        );
        assert_eq!(
            write_lines(DateProperty::Exdate, "20260501T070000Z/PT1H"),
            Err(DateWriteRefusal::PeriodInExdate)
        );
        assert_eq!(
            write_lines(DateProperty::Exdate, "20260406,,20260413"),
            Err(DateWriteRefusal::EmptyMember)
        );
        assert_eq!(
            write_lines(DateProperty::Rdate, "20260501T070000Z/PT1.5H"),
            Err(DateWriteRefusal::Malformed)
        );
        assert_eq!(
            write_lines(DateProperty::Exdate, "20261340"),
            Err(DateWriteRefusal::Malformed)
        );
    }
}
