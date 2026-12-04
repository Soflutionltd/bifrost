//! Google Calendar `recurrence` content lines <-> shared `EventRecurrence`
//! value lists.
//!
//! Google returns `recurrence` as RFC 5545 content lines, and an event written
//! by another client routinely carries parameterised forms:
//! `EXDATE;TZID=Europe/Oslo:20260330T090000`, `EXDATE;VALUE=DATE:20260330`,
//! `RDATE;VALUE=PERIOD:...`, comma-packed value lists. The shared
//! `EventRecurrence.rdate` / `exdate` hold bare RFC 5545 values with no
//! parameters, so the reader normalises each value to a form that keeps its
//! meaning without a parameter, and the writer puts back the one parameter a
//! bare value cannot imply:
//!
//! - A zoned date-time (`TZID=`) is resolved through the bundled IANA tzdb to
//!   the UTC instant it names (`YYYYMMDDTHHMMSSZ`). RFC 5545 allows UTC
//!   EXDATE/RDATE values on a zoned series and an occurrence is identified by
//!   its instant, so the exclusion still names the same meeting after a
//!   read and a later write. Folds take the earlier instant and gaps the
//!   pre-transition offset, the RFC 5545 date-time rule (jiff's
//!   `compatible` disambiguation).
//! - A date (`VALUE=DATE`, eight digits) stays a bare date and is written back
//!   as `;VALUE=DATE:`; without the parameter Google would read it as a
//!   malformed date-time.
//! - A period (`VALUE=PERIOD`, `start/end` or `start/duration`) keeps both
//!   ends. A zoned start and end are resolved like a date-time; a nominal
//!   duration (days or weeks) is applied on the zone's wall clock first and
//!   written as an explicit UTC end, because a UTC start plus `P1D` would
//!   be 24 hours where the zone's day across a DST change is 23 or 25.
//!   Exact durations are carried verbatim.
//! - UTC and floating values are kept as they are.
//!
//! A `TZID` the bundled tzdb cannot resolve drops that value with a warning.
//! Guessing it as floating would read it in the series zone, which can name a
//! different occurrence: an Outlook-style user would then see the excluded
//! meeting come back AND a valid meeting disappear on the next save, which is
//! worse than the excluded meeting alone coming back. Google stores IANA zone
//! ids, which the bundled tzdb covers, so this is a degraded path, not the
//! expected one.

use jiff::civil::{Date, DateTime};
use jiff::tz::{Offset, TimeZone};
use jiff::{Span, Timestamp};

/// Which recurrence-date property a line carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DateProperty {
    Rdate,
    Exdate,
}

impl DateProperty {
    fn name(self) -> &'static str {
        match self {
            Self::Rdate => "RDATE",
            Self::Exdate => "EXDATE",
        }
    }
}

/// Every value of every `property` line in Google's `recurrence` array,
/// normalised to a parameter-free RFC 5545 value (see the module doc).
pub(super) fn read_values(lines: Option<&[String]>, property: DateProperty) -> Vec<String> {
    let mut out = Vec::new();
    for line in lines.unwrap_or_default() {
        let Some((name, params, values)) = split_content_line(line) else {
            continue;
        };
        if !name.eq_ignore_ascii_case(property.name()) {
            continue;
        }
        let tzid = param(&params, "TZID");
        let zone = match tzid {
            Some(id) => match TimeZone::get(id) {
                Ok(zone) => Some(zone),
                Err(error) => {
                    tracing::warn!(
                        property = property.name(),
                        tzid = id,
                        %error,
                        "Google recurrence line names a zone the tzdb cannot resolve; its values are dropped"
                    );
                    continue;
                }
            },
            None => None,
        };
        let kind = match param(&params, "VALUE") {
            None => ValueKind::Inferred,
            Some(kind) if kind.eq_ignore_ascii_case("DATE") => ValueKind::Date,
            Some(kind) if kind.eq_ignore_ascii_case("DATE-TIME") => ValueKind::DateTime,
            Some(kind)
                if kind.eq_ignore_ascii_case("PERIOD") && property == DateProperty::Rdate =>
            {
                ValueKind::Period
            }
            Some(kind) => {
                tracing::warn!(
                    property = property.name(),
                    value_type = kind,
                    "Google recurrence line has a value type the property does not allow; its values are dropped"
                );
                continue;
            }
        };
        for value in values.split(',').map(str::trim).filter(|v| !v.is_empty()) {
            match normalise_value(value, kind, property, zone.as_ref()) {
                Some(normalised) => out.push(normalised),
                None => tracing::warn!(
                    property = property.name(),
                    value,
                    "Google recurrence value is malformed; it is dropped"
                ),
            }
        }
    }
    out
}

/// The content lines for one property's stored values. A stored string may be
/// a comma-packed list (the reader once kept one string per line), so it is
/// split before each value's form is classified. A period in `exdate` is
/// refused: RFC 5545 EXDATE has no PERIOD value type.
pub(super) fn write_lines(
    values: &[String],
    property: DateProperty,
) -> Result<Vec<String>, String> {
    let name = property.name();
    values
        .iter()
        .flat_map(|packed| packed.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            if value.contains('/') {
                if property == DateProperty::Exdate {
                    return Err(format!(
                        "EXDATE value {value:?} is a period, which EXDATE does not allow"
                    ));
                }
                Ok(format!("{name};VALUE=PERIOD:{value}"))
            } else if is_date(value) {
                Ok(format!("{name};VALUE=DATE:{value}"))
            } else {
                Ok(format!("{name}:{value}"))
            }
        })
        .collect()
}

/// The `VALUE` parameter a line declared, or `Inferred` when it named none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ValueKind {
    Inferred,
    Date,
    DateTime,
    Period,
}

/// A content line's `NAME=VALUE` parameters, in written order.
type Params<'a> = Vec<(&'a str, &'a str)>;

/// `NAME;P=V;...:VALUE` split at the first unquoted colon. Names are returned
/// as written; callers compare case-insensitively.
fn split_content_line(line: &str) -> Option<(&str, Params<'_>, &str)> {
    let mut in_quotes = false;
    let mut colon = None;
    for (index, ch) in line.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ':' if !in_quotes => {
                colon = Some(index);
                break;
            }
            _ => {}
        }
    }
    let colon = colon?;
    let (head, value) = (&line[..colon], &line[colon + 1..]);
    let mut parts = split_unquoted(head, ';').into_iter();
    let name = parts.next()?.trim();
    let params = parts
        .filter_map(|part| {
            let (key, value) = part.split_once('=')?;
            Some((key.trim(), value.trim().trim_matches('"')))
        })
        .collect();
    Some((name, params, value))
}

fn split_unquoted(text: &str, separator: char) -> Vec<&str> {
    let mut out = Vec::new();
    let mut in_quotes = false;
    let mut start = 0;
    for (index, ch) in text.char_indices() {
        if ch == '"' {
            in_quotes = !in_quotes;
        } else if ch == separator && !in_quotes {
            out.push(&text[start..index]);
            start = index + ch.len_utf8();
        }
    }
    out.push(&text[start..]);
    out
}

fn param<'a>(params: &[(&str, &'a str)], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(key))
        .map(|(_, value)| *value)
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

fn normalise_period(start: &str, end: &str, zone: Option<&TimeZone>) -> Option<String> {
    let (start_civil, start_utc) = parse_date_time(start)?;
    let zoned = match (start_utc, zone) {
        (false, Some(zone)) => Some((zone, resolve(zone, start_civil)?)),
        _ => None,
    };
    let start_text = match zoned {
        Some((_, at)) => utc_text(at),
        None if start_utc => start.to_ascii_uppercase(),
        None => start.to_owned(),
    };
    if end.starts_with(['P', 'p', '+', '-']) {
        let span: Span = end.parse().ok()?;
        let nominal = span.get_days() != 0 || span.get_weeks() != 0;
        return match (zoned, nominal) {
            (Some((zone, start_at)), true) => {
                // RFC 5545: days and weeks are nominal (wall clock in the
                // zone), the time part is exact and added after. The days
                // run from the RESOLVED start's wall time: a start inside a
                // gap has already moved forward, and adding to the written
                // wall time could land on the start instant itself.
                let days = Span::new().weeks(span.get_weeks()).days(span.get_days());
                let exact = Span::new()
                    .hours(span.get_hours())
                    .minutes(span.get_minutes())
                    .seconds(span.get_seconds());
                let end_civil = zone.to_datetime(start_at).checked_add(days).ok()?;
                let end = resolve(zone, end_civil)?.checked_add(exact).ok()?;
                (end > start_at).then(|| format!("{start_text}/{}", utc_text(end)))
            }
            _ => Some(format!("{start_text}/{}", end.to_ascii_uppercase())),
        };
    }
    let (end_civil, end_utc) = parse_date_time(end)?;
    let end_text = match (end_utc, zone) {
        (true, _) => end.to_ascii_uppercase(),
        (false, Some(zone)) => utc_text(resolve(zone, end_civil)?),
        (false, None) => end.to_owned(),
    };
    Some(format!("{start_text}/{end_text}"))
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
    if body.len() != 15 || !body.is_char_boundary(8) || !matches!(&body[8..9], "T" | "t") {
        return None;
    }
    let date = parse_date(&body[..8])?;
    let time = &body[9..];
    if !time.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let part = |range: std::ops::Range<usize>| time[range].parse::<i8>().ok();
    // RFC 5545 allows a leap second (60); jiff does not, so clamp it.
    let second = part(4..6)?.min(59);
    let time = jiff::civil::Time::new(part(0..2)?, part(2..4)?, second, 0).ok()?;
    Some((date.to_datetime(time), utc))
}

fn resolve(zone: &TimeZone, civil: DateTime) -> Option<Timestamp> {
    zone.to_ambiguous_timestamp(civil).compatible().ok()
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

    fn lines(values: &[&str]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn parameterised_exdate_forms_are_kept() {
        let recurrence = lines(&[
            "RRULE:FREQ=WEEKLY",
            "EXDATE;TZID=Europe/Oslo:20260330T090000",
            "exdate;value=date:20260406,20260413",
            "EXDATE:20260420T070000Z",
            "RDATE;TZID=\"Europe/Oslo\":20260501T090000",
        ]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Exdate),
            [
                "20260330T070000Z",
                "20260406",
                "20260413",
                "20260420T070000Z"
            ]
        );
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Rdate),
            ["20260501T070000Z"]
        );
    }

    #[test]
    fn zoned_exclusion_keeps_its_instant_across_read_and_write() {
        // Winter and summer offsets differ; each value resolves on its own date.
        let recurrence = lines(&["EXDATE;TZID=Europe/Oslo:20260301T090000,20260701T090000"]);
        let values = read_values(Some(&recurrence), DateProperty::Exdate);
        assert_eq!(values, ["20260301T080000Z", "20260701T070000Z"]);
        assert_eq!(
            write_lines(&values, DateProperty::Exdate).unwrap(),
            ["EXDATE:20260301T080000Z", "EXDATE:20260701T070000Z"]
        );
    }

    #[test]
    fn declared_value_type_must_match_the_payload() {
        let recurrence = lines(&[
            "EXDATE;VALUE=DATE:20260330T090000",
            "EXDATE;VALUE=DATE-TIME:20260331",
            "EXDATE;VALUE=PERIOD:20260401T090000Z/PT1H",
            "EXDATE:20260402T090000Z/PT1H",
            "EXDATE;VALUE=DATE-TIME:20260403T090000Z",
        ]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Exdate),
            ["20260403T090000Z"]
        );
        let period = lines(&["20260401T090000Z/PT1H"]);
        assert!(write_lines(&period, DateProperty::Exdate).is_err());
    }

    #[test]
    fn nominal_period_from_a_gap_start_stays_non_empty() {
        // Apia skipped 2011-12-30 entirely; the start resolves into Dec 31,
        // and one nominal day must run from there, not from the written date.
        let recurrence = lines(&["RDATE;VALUE=PERIOD;TZID=Pacific/Apia:20111230T120000/P1D"]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Rdate),
            ["20111230T220000Z/20111231T220000Z"]
        );
    }

    #[test]
    fn dst_fold_and_gap_follow_rfc_5545() {
        let recurrence = lines(&[
            "EXDATE;TZID=Europe/Oslo:20261025T023000",
            "EXDATE;TZID=Europe/Oslo:20260329T023000",
        ]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Exdate),
            ["20261025T003000Z", "20260329T013000Z"]
        );
    }

    #[test]
    fn dates_and_periods_write_their_value_type() {
        let stored = lines(&[
            "20260406,20260413",
            "20260420T070000Z",
            "20260501T070000Z/PT1H",
        ]);
        assert_eq!(
            write_lines(&stored, DateProperty::Rdate).unwrap(),
            [
                "RDATE;VALUE=DATE:20260406",
                "RDATE;VALUE=DATE:20260413",
                "RDATE:20260420T070000Z",
                "RDATE;VALUE=PERIOD:20260501T070000Z/PT1H",
            ]
        );
    }

    #[test]
    fn zoned_nominal_period_duration_runs_on_the_zone_clock() {
        // Noon Saturday to noon Sunday across the Oslo spring change is 23 hours.
        let recurrence = lines(&[
            "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260328T120000/P1D,20260328T120000/PT24H",
        ]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Rdate),
            [
                "20260328T110000Z/20260329T100000Z",
                "20260328T110000Z/PT24H"
            ]
        );
    }

    #[test]
    fn unresolvable_zone_and_malformed_values_are_dropped() {
        let recurrence = lines(&[
            "EXDATE;TZID=Not/AZone:20260330T090000",
            "EXDATE:20261340",
            "EXDATE:20260330T250000",
            "EXDATE:20260331T090000",
        ]);
        assert_eq!(
            read_values(Some(&recurrence), DateProperty::Exdate),
            ["20260331T090000"]
        );
    }
}
