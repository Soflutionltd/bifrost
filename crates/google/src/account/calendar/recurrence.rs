//! Google Calendar `recurrence` content lines <-> shared `EventRecurrence`.
//!
//! Google returns `recurrence` as RFC 5545 content lines, and an event written
//! by another client routinely carries parameterised forms:
//! `EXDATE;TZID=Europe/Oslo:20260330T090000`, `EXDATE;VALUE=DATE:20260330`,
//! `RDATE;VALUE=PERIOD:...`, comma-packed value lists. The value rules (every
//! value put on the series clock, the event start's `timeZone`; date and
//! period forms; the writer converting keys to the clock the start is written
//! in; the strict RFC 5545 duration grammar) are
//! `bifrost_types::calendar::recurrence_dates`, shared with every provider.
//! What stays here is Google's side: tokenising the `recurrence[]` strings and
//! resolving a `TZID` through the bundled IANA tzdb. Lines are written with
//! `TZID=` the start's `timeZone`, or in UTC when the start names none.
//!
//! A value that must be converted through a `TZID` the bundled tzdb cannot
//! resolve is dropped with a warning. Guessing it as floating would read it in
//! the series zone, which can name a different occurrence: an Outlook-style
//! user would then see the excluded meeting come back AND a valid meeting
//! disappear on the next save, which is worse than the excluded meeting alone
//! coming back. Google stores IANA zone ids, which the bundled tzdb covers, so
//! this is a degraded path.
//!
//! A read reports whether the projection carried every line whole
//! ([`Recurrence::lossy`]): a dropped value, a second RRULE, an EXRULE, a line
//! of any other name or one that does not tokenise, and an RDATE/EXDATE
//! parameter other than one single-valued `TZID` and one `VALUE`. A Google recurrence patch
//! replaces the whole array. A schedule replacement refuses a lossy server
//! state because it would delete what the projection could not show.
//! Rule-only and end-only edits retain native date lines verbatim. A loss
//! that leaves the shown schedule unequal to the series' also marks the read
//! [`Recurrence::incomplete`], so a copy of it is refused as a replacement
//! schedule or as create input.

use bifrost_types::calendar::recurrence_dates::{
    self as rules, DateProperty, DateValueType, DateWriteRefusal, LineZone,
};
use bifrost_types::calendar::{
    OccurrenceKey, RecurrenceDate, RecurrenceEnd, RecurrenceEndKind, RecurrenceRule,
    RecurrenceUntil, SeriesClock,
};
use bifrost_types::{EventTime, EventTimeKind};
use jiff::tz::TimeZone;

/// The shared projection of a `recurrence[]` array.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Recurrence {
    pub(super) rrule: Option<String>,
    pub(super) rdate: Vec<RecurrenceDate>,
    pub(super) exdate: Vec<OccurrenceKey>,
    /// Some line was not carried whole (see the module doc).
    pub(super) lossy: bool,
    /// The shown schedule may not be the series': a date value was dropped,
    /// two keys name one instant, a date line's `TZID` or `VALUE` is
    /// ambiguous, or a second RRULE, an EXRULE or a line of another name (or
    /// one that does not tokenise) was left out. The shared
    /// `EventRecurrence::incomplete`. A loss that leaves the schedule intact
    /// (an extension parameter, a parameter on the RRULE) is only `lossy`.
    pub(super) incomplete: bool,
}

/// The clock a Google series' keys are on: its start's `timeZone`, else the
/// start's own offset.
pub(super) fn series_clock(start: &bifrost_types::EventTime) -> SeriesClock {
    SeriesClock::of_start(start, |name| TimeZone::get(name).ok())
}

/// Project Google's `recurrence` array onto `series`.
pub(super) fn read(lines: Option<&[String]>, series: &SeriesClock) -> Recurrence {
    let mut out = Recurrence::default();
    for line in lines.unwrap_or_default() {
        let Some((name, params, values)) = split_content_line(line) else {
            tracing::warn!(
                line,
                "Google recurrence line does not tokenise; it is dropped"
            );
            // It may have been a date line, whose values are now missing.
            out.lossy = true;
            out.incomplete = true;
            continue;
        };
        let property = match line_kind(name) {
            Some(LineKind::Rule) => {
                if out.rrule.is_some() {
                    // RFC 5545 deprecates several RRULEs and leaves the set they
                    // make undefined, but other clients still write them; the
                    // shared model holds one, so the projection shows the first.
                    // The shown schedule is then not the series', so the read is
                    // incomplete: a copy of it written onto another series (or
                    // onto this one after a repair) would replace a schedule with
                    // one rule of it, and an Outlook user would see meetings
                    // vanish. The input refusal reads this flag.
                    out.lossy = true;
                    out.incomplete = true;
                }
                if !params.is_empty() {
                    // A parameter on the rule is not carried, but RRULE has no
                    // schedule-defining parameter (its parts follow the colon), so
                    // the shown rule is still the schedule: lossy, not incomplete.
                    out.lossy = true;
                }
                if out.rrule.is_none() {
                    out.rrule = Some(values.to_owned());
                }
                continue;
            }
            Some(LineKind::Date(property)) => property,
            None => {
                // EXRULE (which Google documents) or anything else the shared
                // model has no field for. An EXRULE removes occurrences and an
                // unknown line's meaning is unknown, so the shown schedule may
                // not be the series': incomplete, as for a second RRULE.
                out.lossy = true;
                out.incomplete = true;
                continue;
            }
        };
        match date_params(&params) {
            DateParams::Carried => {}
            DateParams::Extra => {
                tracing::warn!(
                    line,
                    "Google recurrence line carries a parameter a replacement would not write back"
                );
                out.lossy = true;
            }
            DateParams::Ambiguous => {
                tracing::warn!(
                    line,
                    "Google recurrence line repeats TZID or VALUE or lists several; which one its values are under is ambiguous"
                );
                out.lossy = true;
                out.incomplete = true;
            }
        }
        let mut read = Vec::new();
        if !read_line(&params, values, property, series, &mut read) {
            out.lossy = true;
            out.incomplete = true;
        }
        for value in read {
            match (property, value) {
                (DateProperty::Exdate, RecurrenceDate::Occurrence(key)) => out.exdate.push(key),
                (DateProperty::Exdate, _) => {}
                (_, value) => out.rdate.push(value),
            }
        }
    }
    if rules::aliased_keys(
        series,
        rules::rdate_keys(&out.rdate)
            .collect::<Vec<_>>()
            .iter()
            .chain(&out.exdate),
    ) {
        out.incomplete = true;
    }
    out
}

enum LineKind {
    Rule,
    Date(DateProperty),
}

fn line_kind(name: &str) -> Option<LineKind> {
    if name.eq_ignore_ascii_case("RRULE") {
        Some(LineKind::Rule)
    } else if name.eq_ignore_ascii_case("RDATE") {
        Some(LineKind::Date(DateProperty::Rdate))
    } else if name.eq_ignore_ascii_case("EXDATE") {
        Some(LineKind::Date(DateProperty::Exdate))
    } else {
        None
    }
}

/// The native array, with the position and header of its one rule. Date
/// values need no decoding: a repeat edit should keep even dates the reader
/// cannot show, so a cancelled meeting stays cancelled.
pub(super) struct StoredLines<'a> {
    lines: &'a [String],
    rule: Option<(usize, &'a str)>,
}

impl<'a> StoredLines<'a> {
    pub(super) fn parse(lines: Option<&'a [String]>) -> Result<Self, &'static str> {
        const UNMODELLED: &str =
            "Google event recurrence holds an unrecognized line or multiple rules";
        let lines = lines.unwrap_or_default();
        let mut rule = None;
        for (index, line) in lines.iter().enumerate() {
            let (name, _, value) = split_content_line(line).ok_or(UNMODELLED)?;
            match line_kind(name) {
                Some(LineKind::Rule) if rule.is_none() => rule = Some((index, value)),
                Some(LineKind::Date(_)) => {}
                _ => return Err(UNMODELLED),
            }
        }
        Ok(Self { lines, rule })
    }

    pub(super) fn has_dates(&self) -> bool {
        self.lines.len() > usize::from(self.rule.is_some())
    }

    /// Whether the array holds a value keyed on the series clock: an RDATE
    /// or EXDATE line, or a rule with an `UNTIL` (or one that does not parse,
    /// so its cutoff cannot be ruled out). A start move strands such a value.
    pub(super) fn holds_clock_keys(&self) -> bool {
        self.has_dates()
            || self.rule.is_some_and(|(_, value)| {
                value
                    .parse::<RecurrenceRule>()
                    .map_or(true, |rule| rule.until().is_some())
            })
    }

    pub(super) fn replace_rule(
        &self,
        rule: &RecurrenceRule,
        start: &EventTime,
    ) -> Result<Vec<String>, &'static str> {
        let mut lines = self.lines.to_vec();
        let mut replacement = format!("RRULE:{rule}");
        if let Some(until) = rule.until() {
            let native = until_on_clock(until, start)?;
            if native != until {
                let edited = RecurrenceEnd::until(native)
                    .and_then(|end| end.applied_to(rule.as_str()))
                    .map_err(|_| UNREPRESENTABLE_END)?;
                replacement = format!("RRULE:{edited}");
            }
        }
        if let Some((index, _)) = self.rule {
            lines[index] = replacement;
        } else {
            lines.insert(0, replacement);
        }
        Ok(lines)
    }

    pub(super) fn replace_end(
        &self,
        end: &RecurrenceEnd,
        start: &EventTime,
    ) -> Result<Vec<String>, &'static str> {
        let (index, value) = self
            .rule
            .ok_or("Google end-only edits require a stored RRULE")?;
        let rule: RecurrenceRule = value
            .parse()
            .map_err(|_| "Google event holds an invalid RRULE")?;
        let converted;
        let end = if let RecurrenceEndKind::Until(until) = end.kind() {
            converted = RecurrenceEnd::until(until_on_clock(until, start)?)
                .map_err(|_| UNREPRESENTABLE_END)?;
            &converted
        } else {
            end
        };
        let edited = end
            .applied_to(rule.as_str())
            .map_err(|_| UNREPRESENTABLE_END)?;
        let mut lines = self.lines.to_vec();
        let original = &self.lines[index];
        let header = &original[..original.len() - value.len()];
        lines[index] = format!("{header}{edited}");
        Ok(lines)
    }
}

const UNREPRESENTABLE_END: &str =
    "Google recurrence UNTIL cannot be written exactly on the series clock";

/// Whether a cutoff already on `start`'s clock (`until_on_clock`) falls
/// before it, compared in the cutoff's own domain: a date against the
/// start's date, a UTC date-time against the start's instant, a floating one
/// against its wall clock. `UNTIL` is inclusive, so equality is not before.
/// A start the comparison cannot read is never judged before.
pub(super) fn until_precedes_start(until: RecurrenceUntil, start: &EventTime) -> bool {
    use RecurrenceUntil::{Date, DateTime};

    let wall = |date: jiff::civil::Date, hour: u8, minute: u8, second: u8| {
        let time = jiff::civil::Time::new(
            i8::try_from(hour).ok()?,
            i8::try_from(minute).ok()?,
            i8::try_from(second.min(59)).ok()?,
            0,
        )
        .ok()?;
        Some(date.to_datetime(time))
    };
    match until {
        Date(date) => start
            .local_datetime()
            .is_some_and(|local| date < local.date()),
        DateTime {
            date,
            hour,
            minute,
            second,
            utc: true,
        } => wall(date, hour, minute, second)
            .and_then(|civil| TimeZone::UTC.to_timestamp(civil).ok())
            .zip(start.instant())
            .is_some_and(|(cutoff, at)| cutoff < at),
        DateTime {
            date,
            hour,
            minute,
            second,
            utc: false,
        } => wall(date, hour, minute, second)
            .zip(start.local_datetime())
            .is_some_and(|(cutoff, local)| cutoff < local),
        _ => false,
    }
}

pub(super) fn until_on_clock(
    until: RecurrenceUntil,
    start: &EventTime,
) -> Result<RecurrenceUntil, &'static str> {
    use RecurrenceUntil::{Date, DateTime};

    let native = match (start.kind(), until) {
        (EventTimeKind::Date(_), Date(_))
        | (EventTimeKind::Offset(_) | EventTimeKind::Zoned(_), DateTime { utc: true, .. })
        | (EventTimeKind::Floating(_), DateTime { utc: false, .. }) => until,
        (
            EventTimeKind::Offset(_) | EventTimeKind::Zoned(_),
            DateTime {
                date,
                hour,
                minute,
                second,
                utc: false,
            },
        ) => {
            // A fold or gap has no single instant for the requested cutoff.
            // Refuse instead of cutting a meeting the user meant to keep.
            // A leap second has no exact representation in jiff.
            if second == 60 {
                return Err(UNREPRESENTABLE_END);
            }
            let local = date.at(
                i8::try_from(hour).map_err(|_| UNREPRESENTABLE_END)?,
                i8::try_from(minute).map_err(|_| UNREPRESENTABLE_END)?,
                i8::try_from(second).map_err(|_| UNREPRESENTABLE_END)?,
                0,
            );
            let clock = series_clock(start);
            let at = clock
                .zone()
                .ok_or(UNREPRESENTABLE_END)?
                .to_ambiguous_timestamp(local)
                .unambiguous()
                .map_err(|_| UNREPRESENTABLE_END)?;
            let utc = TimeZone::UTC.to_datetime(at);
            DateTime {
                date: utc.date(),
                hour: u8::try_from(utc.hour()).map_err(|_| UNREPRESENTABLE_END)?,
                minute: u8::try_from(utc.minute()).map_err(|_| UNREPRESENTABLE_END)?,
                second: u8::try_from(utc.second()).map_err(|_| UNREPRESENTABLE_END)?,
                utc: true,
            }
        }
        _ => return Err(UNREPRESENTABLE_END),
    };
    Ok(native)
}

/// How a date line's parameters stand against the shared writer, which emits
/// at most one `TZID` and one `VALUE`, each single-valued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DateParams {
    /// Only what the writer emits.
    Carried,
    /// Any other parameter (`X-ORIGIN=sync`). Google documents no parameter
    /// beyond `TZID` and `VALUE` that changes what a date line means, so the
    /// values are taken to mean what they say and a copy reproduces the
    /// schedule; but a replacement would rewrite the line without it, so
    /// the line is not carried whole.
    Extra,
    /// A repeated or multi-valued `TZID` or `VALUE`. For a repeat `param`
    /// reads the first, and a reader taking another would put the values on
    /// another clock or type; a comma list is passed whole and names no one
    /// zone or type. Either way the dates read are not known to be the
    /// series' own.
    Ambiguous,
}

/// Classifies a date line's parameters. The carried-whole rule is CalDAV's.
fn date_params(params: &[(&str, &str)]) -> DateParams {
    let mut tzid = false;
    let mut value = false;
    let mut out = DateParams::Carried;
    for (name, text) in params {
        let slot = if name.eq_ignore_ascii_case("TZID") {
            &mut tzid
        } else if name.eq_ignore_ascii_case("VALUE") {
            &mut value
        } else {
            out = DateParams::Extra;
            continue;
        };
        if std::mem::replace(slot, true) || text.contains(',') {
            return DateParams::Ambiguous;
        }
    }
    out
}

/// Pushes the line's values; false when any of them was dropped.
fn read_line(
    params: &[(&str, &str)],
    values: &str,
    property: DateProperty,
    series: &SeriesClock,
    out: &mut Vec<RecurrenceDate>,
) -> bool {
    let tzid = param(params, "TZID");
    let zone = tzid.and_then(|id| TimeZone::get(id).ok());
    let line = tzid.map(|name| LineZone {
        name,
        zone: zone.as_ref(),
    });
    let Some(value_type) = DateValueType::from_param(property, param(params, "VALUE")) else {
        tracing::warn!(
            property = property.name(),
            value_type = param(params, "VALUE"),
            "Google recurrence line has a value type the property does not allow; its values are dropped"
        );
        return false;
    };
    let mut complete = true;
    for value in values.split(',').map(str::trim) {
        match rules::read_value(property, value_type, line, series, value) {
            Some(read) => out.push(read),
            None => {
                tracing::warn!(
                    property = property.name(),
                    value,
                    tzid,
                    "Google recurrence value cannot be put on the series clock; it is dropped"
                );
                complete = false;
            }
        }
    }
    complete
}

/// The content lines for one property's values, on the clock of the start
/// they are written beside (`series`): its `timeZone` as `TZID=`, or UTC when
/// it names none. A key that cannot be converted, or a period that runs
/// backwards, is refused with the caller-facing message returned here.
pub(super) fn write_lines(
    values: &[RecurrenceDate],
    property: DateProperty,
    series: &SeriesClock,
) -> Result<Vec<String>, String> {
    rules::write_lines(property, values, series, series).map_err(|refusal: DateWriteRefusal| {
        format!("{} value {}", property.name(), refusal.reason())
    })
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
    if name.is_empty() {
        return None;
    }
    // A parameter with no `=` does not tokenise: dropping it silently could
    // turn `TZID` into a floating value the loss check never sees.
    let params = parts
        .map(|part| {
            let (key, value) = part.split_once('=')?;
            Some((key.trim(), value.trim().trim_matches('"')))
        })
        .collect::<Option<_>>()?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(values: &[&str]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    fn oslo() -> SeriesClock {
        SeriesClock::named("Europe/Oslo", TimeZone::get("Europe/Oslo").ok())
    }

    /// `read` on an Oslo series.
    fn read(lines: Option<&[String]>) -> Recurrence {
        super::read(lines, &oslo())
    }

    fn strings<T: std::fmt::Display>(values: &[T]) -> Vec<String> {
        values.iter().map(ToString::to_string).collect()
    }

    fn exdate(values: &[&str]) -> Vec<String> {
        strings(&read(Some(&lines(values))).exdate)
    }

    fn dates(values: &[&str]) -> Vec<RecurrenceDate> {
        values
            .iter()
            .map(|value| RecurrenceDate::from(value.parse::<OccurrenceKey>().unwrap()))
            .collect()
    }

    #[test]
    fn partial_recurrence_end_refuses_cutoffs_without_an_exact_native_value() {
        let start =
            EventTime::parse("2026-03-01T09:00:00+01:00", Some("Europe/Oslo".to_owned())).unwrap();
        let lines = lines(&["RRULE:FREQ=DAILY;COUNT=4"]);
        let stored = StoredLines::parse(Some(&lines)).unwrap();
        for cutoff in [
            "20261025T023000", // fold
            "20260329T023000", // gap
            "20260601T090060", // leap second requiring conversion
            "20260601",        // DATE on a timed series
        ] {
            let rule: RecurrenceRule = format!("FREQ=DAILY;UNTIL={cutoff}").parse().unwrap();
            let end = RecurrenceEnd::until(rule.until().unwrap()).unwrap();
            assert_eq!(stored.replace_end(&end, &start), Err(UNREPRESENTABLE_END));
        }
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
        let read = read(Some(&recurrence));
        // A UTC exclusion lands on the Oslo wall clock it names.
        assert_eq!(
            strings(&read.exdate),
            [
                "2026-03-30T09:00:00",
                "2026-04-06",
                "2026-04-13",
                "2026-04-20T09:00:00"
            ]
        );
        assert_eq!(strings(&read.rdate), ["2026-05-01T09:00:00"]);
        assert_eq!(read.rrule.as_deref(), Some("FREQ=WEEKLY"));
        assert!(!read.lossy);
        assert!(!read.incomplete);
    }

    #[test]
    fn zoned_exclusion_keeps_its_slot_across_read_and_write() {
        let values = exdate(&["EXDATE;TZID=Europe/Oslo:20260301T090000,20260701T090000"]);
        assert_eq!(values, ["2026-03-01T09:00:00", "2026-07-01T09:00:00"]);
        assert_eq!(
            write_lines(
                &dates(&["2026-03-01T09:00:00", "2026-07-01T09:00:00"]),
                DateProperty::Exdate,
                &oslo()
            )
            .unwrap(),
            [
                "EXDATE;TZID=Europe/Oslo:20260301T090000",
                "EXDATE;TZID=Europe/Oslo:20260701T090000"
            ]
        );
        // A start with no `timeZone` is written with its offset, so its keys
        // go out in UTC.
        let offset = series_clock(&bifrost_types::EventTime::from_observed(
            "2026-03-01T09:00:00+01:00",
            None,
        ));
        assert_eq!(
            write_lines(
                &dates(&["2026-03-02T09:00:00"]),
                DateProperty::Exdate,
                &offset
            )
            .unwrap(),
            ["EXDATE:20260302T080000Z"]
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
        let read = read(Some(&recurrence));
        assert_eq!(strings(&read.exdate), ["2026-04-03T11:00:00"]);
        assert!(read.lossy);
        assert!(read.incomplete);
    }

    #[test]
    fn nominal_period_on_another_clock_keeps_its_length() {
        // Apia skipped 2011-12-30 entirely; the start resolves into Dec 31,
        // and one nominal day runs from there on the Apia clock. On the Oslo
        // series clock that period is carried by its end.
        let recurrence = lines(&["RDATE;VALUE=PERIOD;TZID=Pacific/Apia:20111230T120000/P1D"]);
        assert_eq!(
            strings(&read(Some(&recurrence)).rdate),
            ["2011-12-30T23:00:00/2011-12-31T23:00:00"]
        );
    }

    #[test]
    fn dst_fold_and_gap_keep_their_written_slot() {
        assert_eq!(
            exdate(&[
                "EXDATE;TZID=Europe/Oslo:20261025T023000",
                "EXDATE;TZID=Europe/Oslo:20260329T023000",
            ]),
            ["2026-10-25T02:30:00", "2026-03-29T02:30:00"]
        );
        // The second pass of the fall-back hour names no Oslo key.
        let second_pass = read(Some(&lines(&["EXDATE:20261025T013000Z"])));
        assert!(second_pass.exdate.is_empty());
        assert!(second_pass.incomplete);
        // A written gap time and the time after the gap name one instant.
        let aliased = read(Some(&lines(&[
            "RDATE;TZID=Europe/Oslo:20260329T023000",
            "EXDATE:20260329T013000Z",
        ])));
        assert!(aliased.incomplete);
        assert!(!aliased.lossy);
    }

    #[test]
    fn dates_and_periods_write_their_value_type() {
        let mut stored = dates(&["2026-04-06", "2026-04-20T09:00:00"]);
        stored.push(RecurrenceDate::Period(bifrost_types::calendar::Period {
            start: "2026-05-01T09:00:00".parse().unwrap(),
            end: bifrost_types::calendar::PeriodEnd::Duration(
                rules::RfcDuration::parse("PT1H").unwrap(),
            ),
        }));
        assert_eq!(
            write_lines(&stored, DateProperty::Rdate, &oslo()).unwrap(),
            [
                "RDATE;VALUE=DATE:20260406",
                "RDATE;TZID=Europe/Oslo:20260420T090000",
                "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260501T090000/PT1H",
            ]
        );
    }

    #[test]
    fn zoned_nominal_period_duration_stays_on_the_zone_clock() {
        // Noon Saturday to noon Sunday across the Oslo spring change: on the
        // series' own clock both durations are kept as written.
        let recurrence = lines(&[
            "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260328T120000/P1D,20260328T120000/PT24H",
        ]);
        assert_eq!(
            strings(&read(Some(&recurrence)).rdate),
            ["2026-03-28T12:00:00/P1D", "2026-03-28T12:00:00/PT24H"]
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
        let read = read(Some(&recurrence));
        assert_eq!(strings(&read.exdate), ["2026-03-31T09:00:00"]);
        assert!(read.lossy);
        assert!(read.incomplete);
    }

    #[test]
    fn every_line_the_projection_cannot_carry_marks_it_lossy() {
        for extra in [
            "RRULE:FREQ=MONTHLY",
            "EXRULE:FREQ=WEEKLY;BYDAY=FR",
            "no colon here",
            "EXDATE;TZID:20260603T090000",
            "RRULE;X-FOO=1:FREQ=DAILY",
            "RDATE;VALUE=PERIOD:20260501T090000Z/PT1.5H",
            "EXDATE:20260406,,20260413",
        ] {
            let recurrence = lines(&["rrule:FREQ=WEEKLY", extra]);
            let read = read(Some(&recurrence));
            assert!(read.lossy, "{extra:?}");
            assert_eq!(read.rrule.as_deref(), Some("FREQ=WEEKLY"), "{extra:?}");
        }
        assert!(!read(None).lossy);
        // A line that does not tokenise may have held dates.
        assert!(read(Some(&lines(&["EXDATE;TZID:20260603T090000"]))).incomplete);
        assert!(read(Some(&lines(&["RRULE;X-FOO=1:FREQ=DAILY"]))).lossy);
    }

    /// A line left out that changes the schedule marks the read incomplete,
    /// so a copy is refused as input; a parameter on the rule does not.
    #[test]
    fn a_left_out_schedule_line_marks_it_incomplete() {
        for extra in [
            "RRULE:FREQ=MONTHLY",
            "EXRULE:FREQ=WEEKLY;BYDAY=FR",
            "X-SOMETHING:FREQ=DAILY",
        ] {
            let read = read(Some(&lines(&["RRULE:FREQ=WEEKLY", extra])));
            assert!(read.incomplete, "{extra:?}");
        }
        let param = read(Some(&lines(&["RRULE;X-FOO=1:FREQ=DAILY"])));
        assert!(param.lossy);
        assert!(!param.incomplete);
    }

    /// A date line's values read past a parameter the writer would not emit
    /// back, but the line is then not carried whole.
    #[test]
    fn a_date_parameter_the_writer_drops_marks_it_lossy() {
        for line in [
            "EXDATE;X-ORIGIN=sync:20260330T090000Z",
            "EXDATE;TZID=Europe/Oslo;TZID=Europe/Oslo:20260330T090000",
            "RDATE;X-NOTE=x:20260330T090000Z",
            "EXDATE;VALUE=DATE;value=DATE:20260330",
        ] {
            let read = read(Some(&lines(&[line])));
            assert!(read.lossy, "{line:?}");
            // The values themselves still read.
            assert_eq!(read.exdate.len() + read.rdate.len(), 1, "{line:?}");
            // An extension parameter leaves the values meaning what they
            // say; a repeated TZID or VALUE leaves which clock or type they
            // are on open.
            let ambiguous = !line.contains("X-");
            assert_eq!(read.incomplete, ambiguous, "{line:?}");
        }
        // A UTC value reads under any zone, so only the classifier marks it.
        let listed = read(Some(&lines(&[
            "EXDATE;TZID=\"Europe/Oslo,UTC\":20260330T090000Z",
        ])));
        assert_eq!(listed.exdate.len(), 1);
        assert!(listed.incomplete);
        // A multi-valued VALUE is no value type at all, so that line's
        // values are dropped as well.
        assert!(
            read(Some(&lines(&[
                "EXDATE;VALUE=DATE-TIME,DATE-TIME:20260330T090000Z"
            ])))
            .lossy
        );
        for line in [
            "EXDATE;TZID=Europe/Oslo;VALUE=DATE-TIME:20260330T090000",
            "EXDATE;VALUE=DATE-TIME;TZID=Europe/Oslo:20260330T090000",
            "EXDATE;VALUE=DATE:20260330",
        ] {
            let read = read(Some(&lines(&[line])));
            assert!(!read.lossy, "{line:?}");
            assert_eq!(read.exdate.len(), 1, "{line:?}");
        }
    }

    #[test]
    fn the_writer_refuses_what_it_cannot_convert_or_order() {
        let backwards = [RecurrenceDate::Period(bifrost_types::calendar::Period {
            start: "2026-05-01T10:00:00".parse().unwrap(),
            end: bifrost_types::calendar::PeriodEnd::At("2026-05-01T09:00:00".parse().unwrap()),
        })];
        assert!(write_lines(&backwards, DateProperty::Rdate, &oslo()).is_err());
        // A key on an unresolvable clock cannot be written in UTC.
        let custom = SeriesClock::named("Custom/Office", None);
        assert!(
            write_lines(
                &dates(&["2026-05-01T09:00:00"]),
                DateProperty::Exdate,
                &custom
            )
            .is_ok()
        );
    }
}
