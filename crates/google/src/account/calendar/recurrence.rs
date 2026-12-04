//! Google Calendar `recurrence` content lines <-> shared `EventRecurrence`.
//!
//! Google returns `recurrence` as RFC 5545 content lines, and an event written
//! by another client routinely carries parameterised forms:
//! `EXDATE;TZID=Europe/Oslo:20260330T090000`, `EXDATE;VALUE=DATE:20260330`,
//! `RDATE;VALUE=PERIOD:...`, comma-packed value lists. The value rules (zoned
//! value to UTC instant, date and period forms, the writer refusing what the
//! reader drops, the strict RFC 5545 duration grammar) are
//! `bifrost_types::calendar::recurrence_dates`, shared with every provider.
//! What stays here is Google's side: tokenising the `recurrence[]` strings and
//! resolving a `TZID` through the bundled IANA tzdb.
//!
//! A `TZID` the bundled tzdb cannot resolve drops that line's values with a
//! warning. Guessing it as floating would read it in the series zone, which
//! can name a different occurrence: an Outlook-style user would then see the
//! excluded meeting come back AND a valid meeting disappear on the next save,
//! which is worse than the excluded meeting alone coming back. Google stores
//! IANA zone ids, which the bundled tzdb covers, so this is a degraded path.
//!
//! A read reports whether the projection carried every line whole
//! ([`Recurrence::lossy`]): a dropped value, a second RRULE, an EXRULE, a line
//! of any other name or one that does not tokenise, and an RDATE/EXDATE
//! parameter other than one single-valued `TZID` and one `VALUE`. A Google recurrence patch
//! replaces the whole array, so the update path refuses one over a lossy
//! server state rather than delete what the projection could not show.

use bifrost_types::calendar::recurrence_dates::{
    self as rules, DateProperty, DateValueType, DateWriteRefusal,
};
use jiff::tz::TimeZone;

/// The shared projection of a `recurrence[]` array.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Recurrence {
    pub(super) rrule: Option<String>,
    pub(super) rdate: Vec<String>,
    pub(super) exdate: Vec<String>,
    /// Some line was not carried whole (see the module doc).
    pub(super) lossy: bool,
}

/// Project Google's `recurrence` array.
pub(super) fn read(lines: Option<&[String]>) -> Recurrence {
    let mut out = Recurrence::default();
    for line in lines.unwrap_or_default() {
        let Some((name, params, values)) = split_content_line(line) else {
            tracing::warn!(
                line,
                "Google recurrence line does not tokenise; it is dropped"
            );
            out.lossy = true;
            continue;
        };
        let property = if name.eq_ignore_ascii_case("RRULE") {
            if out.rrule.is_some() || !params.is_empty() {
                // RFC 5545 deprecates several RRULEs and leaves the set they
                // make undefined, but other clients still write them; the
                // shared model holds one, so the projection shows the first.
                // A parameter on the rule is not carried either.
                out.lossy = true;
            }
            if out.rrule.is_none() {
                out.rrule = Some(values.to_owned());
            }
            continue;
        } else if name.eq_ignore_ascii_case("RDATE") {
            DateProperty::Rdate
        } else if name.eq_ignore_ascii_case("EXDATE") {
            DateProperty::Exdate
        } else {
            // EXRULE (which Google documents) or anything else the shared
            // model has no field for.
            out.lossy = true;
            continue;
        };
        let target = match property {
            DateProperty::Exdate => &mut out.exdate,
            _ => &mut out.rdate,
        };
        if !has_only_date_params(&params) {
            tracing::warn!(
                line,
                "Google recurrence line carries a parameter a replacement would not write back"
            );
            out.lossy = true;
        }
        if !read_line(&params, values, property, target) {
            out.lossy = true;
        }
    }
    out
}

/// Whether a date line's parameters are at most one `TZID` and one `VALUE`,
/// each single-valued: the only ones the shared writer emits. Anything else
/// (an `X-` parameter, a repeated `TZID`, `VALUE=DATE-TIME,DATE-TIME`) the
/// values still read past, but a replacement would rewrite the line without
/// it, so the line is not carried whole. `param` alone would pass over a
/// repeat silently. The same rule as CalDAV's.
fn has_only_date_params(params: &[(&str, &str)]) -> bool {
    let mut tzid = false;
    let mut value = false;
    params.iter().all(|(name, text)| {
        let slot = if name.eq_ignore_ascii_case("TZID") {
            &mut tzid
        } else if name.eq_ignore_ascii_case("VALUE") {
            &mut value
        } else {
            return false;
        };
        let first = !std::mem::replace(slot, true);
        first && !text.contains(',')
    })
}

/// Pushes the line's values; false when any of them was dropped.
fn read_line(
    params: &[(&str, &str)],
    values: &str,
    property: DateProperty,
    out: &mut Vec<String>,
) -> bool {
    let zone = match param(params, "TZID") {
        Some(id) => match TimeZone::get(id) {
            Ok(zone) => Some(zone),
            Err(error) => {
                tracing::warn!(
                    property = property.name(),
                    tzid = id,
                    %error,
                    "Google recurrence line names a zone the tzdb cannot resolve; its values are dropped"
                );
                return false;
            }
        },
        None => None,
    };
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
        match rules::normalise_value(property, value_type, zone.as_ref(), value) {
            Some(normalised) => out.push(normalised),
            None => {
                tracing::warn!(
                    property = property.name(),
                    value,
                    "Google recurrence value is malformed; it is dropped"
                );
                complete = false;
            }
        }
    }
    complete
}

/// The content lines for one property's stored values, through the shared
/// writer: an empty member, a period in `exdate` and anything the reader
/// would drop are refused with the caller-facing message returned here.
pub(super) fn write_lines(
    values: &[String],
    property: DateProperty,
) -> Result<Vec<String>, String> {
    let mut lines = Vec::new();
    for packed in values {
        lines.extend(rules::write_lines(property, packed).map_err(
            |refusal: DateWriteRefusal| {
                format!("{} value {packed:?} {}", property.name(), refusal.reason())
            },
        )?);
    }
    Ok(lines)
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

    fn exdate(values: &[&str]) -> Vec<String> {
        read(Some(&lines(values))).exdate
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
        assert_eq!(
            read.exdate,
            [
                "20260330T070000Z",
                "20260406",
                "20260413",
                "20260420T070000Z"
            ]
        );
        assert_eq!(read.rdate, ["20260501T070000Z"]);
        assert_eq!(read.rrule.as_deref(), Some("FREQ=WEEKLY"));
        assert!(!read.lossy);
    }

    #[test]
    fn zoned_exclusion_keeps_its_instant_across_read_and_write() {
        // Winter and summer offsets differ; each value resolves on its own date.
        let values = exdate(&["EXDATE;TZID=Europe/Oslo:20260301T090000,20260701T090000"]);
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
        let read = read(Some(&recurrence));
        assert_eq!(read.exdate, ["20260403T090000Z"]);
        assert!(read.lossy);
        let period = lines(&["20260401T090000Z/PT1H"]);
        assert!(write_lines(&period, DateProperty::Exdate).is_err());
    }

    #[test]
    fn nominal_period_from_a_gap_start_stays_non_empty() {
        // Apia skipped 2011-12-30 entirely; the start resolves into Dec 31,
        // and one nominal day must run from there, not from the written date.
        let recurrence = lines(&["RDATE;VALUE=PERIOD;TZID=Pacific/Apia:20111230T120000/P1D"]);
        assert_eq!(
            read(Some(&recurrence)).rdate,
            ["20111230T220000Z/20111231T220000Z"]
        );
    }

    #[test]
    fn dst_fold_and_gap_follow_rfc_5545() {
        assert_eq!(
            exdate(&[
                "EXDATE;TZID=Europe/Oslo:20261025T023000",
                "EXDATE;TZID=Europe/Oslo:20260329T023000",
            ]),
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
            read(Some(&recurrence)).rdate,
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
        let read = read(Some(&recurrence));
        assert_eq!(read.exdate, ["20260331T090000"]);
        assert!(read.lossy);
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
        assert!(read(Some(&lines(&["RRULE;X-FOO=1:FREQ=DAILY"]))).lossy);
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
        }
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
    fn the_writer_refuses_what_the_reader_would_drop() {
        for (values, property) in [
            (lines(&["20261340"]), DateProperty::Exdate),
            (lines(&["20260406,,20260413"]), DateProperty::Exdate),
            (lines(&["20260501T090000Z/PT1.5H"]), DateProperty::Rdate),
            (
                lines(&["20260501T100000Z/20260501T090000Z"]),
                DateProperty::Rdate,
            ),
        ] {
            assert!(write_lines(&values, property).is_err(), "{values:?}");
        }
    }
}
