//! A resource's own VTIMEZONE components, evaluated (RFC 5545 section 3.6.5).
//!
//! The writers check the bounds they put on the wire against the definitions
//! the written body carries, because that is what the server reads them by: a
//! patch keeps the resource's VTIMEZONE verbatim, and an event created by a
//! client whose zone differs from the tz database's means what its component
//! says. The projection does not use this yet: every projected instant is
//! still the tz database's (see `event_time_from_property`).
//!
//! Evaluation covers the observance forms calendar clients write: discrete
//! onsets (`DTSTART` plus `RDATE` lists, the form this crate's own
//! `vtimezone_component` writes) and yearly rules (`FREQ=YEARLY` with at most
//! one `BYMONTH`, one `BYDAY` weekday with an optional ordinal, a
//! `BYMONTHDAY` list, `BYSETPOS` of 1 or -1, `UNTIL` or `COUNT`, `INTERVAL`
//! 1), which is what Outlook, Apple, Google and Thunderbird emit. Anything
//! else makes the whole component unevaluable, and a caller that needs it
//! refuses rather than guesses.

use std::collections::HashMap;

use caldata::{ContentLineParser, LineReader};
use jiff::tz::Offset;
use jiff::{Timestamp, civil};

use super::Prop;

/// How far past the asked-about year transitions are generated: a value in
/// late December can sit before an onset of the next year's rule in UTC.
const YEARS_AHEAD: i16 = 1;

/// One VTIMEZONE's transitions, or why it cannot be evaluated.
#[derive(Debug, Clone)]
pub(super) enum Definition {
    /// Observances this module evaluates.
    Rules(Vec<Observance>),
    /// A component with no observance at all (the bare form a writer emits
    /// for a zone it cannot describe): it names the TZID and defines nothing,
    /// so the server resolves the name itself.
    Bare,
    /// An observance in a form this module does not evaluate.
    Unevaluable,
}

/// One STANDARD or DAYLIGHT block.
#[derive(Debug, Clone)]
pub(super) struct Observance {
    start: civil::DateTime,
    from: Offset,
    to: Offset,
    rdates: Vec<Onset>,
    rule: Option<YearlyRule>,
}

/// An `RDATE` onset: local (read in the offset before it) or UTC.
#[derive(Debug, Clone, Copy)]
enum Onset {
    Local(civil::DateTime),
    Utc(Timestamp),
}

#[derive(Debug, Clone)]
struct YearlyRule {
    month: Option<i8>,
    weekday: Option<(i8, civil::Weekday)>,
    month_days: Vec<i8>,
    set_pos: Option<i8>,
    end: RuleEnd,
}

#[derive(Debug, Clone, Copy)]
enum RuleEnd {
    Never,
    Count(u32),
    UntilUtc(Timestamp),
    UntilLocal(civil::DateTime),
}

/// Every VTIMEZONE component of `body`, by its `TZID` exactly as spelled
/// (TEXT-unescaped). A body that will not tokenize yields none; a TZID defined
/// twice is unevaluable, since nothing says which one a server reads.
pub(super) fn definitions(body: &str) -> HashMap<String, Definition> {
    let mut found: HashMap<String, Definition> = HashMap::new();
    let mut component: Option<(Option<String>, Vec<Vec<Prop>>, bool)> = None;
    let mut observance: Option<Vec<Prop>> = None;
    let mut depth_other: usize = 0;
    for line in LineReader::from_slice(body.as_bytes()) {
        let Ok(line) = line else {
            return HashMap::new();
        };
        // The same Exchange CN repair the VEVENT reader applies; a line that
        // still will not tokenize says nothing about a zone outside a
        // VTIMEZONE and makes the component it sits in unevaluable.
        let normalized = super::normalize_exchange_cn_param(line.as_str());
        let mut parser = ContentLineParser::from_slice(normalized.as_bytes());
        let Some(Ok(line)) = parser.next() else {
            if let Some((_, _, broken)) = component.as_mut() {
                *broken = true;
            }
            continue;
        };
        let name = line.name;
        let value = line.value;
        let Some((tzid, observances, broken)) = component.as_mut() else {
            if name == "BEGIN" && value.eq_ignore_ascii_case("VTIMEZONE") {
                component = Some((None, Vec::new(), false));
            }
            continue;
        };
        if depth_other > 0 {
            if name == "BEGIN" {
                depth_other += 1;
            } else if name == "END" {
                depth_other -= 1;
            }
            continue;
        }
        let is_observance = |value: &str| {
            value.eq_ignore_ascii_case("STANDARD") || value.eq_ignore_ascii_case("DAYLIGHT")
        };
        if name == "BEGIN" && is_observance(&value) && observance.is_none() {
            observance = Some(Vec::new());
            continue;
        }
        if name == "END" && is_observance(&value) {
            if let Some(props) = observance.take() {
                observances.push(props);
            }
            continue;
        }
        if name == "BEGIN" {
            // An observance cannot nest a component; a vendor X-component
            // at the VTIMEZONE level says nothing about offsets.
            if observance.is_some() {
                *broken = true;
            }
            depth_other = 1;
            continue;
        }
        if name == "END" && value.eq_ignore_ascii_case("VTIMEZONE") {
            let (tzid, observances, mut broken) = component.take().expect("inside a component");
            // An observance still open is a definition cut short.
            broken |= observance.is_some();
            if let Some(tzid) = tzid {
                let definition = if broken {
                    Definition::Unevaluable
                } else {
                    evaluate(&observances)
                };
                found
                    .entry(tzid)
                    .and_modify(|seen| *seen = Definition::Unevaluable)
                    .or_insert(definition);
            }
            observance = None;
            continue;
        }
        let prop = Prop {
            name,
            params: line.params,
            value,
        };
        match observance.as_mut() {
            Some(props) => props.push(prop),
            None if prop.name == "TZID" => *tzid = Some(super::unescape_text(&prop.value)),
            None => {}
        }
    }
    found
}

fn evaluate(observances: &[Vec<Prop>]) -> Definition {
    if observances.is_empty() {
        return Definition::Bare;
    }
    observances
        .iter()
        .map(|props| observance(props))
        .collect::<Option<Vec<_>>>()
        .map_or(Definition::Unevaluable, Definition::Rules)
}

fn single<'a>(props: &'a [Prop], name: &str) -> Option<&'a Prop> {
    let mut matching = props.iter().filter(|prop| prop.name == name);
    let first = matching.next()?;
    matching.next().is_none().then_some(first)
}

fn observance(props: &[Prop]) -> Option<Observance> {
    let start = single(props, "DTSTART")?;
    if start.param("TZID").is_some() || start.value_type_date() {
        return None;
    }
    let start = local(&start.value)?;
    let from = utc_offset(&single(props, "TZOFFSETFROM")?.value)?;
    let to = utc_offset(&single(props, "TZOFFSETTO")?.value)?;
    let mut rdates = Vec::new();
    for prop in props.iter().filter(|prop| prop.name == "RDATE") {
        if prop.param("TZID").is_some()
            || prop
                .param("VALUE")
                .is_some_and(|value| !value.eq_ignore_ascii_case("DATE-TIME"))
        {
            return None;
        }
        for value in prop.value.split(',') {
            rdates.push(onset(value)?);
        }
    }
    let rules = props
        .iter()
        .filter(|prop| prop.name == "RRULE")
        .collect::<Vec<_>>();
    let rule = match rules.as_slice() {
        [] => None,
        [rule] => Some(yearly_rule(&rule.value)?),
        _ => return None,
    };
    Some(Observance {
        start,
        from,
        to,
        rdates,
        rule,
    })
}

/// A floating `YYYYMMDDTHHMMSS`.
pub(super) fn local(value: &str) -> Option<civil::DateTime> {
    if value.len() != 15 || !value.is_ascii() {
        return None;
    }
    civil::DateTime::strptime("%Y%m%dT%H%M%S", value).ok()
}

fn onset(value: &str) -> Option<Onset> {
    match value.strip_suffix('Z') {
        Some(utc) => Some(Onset::Utc(Offset::UTC.to_timestamp(local(utc)?).ok()?)),
        None => Some(Onset::Local(local(value)?)),
    }
}

/// `+HHMM` / `-HHMM` / `+HHMMSS` (RFC 5545 section 3.3.14).
pub(super) fn utc_offset(value: &str) -> Option<Offset> {
    let (sign, digits) = match value.as_bytes().first()? {
        b'+' => (1, &value[1..]),
        b'-' => (-1, &value[1..]),
        _ => return None,
    };
    if !matches!(digits.len(), 4 | 6) || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let field = |range: std::ops::Range<usize>| digits.get(range)?.parse::<i32>().ok();
    let hours = field(0..2)?;
    let minutes = field(2..4)?;
    let seconds = if digits.len() == 6 { field(4..6)? } else { 0 };
    if minutes > 59 || seconds > 59 {
        return None;
    }
    Offset::from_seconds(sign * (hours * 3600 + minutes * 60 + seconds)).ok()
}

fn yearly_rule(text: &str) -> Option<YearlyRule> {
    let mut frequency = false;
    let mut rule = YearlyRule {
        month: None,
        weekday: None,
        month_days: Vec::new(),
        set_pos: None,
        end: RuleEnd::Never,
    };
    for part in text.split(';') {
        let (name, value) = part.split_once('=')?;
        match name.to_ascii_uppercase().as_str() {
            "FREQ" if value.eq_ignore_ascii_case("YEARLY") => frequency = true,
            "INTERVAL" if value.parse::<u32>().ok()? == 1 => {}
            "WKST" => {}
            "BYMONTH" => {
                let month = value.parse::<i8>().ok()?;
                if !(1..=12).contains(&month) {
                    return None;
                }
                rule.month = Some(month);
            }
            "BYDAY" => rule.weekday = Some(by_day(value)?),
            "BYMONTHDAY" => {
                for day in value.split(',') {
                    let day = day.parse::<i8>().ok()?;
                    if day == 0 || !(-31..=31).contains(&day) {
                        return None;
                    }
                    rule.month_days.push(day);
                }
            }
            "BYSETPOS" => match value.parse::<i8>().ok()? {
                position @ (1 | -1) => rule.set_pos = Some(position),
                _ => return None,
            },
            "COUNT" if matches!(rule.end, RuleEnd::Never) => {
                rule.end = RuleEnd::Count(value.parse().ok()?);
            }
            "UNTIL" if matches!(rule.end, RuleEnd::Never) => {
                rule.end = match value.strip_suffix('Z') {
                    Some(utc) => RuleEnd::UntilUtc(Offset::UTC.to_timestamp(local(utc)?).ok()?),
                    None if value.len() == 8 => RuleEnd::UntilLocal(
                        civil::Date::strptime("%Y%m%d", value)
                            .ok()?
                            .to_datetime(civil::time(23, 59, 59, 0)),
                    ),
                    None => RuleEnd::UntilLocal(local(value)?),
                };
            }
            _ => return None,
        }
    }
    // A weekday ordinal combined with a day-of-month filter, or a weekday
    // with no month to count in, is a form no zone rule is written in.
    let ordinal_with_days =
        matches!(rule.weekday, Some((ordinal, _)) if ordinal != 0) && !rule.month_days.is_empty();
    // Without BYMONTH a BYDAY or BYMONTHDAY filter spans the whole year
    // (`BYMONTHDAY=1` is every first of the month), which `in_year` does not
    // expand: unevaluable rather than read as one month.
    let filter_without_month =
        (rule.weekday.is_some() || !rule.month_days.is_empty()) && rule.month.is_none();
    (frequency && !ordinal_with_days && !filter_without_month).then_some(rule)
}

fn by_day(value: &str) -> Option<(i8, civil::Weekday)> {
    if value.len() < 2 || !value.is_ascii() {
        return None;
    }
    let (ordinal, day) = value.split_at(value.len() - 2);
    let weekday = match day.to_ascii_uppercase().as_str() {
        "MO" => civil::Weekday::Monday,
        "TU" => civil::Weekday::Tuesday,
        "WE" => civil::Weekday::Wednesday,
        "TH" => civil::Weekday::Thursday,
        "FR" => civil::Weekday::Friday,
        "SA" => civil::Weekday::Saturday,
        "SU" => civil::Weekday::Sunday,
        _ => return None,
    };
    let ordinal = match ordinal {
        "" => 0,
        text => text.strip_prefix('+').unwrap_or(text).parse::<i8>().ok()?,
    };
    if !(-5..=5).contains(&ordinal) {
        return None;
    }
    Some((ordinal, weekday))
}

impl YearlyRule {
    /// The onsets of `year`, in order, each at `time`.
    fn in_year(&self, year: i16, start: civil::DateTime) -> Vec<civil::DateTime> {
        let month = self.month.unwrap_or(start.month());
        let Ok(first) = civil::Date::new(year, month, 1) else {
            return Vec::new();
        };
        let length = first.days_in_month();
        let mut days: Vec<civil::Date> = (1..=length)
            .filter_map(|day| civil::Date::new(year, month, day).ok())
            .filter(|date| {
                let day_ok = if self.month_days.is_empty() {
                    self.weekday.is_some() || date.day() == start.day()
                } else {
                    self.month_days.iter().any(|&wanted| {
                        let wanted = if wanted < 0 {
                            length + 1 + wanted
                        } else {
                            wanted
                        };
                        date.day() == wanted
                    })
                };
                let weekday_ok = self
                    .weekday
                    .is_none_or(|(_, weekday)| date.weekday() == weekday);
                day_ok && weekday_ok
            })
            .collect();
        if let Some((ordinal, _)) = self.weekday
            && ordinal != 0
        {
            let index = if ordinal > 0 {
                usize::try_from(ordinal - 1).ok()
            } else {
                days.len()
                    .checked_sub(usize::try_from(-ordinal).ok().unwrap_or(usize::MAX))
            };
            days = index
                .and_then(|index| days.get(index).copied())
                .into_iter()
                .collect();
        }
        if let Some(position) = self.set_pos {
            let pick = if position > 0 {
                days.first()
            } else {
                days.last()
            };
            days = pick.copied().into_iter().collect();
        }
        days.into_iter()
            .map(|date| date.to_datetime(start.time()))
            .collect()
    }
}

/// A transition: the instant it happens and the offsets either side of it.
#[derive(Debug, Clone, Copy)]
struct Transition {
    at: Timestamp,
    from: Offset,
    to: Offset,
}

impl Definition {
    /// The instant a wall clock under this definition names, by RFC 5545
    /// section 3.3.5: a repeated wall clock takes its earlier pass, one in a
    /// gap is read in the offset before the gap. `None` for a definition that
    /// is not `Rules`, or a wall clock out of range.
    pub(super) fn resolve(&self, wall: civil::DateTime) -> Option<Timestamp> {
        let Self::Rules(observances) = self else {
            return None;
        };
        let transitions = transitions(observances, wall.year().saturating_add(YEARS_AHEAD));
        let offset_at = |at: Timestamp| -> Option<Offset> {
            match transitions
                .iter()
                .rev()
                .find(|transition| transition.at <= at)
            {
                Some(transition) => Some(transition.to),
                None => transitions
                    .first()
                    .map(|transition| transition.from)
                    .or_else(|| {
                        // No onset generated at all: an observance whose first
                        // onset lies past the asked-about year; its FROM offset
                        // is what was in force.
                        observances
                            .iter()
                            .min_by_key(|item| item.start)
                            .map(|item| item.from)
                    }),
            }
        };
        let mut offsets: Vec<Offset> = transitions
            .iter()
            .flat_map(|transition| [transition.from, transition.to])
            .chain(observances.iter().flat_map(|item| [item.from, item.to]))
            .collect();
        offsets.sort();
        offsets.dedup();
        let mut passes = offsets
            .iter()
            .filter_map(|&offset| {
                let at = offset.to_timestamp(wall).ok()?;
                (offset_at(at)? == offset).then_some(at)
            })
            .collect::<Vec<_>>();
        passes.sort();
        if let Some(first) = passes.first() {
            return Some(*first);
        }
        // A gap: the transition whose skipped local interval holds the wall
        // clock, read in the offset in force just before it.
        transitions.iter().find_map(|transition| {
            let before = offset_at(
                transition
                    .at
                    .checked_sub(jiff::SignedDuration::from_nanos(1))
                    .ok()?,
            )?;
            let after = offset_at(transition.at)?;
            let skipped_from = before.to_datetime(transition.at);
            let skipped_to = after.to_datetime(transition.at);
            (skipped_from <= wall && wall < skipped_to)
                .then(|| before.to_timestamp(wall).ok())
                .flatten()
        })
    }
}

/// Every transition the observances generate up to the end of `last_year`,
/// sorted by instant.
fn transitions(observances: &[Observance], last_year: i16) -> Vec<Transition> {
    let mut all = Vec::new();
    for item in observances {
        let at_local = |local: civil::DateTime| item.from.to_timestamp(local).ok();
        let mut push = |at: Option<Timestamp>| {
            if let Some(at) = at {
                all.push(Transition {
                    at,
                    from: item.from,
                    to: item.to,
                });
            }
        };
        // Every observance's first onset is kept, however late: before the
        // earliest onset the definition is read in that onset's FROM offset,
        // and dropping a late DTSTART while keeping a later RDATE would pick
        // the wrong one.
        push(at_local(item.start));
        for rdate in &item.rdates {
            push(match *rdate {
                Onset::Local(local) => at_local(local),
                Onset::Utc(at) => Some(at),
            });
        }
        let Some(rule) = &item.rule else {
            continue;
        };
        // DTSTART is the rule's first instance (RFC 5545 section 3.8.5.3),
        // counted by COUNT, so the expansion starts after it.
        let mut emitted: u32 = 1;
        'years: for year in item.start.year()..=last_year {
            for local in rule.in_year(year, item.start) {
                if local <= item.start {
                    continue;
                }
                let at = at_local(local);
                let within = match rule.end {
                    RuleEnd::Never => true,
                    RuleEnd::Count(count) => emitted < count,
                    RuleEnd::UntilUtc(until) => at.is_some_and(|at| at <= until),
                    RuleEnd::UntilLocal(until) => local <= until,
                };
                if !within {
                    break 'years;
                }
                emitted = emitted.saturating_add(1);
                push(at);
            }
        }
    }
    all.sort_by_key(|transition| transition.at);
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    fn oslo(rules: &str) -> Definition {
        let body = format!(
            "BEGIN:VCALENDAR\r\nBEGIN:VTIMEZONE\r\nTZID:Europe/Oslo\r\n{rules}END:VTIMEZONE\r\nEND:VCALENDAR\r\n"
        );
        definitions(&body).remove("Europe/Oslo").expect("defined")
    }

    const RULED: &str = "BEGIN:DAYLIGHT\r\nDTSTART:19810329T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:19961027T030000\r\nRRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n";

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    fn wall(text: &str) -> civil::DateTime {
        text.parse().unwrap()
    }

    /// The Outlook-style yearly rules give the tz database's answers,
    /// including the spring-forward gap and the fall-back fold.
    #[test]
    fn a_yearly_rule_resolves_gap_and_fold() {
        let zone = oslo(RULED);
        assert_eq!(
            zone.resolve(wall("2026-01-15T09:00")),
            Some(at("2026-01-15T08:00Z"))
        );
        assert_eq!(
            zone.resolve(wall("2026-07-15T09:00")),
            Some(at("2026-07-15T07:00Z"))
        );
        // 2026-03-29 02:45 is in the gap: read in +01:00, so 01:45Z.
        assert_eq!(
            zone.resolve(wall("2026-03-29T02:45")),
            Some(at("2026-03-29T01:45Z"))
        );
        assert_eq!(
            zone.resolve(wall("2026-03-29T03:15")),
            Some(at("2026-03-29T01:15Z"))
        );
        // 2026-10-25 02:30 repeats: the earlier pass, +02:00.
        assert_eq!(
            zone.resolve(wall("2026-10-25T02:30")),
            Some(at("2026-10-25T00:30Z"))
        );
    }

    /// A definition fixed at one offset is read as such, whatever the tz
    /// database says about the name.
    #[test]
    fn a_fixed_definition_overrides_the_name() {
        let zone = oslo(
            "BEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert_eq!(
            zone.resolve(wall("2026-07-15T09:00")),
            Some(at("2026-07-15T08:00Z"))
        );
        assert_eq!(
            zone.resolve(wall("2026-03-29T02:45")),
            Some(at("2026-03-29T01:45Z"))
        );
    }

    /// The discrete form `vtimezone_component` writes evaluates too.
    #[test]
    fn discrete_onsets_evaluate() {
        let zone = oslo(
            "BEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nBEGIN:DAYLIGHT\r\nDTSTART:20260329T020000\r\nRDATE:20270328T020000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20261025T030000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert_eq!(
            zone.resolve(wall("2026-03-29T03:15")),
            Some(at("2026-03-29T01:15Z"))
        );
        assert_eq!(
            zone.resolve(wall("2026-12-01T09:00")),
            Some(at("2026-12-01T08:00Z"))
        );
        assert_eq!(
            zone.resolve(wall("2027-04-01T09:00")),
            Some(at("2027-04-01T07:00Z"))
        );
    }

    /// `UNTIL` and `COUNT` end a rule; the old US `BYMONTHDAY` week form and
    /// `BYSETPOS` evaluate.
    #[test]
    fn rule_ends_and_week_forms() {
        let zone = oslo(
            "BEGIN:DAYLIGHT\r\nDTSTART:20200329T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=SU;BYSETPOS=-1;UNTIL=20250330T010000Z\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20201025T030000\r\nRRULE:FREQ=YEARLY;BYMONTH=10;BYMONTHDAY=25,26,27,28,29,30,31;BYDAY=SU\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert_eq!(
            zone.resolve(wall("2025-07-01T09:00")),
            Some(at("2025-07-01T07:00Z"))
        );
        // BYSETPOS=-1 picks the last March Sunday (31st in 2024), not every
        // one; BYMONTHDAY=25..31 with SU picks 27 October 2024 alone.
        let check = |text: &str, utc: &str| assert_eq!(zone.resolve(wall(text)), Some(at(utc)));
        check("2024-03-24T09:00", "2024-03-24T08:00Z");
        check("2024-03-31T09:00", "2024-03-31T07:00Z");
        check("2024-10-20T09:00", "2024-10-20T07:00Z");
        check("2024-10-27T09:00", "2024-10-27T08:00Z");
        // The daylight rule ended in 2025: July 2026 stays on +01:00.
        assert_eq!(
            zone.resolve(wall("2026-07-01T09:00")),
            Some(at("2026-07-01T08:00Z"))
        );
        let counted = oslo(
            "BEGIN:DAYLIGHT\r\nDTSTART:20240331T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;COUNT=2\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20231029T030000\r\nRRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert_eq!(
            counted.resolve(wall("2025-07-01T09:00")),
            Some(at("2025-07-01T07:00Z"))
        );
        assert_eq!(
            counted.resolve(wall("2026-07-01T09:00")),
            Some(at("2026-07-01T08:00Z"))
        );
    }

    /// A form outside the subset is unevaluable, never guessed; a component
    /// with no observance is bare.
    #[test]
    fn unknown_forms_are_unevaluable() {
        let monthly = oslo(
            "BEGIN:DAYLIGHT\r\nDTSTART:20200329T020000\r\nRRULE:FREQ=MONTHLY\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\n",
        );
        assert!(matches!(monthly, Definition::Unevaluable));
        assert!(matches!(oslo(""), Definition::Bare));
    }
}
