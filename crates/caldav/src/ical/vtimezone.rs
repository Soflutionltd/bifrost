//! A resource's own VTIMEZONE components, evaluated (RFC 5545 section 3.6.5),
//! and the one zone context (`Zones`) every TZID of that resource is resolved
//! through: the projection, the duration end, RDATE / EXDATE / RECURRENCE-ID
//! conversion, the patch writer's encoder and the written-bounds check.
//!
//! A TZID resolves by the body's own VTIMEZONE of that exact spelling when it
//! carries one with observances, because that is the definition the server
//! reads the resource by: a resource redefining `Europe/Oslo` as a fixed
//! `+0100`, or an Outlook "customized time zone" named `Office`, means what
//! its component says. A bare component, or none, falls to the tz database
//! through the Windows alias table. A component in a form this module does not
//! evaluate resolves to nothing: no instant is attached on read, and a bound
//! written under it is refused, never guessed.
//!
//! An evaluated definition is compiled into a `jiff` `TimeZone` (synthesised
//! TZif data), so the shared helpers in bifrost-types that take a `TimeZone`
//! (`SeriesClock`, `zoned_end`, compatible resolution) apply to it unchanged.
//! jiff's compatible resolution is RFC 5545 section 3.3.5's reading: a
//! repeated wall clock takes its earlier pass, one in a gap is read in the
//! offset before the gap. The compile refuses (unevaluable) any definition
//! jiff could not look up exactly: two onsets at one instant naming different
//! offsets, or two transitions whose skipped or repeated wall-clock spans
//! overlap. An
//! open-ended rule is expanded through the last year jiff represents, so no
//! instant inside jiff's range reads a held-over offset.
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
use std::sync::{LazyLock, Mutex};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use caldata::{ContentLineParser, LineReader};
use jiff::tz::{Offset, TimeZone};
use jiff::{Timestamp, civil};

use super::Prop;

/// The last year transitions are generated through: jiff's last, so no
/// instant it represents reads a held-over offset.
const LAST_YEAR: i16 = 9999;

/// How many compiled definitions are kept. Compiling an open-ended rule
/// expands eight thousand years of onsets, and the resources of a collection
/// overwhelmingly carry a few identical components (every Outlook event in a
/// Berlin mailbox repeats the same `W. Europe Standard Time` block).
const CACHE_LIMIT: usize = 64;

static COMPILED: LazyLock<Mutex<HashMap<Vec<Observance>, Option<TimeZone>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// One VTIMEZONE, or why it cannot be evaluated.
#[derive(Debug, Clone)]
pub(super) enum Definition {
    /// Observances this module evaluates, compiled.
    Zone(TimeZone, Vec<String>),
    /// A component with no observance at all (the bare form a writer emits
    /// for a zone it cannot describe): it names the TZID and defines nothing,
    /// so the server resolves the name itself.
    Bare,
    /// An observance in a form this module does not evaluate.
    Unevaluable,
}

/// How a TZID of one resource resolves (see the module doc).
#[derive(Debug, Clone)]
pub(super) enum Lookup {
    /// The body's evaluated definition, or the tz database's zone.
    Zone(TimeZone),
    /// A body definition in a form this module does not evaluate.
    Unevaluable,
    /// Neither the body nor the tz database defines it.
    Unknown,
}

/// The zone context of one resource: its VTIMEZONE definitions by exact TZID
/// spelling, with the tz database behind them.
#[derive(Debug, Default)]
pub(super) struct Zones {
    defined: HashMap<String, Definition>,
}

impl Zones {
    /// The context of `body`.
    pub(super) fn of(body: &str) -> Self {
        Self {
            defined: definitions(body),
        }
    }

    /// The tz database alone: what a create writes its own VTIMEZONE from.
    pub(super) fn tzdb() -> Self {
        Self::default()
    }

    pub(super) fn lookup(&self, tzid: &str) -> Lookup {
        match self.defined.get(tzid) {
            Some(Definition::Zone(zone, _)) => Lookup::Zone(zone.clone()),
            Some(Definition::Unevaluable) => Lookup::Unevaluable,
            Some(Definition::Bare) | None => {
                super::known_zone(Some(tzid)).map_or(Lookup::Unknown, Lookup::Zone)
            }
        }
    }

    /// An Outlook user copying a series expects the source's meeting times.
    /// EventCreate carries bounds but no source body, so the projected TZID
    /// carries the validated definition to the CalDAV writer when needed.
    pub(super) fn copy_label(&self, name: &str, at: Timestamp) -> Option<String> {
        let Definition::Zone(zone, lines) = self.defined.get(name)? else {
            return None;
        };
        let tzdb = TimeZone::get(name).ok()?;
        let mut changes = offset_changes(zone, Timestamp::MIN);
        let first = changes.next()?;
        // Recognize the tables produced by our writer. Their finite tail
        // is intentional, and ordinary reads of those tables keep the IANA
        // label while the bound is covered.
        if lines.iter().all(|line| !line.starts_with("RRULE:")) {
            let last = changes.last().unwrap_or(first);
            let before_first = first
                .0
                .checked_sub(jiff::SignedDuration::from_secs(1))
                .unwrap_or(Timestamp::MIN);
            let floor = at.min(before_first);
            if at <= last.0
                && zone.to_offset(floor) == tzdb.to_offset(floor)
                && super::vtimezone_component(&lines[1]["TZID:".len()..], &tzdb, floor, last.0)
                    == *lines
            {
                return None;
            }
        }
        // Earlier RDATEs can precede DTSTART, so compare the whole clock
        // for resource definitions. Comparing only the bounds would miss a
        // rule that changes on a different day later in the series.
        let floor = Timestamp::MIN;
        (zone.to_offset(floor) != tzdb.to_offset(floor)
            || !offset_changes(zone, floor).eq(offset_changes(&tzdb, floor)))
        .then(|| {
            format!(
                "{COPY_PREFIX}{}",
                URL_SAFE_NO_PAD.encode(lines.join("\r\n"))
            )
        })
    }

    pub(super) fn for_create(labels: [Option<&str>; 2]) -> Option<(Self, [Option<String>; 2])> {
        let mut zones = Self::tzdb();
        let mut names = [None, None];
        for (label, name) in labels.into_iter().zip(&mut names) {
            let Some(encoded) = label.and_then(|label| label.strip_prefix(COPY_PREFIX)) else {
                continue;
            };
            let body = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
            let decoded = definitions(&body);
            if decoded.len() != 1 {
                return None;
            }
            let (tzid, definition) = decoded.into_iter().next()?;
            TimeZone::get(&tzid).ok()?;
            let Definition::Zone(_, lines) = &definition else {
                return None;
            };
            // Require the normalized representation that projection emits.
            // Only its allowlisted observance properties reach the PUT.
            if body != lines.join("\r\n") {
                return None;
            }
            if let Some(Definition::Zone(_, previous)) = zones.defined.get(&tzid)
                && previous != lines
            {
                return None;
            }
            *name = Some(tzid.clone());
            zones.defined.insert(tzid, definition);
        }
        Some((zones, names))
    }

    pub(super) fn component(&self, name: &str) -> Option<&[String]> {
        match self.defined.get(name)? {
            Definition::Zone(_, lines) => Some(lines),
            _ => None,
        }
    }

    /// Whether the body carries a VTIMEZONE of exactly this spelling, in any
    /// form (bare and unevaluable ones included).
    pub(super) fn defines(&self, tzid: &str) -> bool {
        self.defined.contains_key(tzid)
    }

    /// An explicit definition that keeps this offset over the whole range.
    pub(super) fn defines_fixed(&self, tzid: &str, offset: Offset) -> bool {
        matches!(self.defined.get(tzid), Some(Definition::Zone(zone, _))
            if zone.following(Timestamp::MIN).next().is_none()
                && zone.to_offset(Timestamp::MIN) == offset)
    }

    /// The rules `tzid` resolves by, when there are any.
    pub(super) fn zone(&self, tzid: &str) -> Option<TimeZone> {
        match self.lookup(tzid) {
            Lookup::Zone(zone) => Some(zone),
            Lookup::Unevaluable | Lookup::Unknown => None,
        }
    }
}

pub(super) fn is_copy_label(name: &str) -> bool {
    name.starts_with(COPY_PREFIX)
}

const COPY_PREFIX: &str = "Bifrost-CalDAV-VTIMEZONE-v1-";

fn offset_changes(
    zone: &TimeZone,
    floor: Timestamp,
) -> impl Iterator<Item = (Timestamp, Offset)> + '_ {
    let mut offset = zone.to_offset(floor);
    zone.following(floor).filter_map(move |transition| {
        let next = transition.offset();
        (std::mem::replace(&mut offset, next) != next).then_some((transition.timestamp(), next))
    })
}

/// One STANDARD or DAYLIGHT block.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Observance {
    start: civil::DateTime,
    from: Offset,
    to: Offset,
    rdates: Vec<Onset>,
    rule: Option<YearlyRule>,
}

/// An `RDATE` onset: local (read in the offset before it) or UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Onset {
    Local(civil::DateTime),
    Utc(Timestamp),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct YearlyRule {
    month: Option<i8>,
    weekday: Option<(i8, civil::Weekday)>,
    month_days: Vec<i8>,
    set_pos: Option<i8>,
    end: RuleEnd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
    #[derive(Default)]
    struct Component {
        tzid: Option<String>,
        observances: Vec<(String, Vec<Prop>)>,
        broken: bool,
    }

    let mut component: Option<Component> = None;
    let mut observance: Option<(String, Vec<Prop>)> = None;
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
            if let Some(component) = component.as_mut() {
                component.broken = true;
            }
            continue;
        };
        let name = line.name;
        let value = line.value;
        let Some(Component {
            tzid,
            observances,
            broken,
        }) = component.as_mut()
        else {
            if name == "BEGIN" && value.eq_ignore_ascii_case("VTIMEZONE") {
                component = Some(Component::default());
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
            observance = Some((value.to_ascii_uppercase(), Vec::new()));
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
            let Component {
                tzid,
                observances,
                mut broken,
            } = component.take().expect("inside a component");
            // An observance still open is a definition cut short.
            broken |= observance.is_some();
            if let Some(tzid) = tzid {
                let definition = if broken {
                    Definition::Unevaluable
                } else {
                    evaluate(&tzid, &observances)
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
            Some((_, props)) => props.push(prop),
            None if prop.name == "TZID" => *tzid = Some(super::unescape_text(&prop.value)),
            None => {}
        }
    }
    found
}

fn evaluate(tzid: &str, observances: &[(String, Vec<Prop>)]) -> Definition {
    if observances.is_empty() {
        return Definition::Bare;
    }
    let Some(parsed) = observances
        .iter()
        .map(|(_, props)| observance(props))
        .collect::<Option<Vec<_>>>()
    else {
        return Definition::Unevaluable;
    };
    let mut cache = COMPILED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let compiled = match cache.get(&parsed) {
        Some(compiled) => compiled.clone(),
        None => {
            let compiled = compile(tzid, &parsed);
            if cache.len() >= CACHE_LIMIT {
                cache.clear();
            }
            cache.insert(parsed, compiled.clone());
            compiled
        }
    };
    drop(cache);
    let Some(zone) = compiled else {
        return Definition::Unevaluable;
    };
    let Ok(name) = super::text_value("vtimezone tzid", tzid) else {
        return Definition::Unevaluable;
    };
    let mut lines = vec!["BEGIN:VTIMEZONE".to_owned(), format!("TZID:{name}")];
    for (kind, props) in observances {
        lines.push(format!("BEGIN:{kind}"));
        for prop in props.iter().filter(|prop| {
            matches!(
                prop.name.as_str(),
                "DTSTART" | "TZOFFSETFROM" | "TZOFFSETTO" | "RRULE" | "RDATE"
            )
        }) {
            let Ok(value) = super::plain_value("vtimezone observance", &prop.value) else {
                return Definition::Unevaluable;
            };
            lines.push(format!("{}:{value}", prop.name));
        }
        lines.push(format!("END:{kind}"));
    }
    lines.push("END:VTIMEZONE".to_owned());
    Definition::Zone(zone, lines)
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

/// An onset: the instant it happens and the offsets its observance states.
#[derive(Debug, Clone, Copy)]
struct Transition {
    at: Timestamp,
    from: Offset,
    to: Offset,
}

/// An onset that changes the offset in force, from `before` to `after`.
#[derive(Debug, Clone, Copy)]
struct Change {
    at: Timestamp,
    before: Offset,
    after: Offset,
}

/// The observances as a `jiff` zone, or `None` when they cannot be looked up
/// exactly (see the module doc).
fn compile(tzid: &str, observances: &[Observance]) -> Option<TimeZone> {
    let mut all = transitions(observances, LAST_YEAR)?;
    all.sort_by_key(|transition| (transition.at, transition.to));
    // Identical onsets (an RDATE repeating DTSTART) are one; two at one instant
    // naming different offsets leave the offset in force undefined.
    let mut onsets: Vec<Transition> = Vec::with_capacity(all.len());
    for transition in all {
        match onsets.last() {
            Some(last) if last.at == transition.at => {
                if last.to != transition.to {
                    return None;
                }
            }
            _ => onsets.push(transition),
        }
    }
    // Before the earliest onset the definition is read in its FROM offset.
    // After it, an onset's FROM only places the onset (RFC 5545 section
    // 3.8.3.3); what is in force is the previous onset's TO, which is what a
    // wall clock is read in. A definition whose FROM disagrees (a rule set cut
    // short, two DAYLIGHT onsets in a row) is read that way too, as the
    // evaluator this replaced read it.
    let base = onsets.first()?.from;
    let mut changes: Vec<Change> = Vec::with_capacity(onsets.len());
    let mut in_force = base;
    for onset in onsets {
        if onset.to != in_force {
            changes.push(Change {
                at: onset.at,
                before: in_force,
                after: onset.to,
            });
            in_force = onset.to;
        }
    }
    // jiff finds a wall clock's transition by its skipped or repeated span; two
    // spans that overlap would read a wall clock by an offset not in force.
    let span = |change: &Change| {
        let before = change.before.to_datetime(change.at);
        let after = change.after.to_datetime(change.at);
        (before.min(after), before.max(after))
    };
    if changes
        .windows(2)
        .any(|pair| span(&pair[0]).1 > span(&pair[1]).0)
    {
        return None;
    }
    tzif(tzid, base, &changes)
}

/// RFC 9636 version 2 data: a placeholder version 1 block, then the 64-bit
/// block holding every change and an empty footer (past the last change its
/// offset holds, which jiff applies). Every local time type shares one
/// designation; nothing here reads abbreviations or the DST flag.
fn tzif(tzid: &str, base: Offset, changes: &[Change]) -> Option<TimeZone> {
    const DESIGNATION: &[u8] = b"VTZ\0";
    let mut offsets = vec![base];
    for change in changes {
        if !offsets.contains(&change.after) {
            offsets.push(change.after);
        }
    }
    let types = changes
        .iter()
        .map(|change| {
            offsets
                .iter()
                .position(|offset| *offset == change.after)
                .and_then(|index| u8::try_from(index).ok())
        })
        .collect::<Option<Vec<u8>>>()?;
    let header = |bytes: &mut Vec<u8>, transitions: usize, kinds: usize| -> Option<()> {
        bytes.extend_from_slice(b"TZif2");
        bytes.extend_from_slice(&[0; 15]);
        for count in [0, 0, 0, transitions, kinds, DESIGNATION.len()] {
            bytes.extend_from_slice(&u32::try_from(count).ok()?.to_be_bytes());
        }
        Some(())
    };
    let record = |bytes: &mut Vec<u8>, offset: Offset| {
        bytes.extend_from_slice(&offset.seconds().to_be_bytes());
        bytes.extend_from_slice(&[0, 0]);
    };
    let mut bytes = Vec::new();
    header(&mut bytes, 0, 1)?;
    record(&mut bytes, base);
    bytes.extend_from_slice(DESIGNATION);
    header(&mut bytes, changes.len(), offsets.len())?;
    for change in changes {
        bytes.extend_from_slice(&change.at.as_second().to_be_bytes());
    }
    bytes.extend_from_slice(&types);
    for offset in &offsets {
        record(&mut bytes, *offset);
    }
    bytes.extend_from_slice(DESIGNATION);
    bytes.extend_from_slice(b"\n\n");
    TimeZone::tzif(tzid, &bytes).ok()
}

/// Every onset the observances generate up to the end of `last_year`, or
/// `None` when one of them does not convert to an instant.
fn transitions(observances: &[Observance], last_year: i16) -> Option<Vec<Transition>> {
    let mut all = Vec::new();
    for item in observances {
        let at_local = |local: civil::DateTime| item.from.to_timestamp(local).ok();
        let mut push = |at: Option<Timestamp>| -> Option<()> {
            all.push(Transition {
                at: at?,
                from: item.from,
                to: item.to,
            });
            Some(())
        };
        // Every observance's first onset is kept, however late: before the
        // earliest onset the definition is read in that onset's FROM offset,
        // and dropping a late DTSTART while keeping a later RDATE would pick
        // the wrong one. The exception is a ruled observance whose DTSTART is
        // not an instance of its own rule, the form Exchange writes
        // (`DTSTART:16010101T030000` beside `BYMONTH=10;BYDAY=-1SU`): RFC 5545
        // section 3.8.5.3 leaves such a set undefined, Exchange means the rule
        // alone, and keeping the onset puts a STANDARD and a DAYLIGHT onset on
        // one instant.
        let synchronized = item.rule.as_ref().is_none_or(|rule| {
            rule.in_year(item.start.year(), item.start)
                .contains(&item.start)
        });
        if synchronized {
            push(at_local(item.start))?;
        }
        for rdate in &item.rdates {
            push(match *rdate {
                Onset::Local(local) => at_local(local),
                Onset::Utc(at) => Some(at),
            })?;
        }
        let Some(rule) = &item.rule else {
            continue;
        };
        // DTSTART is the rule's first instance (RFC 5545 section 3.8.5.3),
        // counted by COUNT, so the expansion starts after it; an
        // unsynchronized DTSTART contributes no onset and is not counted.
        let mut emitted = u32::from(synchronized);
        'years: for year in item.start.year()..=last_year {
            for local in rule.in_year(year, item.start) {
                if local <= item.start {
                    continue;
                }
                let at = at_local(local);
                // An onset past the instants jiff represents, late in its last
                // year, changes nothing jiff can be asked about.
                if at.is_none() && year == last_year {
                    break 'years;
                }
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
                push(at)?;
            }
        }
    }
    Some(all)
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

    /// The compatible reading jiff gives the compiled definition.
    fn resolve(definition: &Definition, wall: civil::DateTime) -> Option<Timestamp> {
        match definition {
            Definition::Zone(zone, _) => zone.to_timestamp(wall).ok(),
            Definition::Bare | Definition::Unevaluable => None,
        }
    }

    /// The form Exchange writes: both observances start on 1601-01-01, off
    /// their own rules, so their onsets share one instant. The rules alone
    /// define the zone; a later year resolves as the tz database does.
    #[test]
    fn an_exchange_definition_with_unsynchronized_starts_evaluates() {
        let zone = oslo(
            "BEGIN:STANDARD\r\nDTSTART:16010101T030000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nRRULE:FREQ=YEARLY;INTERVAL=1;BYDAY=-1SU;BYMONTH=10\r\nEND:STANDARD\r\nBEGIN:DAYLIGHT\r\nDTSTART:16010101T020000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nRRULE:FREQ=YEARLY;INTERVAL=1;BYDAY=-1SU;BYMONTH=3\r\nEND:DAYLIGHT\r\n",
        );
        assert_eq!(
            resolve(&zone, wall("2026-07-15T09:00")),
            Some(at("2026-07-15T07:00Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2026-01-15T09:00")),
            Some(at("2026-01-15T08:00Z"))
        );
        // An open rule holds through jiff's last year.
        assert_eq!(
            resolve(&zone, wall("9999-07-15T09:00")),
            Some(at("9999-07-15T07:00Z"))
        );
        // An unsynchronized DTSTART is not counted: COUNT=1 is the March
        // onset itself.
        let counted = oslo(
            "BEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\nBEGIN:DAYLIGHT\r\nDTSTART:20260101T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;COUNT=1\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\n",
        );
        assert_eq!(
            resolve(&counted, wall("2026-07-01T09:00")),
            Some(at("2026-07-01T07:00Z"))
        );
    }

    /// Definitions jiff could not look up exactly are refused: two onsets on
    /// one instant naming different offsets, and transitions whose wall-clock
    /// spans overlap.
    #[test]
    fn inconsistent_definitions_are_unevaluable() {
        let clash = oslo(
            "BEGIN:DAYLIGHT\r\nDTSTART:20260329T020000\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20260329T030000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert!(matches!(clash, Definition::Unevaluable));
        // +00:00 -> +02:00 at 02:00Z, back to +00:00 at 02:30Z: the gap
        // [02:00, 04:00) and the fold [02:30, 04:30) overlap.
        let overlapping = oslo(
            "BEGIN:STANDARD\r\nDTSTART:20260101T000000\r\nTZOFFSETFROM:+0000\r\nTZOFFSETTO:+0000\r\nEND:STANDARD\r\nBEGIN:DAYLIGHT\r\nDTSTART:20260601T020000\r\nTZOFFSETFROM:+0000\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20260601T043000\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0000\r\nEND:STANDARD\r\n",
        );
        assert!(matches!(overlapping, Definition::Unevaluable));
    }

    /// The Outlook-style yearly rules give the tz database's answers,
    /// including the spring-forward gap and the fall-back fold.
    #[test]
    fn a_yearly_rule_resolves_gap_and_fold() {
        let zone = oslo(RULED);
        assert_eq!(
            resolve(&zone, wall("2026-01-15T09:00")),
            Some(at("2026-01-15T08:00Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2026-07-15T09:00")),
            Some(at("2026-07-15T07:00Z"))
        );
        // 2026-03-29 02:45 is in the gap: read in +01:00, so 01:45Z.
        assert_eq!(
            resolve(&zone, wall("2026-03-29T02:45")),
            Some(at("2026-03-29T01:45Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2026-03-29T03:15")),
            Some(at("2026-03-29T01:15Z"))
        );
        // 2026-10-25 02:30 repeats: the earlier pass, +02:00.
        assert_eq!(
            resolve(&zone, wall("2026-10-25T02:30")),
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
            resolve(&zone, wall("2026-07-15T09:00")),
            Some(at("2026-07-15T08:00Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2026-03-29T02:45")),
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
            resolve(&zone, wall("2026-03-29T03:15")),
            Some(at("2026-03-29T01:15Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2026-12-01T09:00")),
            Some(at("2026-12-01T08:00Z"))
        );
        assert_eq!(
            resolve(&zone, wall("2027-04-01T09:00")),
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
            resolve(&zone, wall("2025-07-01T09:00")),
            Some(at("2025-07-01T07:00Z"))
        );
        // BYSETPOS=-1 picks the last March Sunday (31st in 2024), not every
        // one; BYMONTHDAY=25..31 with SU picks 27 October 2024 alone.
        let check = |text: &str, utc: &str| assert_eq!(resolve(&zone, wall(text)), Some(at(utc)));
        check("2024-03-24T09:00", "2024-03-24T08:00Z");
        check("2024-03-31T09:00", "2024-03-31T07:00Z");
        check("2024-10-20T09:00", "2024-10-20T07:00Z");
        check("2024-10-27T09:00", "2024-10-27T08:00Z");
        // The daylight rule ended in 2025: July 2026 stays on +01:00.
        assert_eq!(
            resolve(&zone, wall("2026-07-01T09:00")),
            Some(at("2026-07-01T08:00Z"))
        );
        let counted = oslo(
            "BEGIN:DAYLIGHT\r\nDTSTART:20240331T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;COUNT=2\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nBEGIN:STANDARD\r\nDTSTART:20231029T030000\r\nRRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n",
        );
        assert_eq!(
            resolve(&counted, wall("2025-07-01T09:00")),
            Some(at("2025-07-01T07:00Z"))
        );
        assert_eq!(
            resolve(&counted, wall("2026-07-01T09:00")),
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
