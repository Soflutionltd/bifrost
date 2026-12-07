//! Graph patternedRecurrence projection over shared RFC 5545 validity.

use super::time_zone::{graph_time_zone_name, resolve_time_zone};
use super::wire::{GraphRecurrence, GraphRecurrencePattern, GraphRecurrenceRange};
use bifrost_types::EventTime;
use bifrost_types::calendar::{RecurrenceRule, RecurrenceUntil};
use jiff::civil;
use jiff::tz::Offset;
use jiff::tz::TimeZone;

/// The RRULE a consumer reads for a Graph `patternedRecurrence`, and whether
/// it names exactly the series Graph holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuleProjection {
    pub(crate) rule: String,
    /// `false` when a stored field that decides which dates occur could not
    /// be read (an unrecognised weekday, index or week start, a missing or
    /// out-of-range day or month, a missing or out-of-range interval or
    /// count, a missing range or an unusable range end) and
    /// was left out. The rule is then Graph's series as near as it can be
    /// said, always a valid RRULE, but not the stored series.
    pub(crate) exact: bool,
}

/// What a consumer reads for a Graph `patternedRecurrence` that is present:
/// always a recurring series, with a rule when its pattern kind could be
/// read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SeriesProjection {
    /// The pattern kind was read: the rule, exact or not.
    Rule(RuleProjection),
    /// The pattern, or its kind, is absent or unrecognised, so no RRULE can
    /// name even the frequency. The event is still a series: it is delivered
    /// with no rule and its recurrence marked `incomplete`, never as a
    /// one-off, since an Outlook user expects a meeting Graph holds as
    /// recurring to stay recurring however oddly it is spelled.
    Unreadable,
}

impl SeriesProjection {
    /// The rule, when the pattern kind was read.
    pub(crate) fn into_rule(self) -> Option<RuleProjection> {
        match self {
            Self::Rule(projection) => Some(projection),
            Self::Unreadable => None,
        }
    }

    /// The RRULE text a consumer reads, if any.
    pub(crate) fn rule(&self) -> Option<&str> {
        match self {
            Self::Rule(projection) => Some(&projection.rule),
            Self::Unreadable => None,
        }
    }

    /// Whether the delivered recurrence is partial: an inexact rule or none.
    pub(crate) fn incomplete(&self) -> bool {
        match self {
            Self::Rule(projection) => !projection.exact,
            Self::Unreadable => true,
        }
    }
}

#[cfg(test)]
pub(crate) fn rrule_from_graph(recurrence: &GraphRecurrence) -> Option<String> {
    project_graph_rule(recurrence)
        .into_rule()
        .map(|projection| projection.rule)
}

/// Graph's pattern as an RRULE. Every field is read through the same readers
/// `pattern_may_admit` uses: names case-insensitively (Graph's own examples
/// capitalise weekdays), an absent relative `index` as Graph's documented
/// default `first`, an absent `firstDayOfWeek` as its default Sunday. A
/// field that
/// still cannot be read is left out, so the rule falls back to what RFC 5545
/// takes from DTSTART, and the projection is marked inexact; the caller flags
/// the event's recurrence `incomplete`. An Outlook user expects a recurring
/// meeting Graph returned oddly to still show as recurring, so an unreadable
/// field never turns the series into a one-off. An absent or unrecognised
/// pattern kind leaves nothing to write a rule from, and reads as
/// [`SeriesProjection::Unreadable`] for the same reason.
pub(crate) fn project_graph_rule(recurrence: &GraphRecurrence) -> SeriesProjection {
    project_known_kind(recurrence).map_or(SeriesProjection::Unreadable, SeriesProjection::Rule)
}

fn project_known_kind(recurrence: &GraphRecurrence) -> Option<RuleProjection> {
    let pattern = recurrence.pattern.as_ref()?;
    let mut parts = Vec::new();
    let mut exact = true;
    let (days, days_known) = read_weekdays(pattern);
    let index = read_index(pattern);
    let day = read_day(pattern);
    let month = read_month(pattern);
    // BYSETPOS counts within the BYDAY set, so it is written only with one;
    // a relative pattern missing either reads as its other parts (RFC 5545
    // forbids a lone BYSETPOS).
    let relative = |parts: &mut Vec<String>, exact: &mut bool| {
        *exact &= days_known && index.is_some();
        if !days.is_empty() {
            parts.push(format!("BYDAY={}", days.join(",")));
            if let Some(index) = index {
                parts.push(format!("BYSETPOS={index}"));
            }
        }
    };
    match pattern.kind.as_deref()? {
        "daily" => parts.push("FREQ=DAILY".to_string()),
        "weekly" => {
            parts.push("FREQ=WEEKLY".to_string());
            exact &= days_known;
            if !days.is_empty() {
                parts.push(format!("BYDAY={}", days.join(",")));
            }
        }
        "absoluteMonthly" => {
            parts.push("FREQ=MONTHLY".to_string());
            match day {
                Some(day) => push_absolute_day(day, 28, &mut parts),
                None => exact = false,
            }
        }
        "relativeMonthly" => {
            parts.push("FREQ=MONTHLY".to_string());
            relative(&mut parts, &mut exact);
        }
        "absoluteYearly" => {
            parts.push("FREQ=YEARLY".to_string());
            // A day without its month would be that day of every month, so
            // it is written only beside the month; either missing reads from
            // DTSTART.
            exact &= day.is_some() && month.is_some();
            if let Some(month) = month {
                parts.push(format!("BYMONTH={month}"));
                if let (Some(day), Some(shortest)) = (day, shortest_month(month)) {
                    // BYSETPOS picks from the whole year's set, so the clamp
                    // form is exact only with the one month Graph names.
                    push_absolute_day(day, shortest, &mut parts);
                }
            }
        }
        "relativeYearly" => {
            parts.push("FREQ=YEARLY".to_string());
            // Without its month a BYSETPOS would count across the whole
            // year, so the relative parts go only beside the month.
            match month {
                Some(month) => {
                    parts.push(format!("BYMONTH={month}"));
                    relative(&mut parts, &mut exact);
                }
                None => exact = false,
            }
        }
        _ => return None,
    }
    // Graph requires the interval; the EWS adapter supplies one for yearly
    // patterns, which EWS spells without it. The shared grammar caps it at
    // i32::MAX.
    match pattern
        .interval
        .filter(|interval| (1..=I32_MAX).contains(interval))
    {
        None => exact = false,
        Some(interval) if interval > 1 => {
            parts.push(format!("INTERVAL={interval}"));
            // The week start changes a weekly series only when it skips
            // weeks. RFC 5545 assumes Monday; Graph's default is Sunday.
            if pattern.kind.as_deref() == Some("weekly") {
                match read_week_start(pattern) {
                    Some("MO") => {}
                    Some(day) => parts.push(format!("WKST={day}")),
                    None => exact = false,
                }
            }
        }
        _ => {}
    }
    // A missing range is no evidence the series runs forever.
    let Some(range) = recurrence.range.as_ref() else {
        return Some(RuleProjection {
            rule: parts.join(";"),
            exact: false,
        });
    };
    {
        match range.kind.as_deref() {
            Some("numbered") => match range
                .number_of_occurrences
                .filter(|count| (1..=I32_MAX).contains(count))
            {
                Some(count) => parts.push(format!("COUNT={count}")),
                None => exact = false,
            },
            Some("endDate") => match range.end_date.as_deref().and_then(range_end_date) {
                Some(end) => parts.push(format!("UNTIL={}", end.strftime("%Y%m%d"))),
                None => exact = false,
            },
            Some("noEnd") => {}
            _ => exact = false,
        }
    }
    Some(RuleProjection {
        rule: parts.join(";"),
        exact,
    })
}

/// The largest COUNT or INTERVAL the shared rule grammar accepts.
const I32_MAX: u32 = i32::MAX.unsigned_abs();

/// A range `endDate` as a date. EWS spells an `xs:date`, which may carry a
/// zone suffix (`2026-04-29Z`, `2026-04-29-07:00`); the date is its leading
/// `YYYY-MM-DD` either way. Any other suffix is not a date.
fn range_end_date(value: &str) -> Option<civil::Date> {
    let (date, zone) = (value.get(..10)?, value.get(10..)?);
    let zone_ok = match zone.as_bytes() {
        [] | [b'Z'] => true,
        [b'+' | b'-', h1, h2, b':', m1, m2] => {
            [h1, h2, m1, m2].iter().all(|digit| digit.is_ascii_digit())
        }
        _ => false,
    };
    zone_ok.then(|| date.parse().ok()).flatten()
}

/// The pattern's weekdays as RRULE codes, in Graph's order, with whether
/// every name was recognised and there was at least one.
fn read_weekdays(pattern: &GraphRecurrencePattern) -> (Vec<&'static str>, bool) {
    let Some(names) = pattern.days_of_week.as_ref() else {
        return (Vec::new(), false);
    };
    let days = names
        .iter()
        .filter_map(|day| graph_day_to_rrule(day))
        .collect::<Vec<_>>();
    let known = !days.is_empty() && days.len() == names.len();
    (days, known)
}

/// The relative pattern's `index` as a BYSETPOS, absent read as Graph's
/// default `first`. `None` for a name not recognised.
fn read_index(pattern: &GraphRecurrencePattern) -> Option<i32> {
    graph_index_to_setpos(pattern.index.as_deref().unwrap_or("first"))
}

fn read_day(pattern: &GraphRecurrencePattern) -> Option<u32> {
    pattern.day_of_month.filter(|day| (1..=31).contains(day))
}

fn read_month(pattern: &GraphRecurrencePattern) -> Option<u32> {
    pattern.month.filter(|month| (1..=12).contains(month))
}

/// `firstDayOfWeek` as an RRULE code, absent read as Graph's default Sunday.
fn read_week_start(pattern: &GraphRecurrencePattern) -> Option<&'static str> {
    graph_day_to_rrule(pattern.first_day_of_week.as_deref().unwrap_or("sunday"))
}

/// The fewest days `month` (1 to 12) has in any year.
fn shortest_month(month: u32) -> Option<u32> {
    match month {
        2 => Some(28),
        4 | 6 | 9 | 11 => Some(30),
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        _ => None,
    }
}

/// The most days `month` (1 to 12) has in any year.
fn longest_month(month: u32) -> Option<u32> {
    match month {
        2 => Some(29),
        4 | 6 | 9 | 11 => Some(30),
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        _ => None,
    }
}

/// The RFC 5545 spelling of Graph's absolute `dayOfMonth`.
///
/// Exchange places an absolute day a month lacks on that month's last day
/// (the 31st every month falls on February 28th or 29th), where RFC 5545
/// skips a date the month does not have. A day some month in the series may
/// lack is therefore written `BYMONTHDAY=28,..,day;BYSETPOS=-1`, the latest of
/// those dates the month has, which is `min(day, last day)` in every month:
/// Exchange's placement exactly, so an exception in a short month has the
/// slot it replaces. `graph_recurrence_rule` reads the same shape back as the
/// plain day. A day every month has stays a plain `BYMONTHDAY`.
fn push_absolute_day(day: u32, shortest: u32, parts: &mut Vec<String>) {
    if day > shortest && (29..=31).contains(&day) {
        let days = (28..=day).map(|d| d.to_string()).collect::<Vec<_>>();
        parts.push(format!("BYMONTHDAY={}", days.join(",")));
        parts.push("BYSETPOS=-1".to_string());
    } else {
        parts.push(format!("BYMONTHDAY={day}"));
    }
}

/// Why an RRULE cannot be written to Graph, classified by what the refusal is
/// about. A well-formed rule that Graph's `patternedRecurrence` (or this
/// mapping) cannot express is `Unsupported`: the gap is the provider's or this
/// client's, not the caller's. A value that is not an RFC 5545 RRULE at all is
/// the caller's malformed input, `Request(Malformed)` naming
/// `recurrence.rrule`. Either way the write is refused: dropping the rule would
/// turn a recurring event into a one-off, and dropping one part of it would
/// write a different series than the one asked for.
#[derive(Debug)]
pub(crate) enum RecurrenceRefusal {
    Unsupported(String),
    Malformed {
        field: &'static str,
        message: String,
    },
}

pub(crate) fn unexpressible(message: impl Into<String>) -> RecurrenceRefusal {
    RecurrenceRefusal::Unsupported(message.into())
}

pub(crate) fn malformed_rrule(message: impl Into<String>) -> RecurrenceRefusal {
    RecurrenceRefusal::Malformed {
        field: "recurrence.rrule",
        message: message.into(),
    }
}

/// Graph's pattern shape for a validated RRULE. A `None` is a value RFC 5545
/// takes from DTSTART when the rule leaves it out; `anchored` fills it from
/// the event start.
#[derive(Debug)]
pub(crate) enum PatternShape {
    Daily,
    /// `None` is the start's weekday.
    Weekly(Option<Vec<&'static str>>),
    /// `None` is the start's day of the month.
    AbsoluteMonthly(Option<u32>),
    RelativeMonthly {
        days: Vec<&'static str>,
        index: &'static str,
    },
    /// `None`s are the start's month and day.
    AbsoluteYearly {
        month: Option<u32>,
        day: Option<u32>,
    },
    RelativeYearly {
        month: u32,
        days: Vec<&'static str>,
        index: &'static str,
    },
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum RRuleUntil {
    /// A DATE: the whole local day is inside the series.
    Date(civil::Date),
    /// A floating DATE-TIME: a wall clock in the series zone.
    Floating(civil::DateTime),
    /// A UTC DATE-TIME, whose local date depends on the event's time zone.
    Utc(civil::DateTime),
}

/// A validated RRULE in Graph's terms, still waiting for the event start it
/// is anchored on.
#[derive(Debug)]
pub(crate) struct GraphRecurrenceRule {
    pub(crate) shape: PatternShape,
    pub(crate) interval: u32,
    /// Graph name of the RRULE's WKST, RFC 5545's default Monday when absent.
    pub(crate) first_day_of_week: &'static str,
    pub(crate) count: Option<u32>,
    pub(crate) until: Option<RRuleUntil>,
    /// The absolute day came in the month-end clamp form
    /// (`BYMONTHDAY=28,..,N;BYSETPOS=-1`), which means Graph's placement on a
    /// short month's last day, so `check_absolute_series` does not apply.
    pub(crate) month_end: bool,
}

/// What a rule is anchored on: the series' local start date, the zone a UTC
/// `UNTIL` is read in, and the `recurrenceTimeZone` written on the range.
/// `zone` is `None` when the zone cannot be resolved, which leaves such an
/// `UNTIL` on its UTC date. `zone_name` is `None` for a series being created,
/// whose range zone Graph takes from the event start.
///
/// `clock` is what a timed `UNTIL` is placed with (see `UntilClock`).
#[derive(Debug, Clone)]
pub(crate) struct RecurrenceAnchor {
    pub(crate) start: civil::Date,
    pub(crate) zone_name: Option<String>,
    pub(crate) clock: UntilClock,
}

/// What a timed `UNTIL` is placed with on a series, and nothing more: the
/// zone a UTC cutoff is read in and the series' local start time of day in
/// that zone. It carries no date on purpose. Keeping an existing series' end
/// needs only this, while a replacement needs the series' first date too
/// (`RecurrenceAnchor`), and an all-day series' date can be unknown where its
/// clock is not (its UTC-projected read need not show the civil date), so a
/// placeholder date can never reach a cutoff or a range from here.
///
/// `zone` is `None` when the zone cannot be resolved, which leaves a UTC
/// cutoff undeterminable. `clocks` holds one clock, or two when a DST fold
/// leaves the start's instant with two readings there, and is empty when it
/// cannot be determined. An all-day series starts at midnight.
#[derive(Debug, Clone)]
pub(crate) struct UntilClock {
    pub(crate) zone: Option<TimeZone>,
    pub(crate) clocks: Vec<civil::Time>,
}

/// The zone an existing series recurs in, as the event fetched for an update
/// reports it: the range's `recurrenceTimeZone`, else the event's
/// `originalStartTimeZone`.
#[derive(Debug, Clone)]
pub(crate) struct SeriesZone {
    /// The name as Graph spelled it, `None` when there is none to send back:
    /// an explicit range zone is always kept, even one this crate cannot
    /// resolve, since Graph already holds it; one inferred from
    /// `originalStartTimeZone` is kept only when it resolves, so a
    /// `tzone://Microsoft/Custom` marker there never becomes a range zone.
    ///
    /// `originalStartTimeZone` is the zone the event was created in, and the
    /// event's current zone is unreadable under the UTC `Prefer`, so it is
    /// the best evidence there is. It is written explicitly because leaving
    /// the range zone out lets Graph read the range in the zone the start is
    /// sent in, which for a start read back in UTC is UTC: the very drift
    /// this anchoring exists to prevent.
    pub(crate) name: Option<String>,
    /// The name Graph reported, for comparing against a start's own zone.
    pub(crate) reported: Option<String>,
    pub(crate) zone: Option<TimeZone>,
}

impl SeriesZone {
    pub(crate) fn new(range_zone: Option<&str>, original_start_zone: Option<&str>) -> Self {
        let reported = range_zone.or(original_start_zone);
        let zone = reported.and_then(resolve_time_zone);
        let name = match range_zone {
            Some(name) => Some(name.to_string()),
            None => original_start_zone
                .filter(|_| zone.is_some())
                .map(str::to_string),
        };
        Self {
            name,
            reported: reported.map(str::to_string),
            zone,
        }
    }
}

fn start_refusal(message: impl Into<String>) -> RecurrenceRefusal {
    RecurrenceRefusal::Malformed {
        field: "start",
        message: message.into(),
    }
}

impl RecurrenceAnchor {
    /// The anchor of a series the write creates: the start's own date, read
    /// in the start's own zone.
    pub(crate) fn from_event_time(time: &EventTime) -> Result<Self, RecurrenceRefusal> {
        let local = time.local_datetime().ok_or_else(|| {
            start_refusal("Graph recurrence needs the event start to begin with a YYYY-MM-DD date")
        })?;
        Ok(Self {
            start: local.date(),
            zone_name: None,
            clock: UntilClock {
                zone: resolve_time_zone(time.timezone().unwrap_or("UTC")),
                clocks: vec![local.time()],
            },
        })
    }

    /// The anchor of an existing series whose start a patch moves. `time` is
    /// the start exactly as the patch emits it (already converted to the
    /// patch's effective all-day mode).
    ///
    /// The range `startDate` and the pattern defaults derived from it are the
    /// series' local date, in the series zone, not in the start's own zone:
    /// a start read back under the UTC `Prefer` is spelled in UTC, and its
    /// UTC date can be a different weekday than the series' local one
    /// (Monday 00:30 in Oslo is Sunday 23:30 UTC). So a timed start is turned
    /// into its instant and that instant's date in the series zone is taken.
    ///
    /// An all-day start keeps its own date: Graph holds an all-day event as a
    /// civil date at midnight in the start zone, and that date is what the
    /// user picked. Where no date can be determined, the patch is refused
    /// rather than written on a guessed weekday: a series zone that cannot be
    /// resolved unless the start is a wall clock in that same zone, a start
    /// zone that cannot be resolved, and a wall clock a DST transition makes
    /// ambiguous across midnight in the series zone.
    pub(crate) fn in_series_zone(
        time: &EventTime,
        series: &SeriesZone,
    ) -> Result<Self, RecurrenceRefusal> {
        // A series Graph reports no zone for at all recurs in the event's own
        // zone, which is the zone this start is sent in.
        if series.reported.is_none() {
            return Self::from_event_time(time);
        }
        let local = time.local_datetime().ok_or_else(|| {
            start_refusal("Graph recurrence needs the event start to begin with a YYYY-MM-DD date")
        })?;
        let anchor = |start, clocks| Self {
            start,
            zone_name: series.name.clone(),
            clock: UntilClock {
                zone: series.zone.clone(),
                clocks,
            },
        };
        if time.is_all_day() {
            return Ok(anchor(local.date(), vec![civil::Time::midnight()]));
        }
        // The zone Graph will read the start's wall clock in: the name it is
        // sent as, resolved back.
        let wire_name = graph_time_zone_name(time.timezone());
        let undeterminable = || {
            unexpressible(
                "Graph recurrence range start cannot be placed in the series' time zone: the \
                 moved start's date there is not determinable",
            )
        };
        let Some(series_zone) = series.zone.as_ref() else {
            let same_zone = time.instant().is_none()
                && wire_name.is_some()
                && wire_name == graph_time_zone_name(series.reported.as_deref());
            return if same_zone {
                Ok(anchor(local.date(), vec![local.time()]))
            } else {
                Err(undeterminable())
            };
        };
        let (earlier, later) = match time.instant() {
            Some(at) => (at, at),
            None => {
                let own = wire_name
                    .and_then(resolve_time_zone)
                    .ok_or_else(undeterminable)?;
                let candidates = own.to_ambiguous_timestamp(local);
                match (candidates.earlier(), candidates.later()) {
                    (Ok(earlier), Ok(later)) => (earlier, later),
                    _ => return Err(undeterminable()),
                }
            }
        };
        let (first, second) = (
            series_zone.to_datetime(earlier),
            series_zone.to_datetime(later),
        );
        if first.date() != second.date() {
            return Err(unexpressible(
                "Graph recurrence range start cannot be placed in the series' time zone: a DST \
                 transition makes the moved start's local date ambiguous there",
            ));
        }
        let mut clocks = vec![first.time()];
        if second.time() != first.time() {
            clocks.push(second.time());
        }
        Ok(anchor(first.date(), clocks))
    }

    /// The anchor of a rule that replaces a stored TIMED series' rule without
    /// moving its start: the fetched event's start, which is the rule's
    /// DTSTART, read as its date and time of day in the series zone.
    /// `stored_start` is that start, a wall clock in its own `timeZone` (UTC
    /// under the read's `Prefer`), turned into its instant; that instant
    /// names the series' first date wherever it is read.
    ///
    /// The stored range start is not the anchor. Graph may hold one earlier
    /// than the event start, and a replacement anchored there would let
    /// Graph add occurrences between the two that the rule, counted from its
    /// DTSTART, never has, push the first meeting out of a `COUNT`, and take
    /// pattern defaults and the interval phase from the wrong date. `None`
    /// when the start cannot be decoded: the caller refuses rather than
    /// anchoring on a guess. An all-day series is anchored by
    /// `of_civil_date` instead, since its UTC-read start is no instant and
    /// need not show the civil date Graph holds.
    pub(crate) fn of_stored_start(
        series: &SeriesZone,
        zone_name: Option<String>,
        stored_start: (&str, Option<&str>),
    ) -> Option<Self> {
        let (value, zone) = stored_start;
        let local: civil::DateTime = value.parse().ok()?;
        let own = resolve_time_zone(zone?)?;
        let instant = own.to_ambiguous_timestamp(local).unambiguous().ok()?;
        let there = series.zone.as_ref()?.to_datetime(instant);
        Some(Self {
            start: there.date(),
            zone_name,
            clock: UntilClock {
                zone: series.zone.clone(),
                clocks: vec![there.time()],
            },
        })
    }

    /// The anchor of a rule that replaces a stored ALL-DAY series' rule
    /// without moving its start: the civil date Graph holds for the event's
    /// first day (read on the event's own clock by the caller, never taken
    /// from the UTC projection), at midnight.
    pub(crate) fn of_civil_date(
        series: &SeriesZone,
        zone_name: Option<String>,
        date: civil::Date,
    ) -> Self {
        Self {
            start: date,
            zone_name,
            clock: UntilClock::all_day(series),
        }
    }
}

impl UntilClock {
    /// An all-day series' clock: midnight in the series zone. No date is
    /// needed for it, so it is known even where the series' civil date is
    /// not.
    pub(crate) fn all_day(series: &SeriesZone) -> Self {
        Self {
            zone: series.zone.clone(),
            clocks: vec![civil::Time::midnight()],
        }
    }
}

#[cfg(test)]
pub(crate) fn rrule_echoes(
    requested: &str,
    stored: &GraphRecurrence,
    clock: Option<&UntilClock>,
) -> bool {
    matches!(
        match_stored_rule(requested, stored, clock),
        Ok(StoredRuleMatch::Echo)
    )
}

/// How a requested rule stands against the series Graph holds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StoredRuleMatch {
    /// The rule the consumer reads: the recurrence is left out of the patch.
    Echo,
    /// The shown rule of an inexactly read series with only its range
    /// changed: the stored recurrence is sent back with this range end.
    RangeEdit(RangeEnd),
    /// Compile the request as the new series.
    Replace,
}

/// How a range edit ends the stored series.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RangeEnd {
    /// An `endDate` range ending on this inclusive date.
    Until(civil::Date),
    /// A `numbered` range of this many occurrences, counted by Graph from the
    /// stored range start, the origin the shown `COUNT` was read from.
    Count(u32),
    /// A `noEnd` range.
    NoEnd,
}

/// Whether `requested` restates exactly the rule a consumer reads for
/// `stored` (the [`project_graph_rule`] rule), and if not, what it asks of
/// it. Such an echo is not a replacement: the
/// patch leaves the recurrence out and Graph keeps the series as it holds
/// it, range start and interval phase included. Recompiling it would either
/// re-anchor a series nobody asked to change or refuse it over a start the
/// stored pattern already skips; an Outlook user editing a series' title
/// expects its schedule untouched. Parts are compared by name, in any order,
/// with `INTERVAL=1` and `WKST=MO` read as the RFC 5545 defaults they are,
/// numbers by value and `BYDAY` as a set. The original request must pass
/// shared RRULE validation before it can match as an echo or range edit.
///
/// Graph keeps a series end as a date, so the rule read back carries a DATE
/// `UNTIL` where the consumer may have written a timed one. A timed `UNTIL`
/// echoes the stored end when the write path's own cutoff rule
/// (`timed_until_end`), judged against `clock` (the fetched event start's
/// clock in the series zone, the clock a replacement would use) and the
/// STORED pattern, lands on exactly
/// the stored end date: the client re-sending the rule it wrote gets its
/// series untouched, as an Outlook user re-saving a meeting expects. Cutting
/// the stored series at that cutoff leaves it as it is, so this holds over an
/// inexact projection too, the way the DATE echo does.
///
/// Over an exact projection anything else is a replacement, and a timed
/// cutoff that cannot be placed is left for the compiler to refuse. Over an
/// inexact one (`project_graph_rule` could not read a stored field that
/// decides which dates occur) compiling the request would overwrite the
/// stored series with the lossy rule, so a request that restates the shown
/// rule with only its range changed (`UNTIL` moved or added, `COUNT` changed
/// or added, a shown end dropped) is a range edit
/// ([`StoredRuleMatch::RangeEdit`]): an Outlook user changing when a series
/// ends expects its days kept. The stored range is rewritten whole, so its
/// old kind and an unreadable old end do not matter. Such a request whose
/// cutoff cannot be placed on the stored series (no clock, an
/// undeterminable cutoff) or whose `COUNT` is out of range is refused rather
/// than compiled into the lossy rule; a caller that does mean to replace the
/// pattern says so by spelling a part the shown rule left out.
pub(crate) fn match_stored_rule(
    requested: &str,
    stored: &GraphRecurrence,
    clock: Option<&UntilClock>,
) -> Result<StoredRuleMatch, RecurrenceRefusal> {
    fn parts(rule: &str) -> Option<std::collections::BTreeMap<String, String>> {
        let mut out = std::collections::BTreeMap::new();
        let mut seen = std::collections::BTreeSet::new();
        for part in rule.split(';').filter(|part| !part.is_empty()) {
            let (name, value) = part.split_once('=')?;
            let name = name.trim().to_ascii_uppercase();
            if !seen.insert(name.clone()) {
                return None;
            }
            let value = value.trim().to_ascii_uppercase();
            let value = match name.as_str() {
                "BYDAY" => {
                    let mut days: Vec<&str> = value.split(',').collect();
                    days.sort_unstable();
                    days.dedup();
                    days.join(",")
                }
                // Numeric lists as sets of values: the month-end clamp form
                // `BYMONTHDAY=28,29,30;BYSETPOS=-1` echoes in any order.
                "INTERVAL" | "COUNT" | "BYMONTH" | "BYMONTHDAY" | "BYSETPOS" => {
                    let mut numbers = value
                        .split(',')
                        .map(|n| n.trim().parse::<i64>().ok())
                        .collect::<Option<Vec<_>>>()?;
                    numbers.sort_unstable();
                    numbers.dedup();
                    numbers
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                }
                _ => value,
            };
            if (name == "INTERVAL" && value == "1") || (name == "WKST" && value == "MO") {
                continue;
            }
            out.insert(name, value);
        }
        Some(out)
    }
    // A stored pattern whose kind cannot be read was shown with no rule, so
    // any rule requested over it spells parts the shown rule left out: the
    // caller is setting the pattern, and it is compiled as a replacement,
    // its end included. Refusing would leave an Outlook user no way to
    // re-set such a series' schedule without also moving its start.
    let Some(projection) = project_graph_rule(stored).into_rule() else {
        return Ok(StoredRuleMatch::Replace);
    };
    // Comparison normalizes part values. Validate the original text first
    // so a malformed bound cannot become a valid range edit after normalization.
    let parsed = requested
        .parse::<bifrost_types::calendar::RecurrenceRule>()
        .map_err(|error| malformed_rrule(error.to_string()))?;
    // The projection never writes the defaults, so an explicit `INTERVAL=1`
    // or `WKST=MO` may supply the very field it could not read: an
    // unreadable interval, or on a weekly series whose interval is not known
    // to be one (where the week start decides nothing) a week start not
    // known to be Monday, since the projection then leaves it out even when
    // it reads Sunday. The caller is then restating the pattern, a
    // replacement.
    // Where the field was read, or decides nothing, the default is read as
    // the default and the request is matched as usual.
    if let Some(pattern) = stored.pattern.as_ref() {
        let interval = pattern
            .interval
            .filter(|interval| (1..=I32_MAX).contains(interval));
        let interval_unread = interval.is_none();
        let week_start_unread = pattern.kind.as_deref() == Some("weekly")
            && interval != Some(1)
            && read_week_start(pattern) != Some("MO");
        let fills_unread = requested.split(';').any(|part| {
            part.split_once('=').is_some_and(|(name, value)| {
                let name = name.trim().to_ascii_uppercase();
                let value = value.trim().to_ascii_uppercase();
                (interval_unread && name == "INTERVAL" && value.parse::<i64>().ok() == Some(1))
                    || (week_start_unread && name == "WKST" && value == "MO")
            })
        });
        if fills_unread {
            return Ok(StoredRuleMatch::Replace);
        }
    }
    match (parts(requested), parts(&projection.rule)) {
        (Some(mut requested), Some(mut projected)) => {
            // A lone `BYMONTHDAY=-1` is the last day of every month, which
            // `graph_recurrence_rule` writes as Graph's longest day of the
            // month. It is matched against the stored pattern rather than
            // rewritten into one spelling, since a stored day past the month's
            // length (April 31st) is the same series under Exchange's clamp.
            if requested.get("BYMONTHDAY").map(String::as_str) == Some("-1")
                && !requested.contains_key("BYSETPOS")
                && stored_is_month_end(stored)
            {
                requested.remove("BYMONTHDAY");
                for key in ["BYMONTHDAY", "BYSETPOS"] {
                    if let Some(value) = projected.get(key) {
                        requested.insert(key.to_string(), value.clone());
                    }
                }
            }
            if requested == projected {
                return Ok(StoredRuleMatch::Echo);
            }
            requested.remove("UNTIL");
            let until = parsed.until();
            requested.remove("COUNT");
            let projected_until = projected.remove("UNTIL");
            projected.remove("COUNT");
            if requested != projected {
                return Ok(StoredRuleMatch::Replace);
            }
            if projection.exact {
                // Over an exact projection the request names the stored
                // series with another range, and compiling it writes exactly
                // that; an undeterminable cutoff is refused by the compiler.
                // Only a timed UNTIL landing on the stored end is an echo.
                return Ok(match (until, projected_until) {
                    (Some(until), Some(_))
                        if stored_until_end(until, stored, clock)
                            .is_ok_and(|end| Some(end) == range_end_date_of(stored)) =>
                    {
                        StoredRuleMatch::Echo
                    }
                    _ => StoredRuleMatch::Replace,
                });
            }
            // Over an inexact projection only the range differs, so the
            // stored pattern is kept and the range rewritten whole, whatever
            // kind it had: an explicit new bound replaces an unreadable one,
            // and dropping a visible end makes the series run on. The
            // request's pattern parts are the shown ones, so it never comes
            // here asking for an unreadable bound to be cleared: that rule is
            // the echo above.
            let end = match until {
                Some(until) => {
                    let end = stored_until_end(until, stored, clock)?;
                    if Some(end) == range_end_date_of(stored) {
                        return Ok(StoredRuleMatch::Echo);
                    }
                    RangeEnd::Until(end)
                }
                None => parsed.count().map_or(RangeEnd::NoEnd, RangeEnd::Count),
            };
            Ok(StoredRuleMatch::RangeEdit(end))
        }
        _ => Ok(StoredRuleMatch::Replace),
    }
}

/// The stored series' readable `endDate`, for an `endDate` range only.
fn range_end_date_of(stored: &GraphRecurrence) -> Option<civil::Date> {
    let range = stored.range.as_ref()?;
    if range.kind.as_deref() != Some("endDate") {
        return None;
    }
    range.end_date.as_deref().and_then(range_end_date)
}

/// The inclusive end date `until` puts on the STORED series: a DATE is its
/// own end, a timed cutoff is placed by the write path's cutoff rule
/// (`timed_until_end`) against the stored pattern and `clock`. The stored
/// pattern is the series being kept, and its admission check proves only
/// from fields it could read, so an unreadable field makes the placement more
/// conservative, never wrong.
pub(crate) fn stored_until_end(
    until: RecurrenceUntil,
    stored: &GraphRecurrence,
    clock: Option<&UntilClock>,
) -> Result<civil::Date, RecurrenceRefusal> {
    match project_until(until)? {
        RRuleUntil::Date(date) => Ok(date),
        until => {
            let pattern = stored
                .pattern
                .as_ref()
                .ok_or_else(|| undeterminable_end("the stored series has no pattern"))?;
            let clock = clock.ok_or_else(|| {
                undeterminable_end("the event's start in the series' time zone could not be read")
            })?;
            timed_until_end(until, clock, pattern)
        }
    }
}

/// Whether Graph's stored absolute pattern falls on the last day of every
/// month it visits: monthly day 31, or a yearly day at least as long as its
/// month ever is.
fn stored_is_month_end(stored: &GraphRecurrence) -> bool {
    let Some(pattern) = stored.pattern.as_ref() else {
        return false;
    };
    let Some(day) = pattern.day_of_month.filter(|day| (1..=31).contains(day)) else {
        return false;
    };
    match pattern.kind.as_deref() {
        Some("absoluteMonthly") => day == 31,
        Some("absoluteYearly") => pattern
            .month
            .and_then(longest_month)
            .is_some_and(|longest| day >= longest),
        _ => false,
    }
}

/// Whether Graph's pattern can put an occurrence on `date`, with the interval
/// and `firstDayOfWeek` ignored. Those only remove dates, so `Some(false)`
/// proves no occurrence on that date under any phase Graph may count the
/// interval from; `Some(true)` proves nothing, since the date may fall in a
/// week, month or year the interval skips. `None` when the pattern cannot be
/// read. An absolute day a month lacks is read the way Graph places it, on
/// the month's last day.
pub(crate) fn pattern_may_admit(
    pattern: &GraphRecurrencePattern,
    date: civil::Date,
) -> Option<bool> {
    let month_ok =
        || -> Option<bool> { Some(read_month(pattern)? == u32::from(date.month().unsigned_abs())) };
    let absolute_day = || -> Option<bool> {
        let day = read_day(pattern)?;
        let last = u32::from(date.days_in_month().unsigned_abs());
        Some(day.min(last) == u32::from(date.day().unsigned_abs()))
    };
    let weekdays = || -> Option<Vec<&'static str>> {
        let (days, known) = read_weekdays(pattern);
        known.then_some(days)
    };
    let date_day =
        RRULE_WEEKDAYS[usize::from(date.weekday().to_sunday_zero_offset().unsigned_abs())];
    let relative = || -> Option<bool> {
        let days = weekdays()?;
        let index = read_index(pattern)?;
        let first = date.first_of_month();
        let mut matches = (0..i64::from(date.days_in_month()))
            .filter_map(|offset| first.checked_add(jiff::Span::new().days(offset)).ok())
            .filter(|day| {
                days.contains(
                    &RRULE_WEEKDAYS
                        [usize::from(day.weekday().to_sunday_zero_offset().unsigned_abs())],
                )
            });
        let hit = match index {
            -1 => matches.next_back(),
            nth => matches.nth(usize::try_from(nth - 1).ok()?),
        };
        Some(hit == Some(date))
    };
    match pattern.kind.as_deref()? {
        "daily" => Some(true),
        "weekly" => Some(weekdays()?.contains(&date_day)),
        "absoluteMonthly" => absolute_day(),
        "absoluteYearly" => Some(month_ok()? && absolute_day()?),
        "relativeMonthly" => relative(),
        "relativeYearly" => Some(month_ok()? && relative()?),
        _ => None,
    }
}

/// Whether no date from `start` to `end`, both inclusive, can hold an
/// occurrence of `pattern`: a proof of emptiness, never of an occurrence. A
/// readable pattern admits some date within about thirteen months, so the
/// walk ends at the first such date or at `end`; an unreadable one proves
/// nothing and ends it at once.
pub(crate) fn range_provably_empty(
    pattern: &GraphRecurrencePattern,
    start: civil::Date,
    end: civil::Date,
) -> bool {
    let mut date = start;
    while date <= end {
        if pattern_may_admit(pattern, date) != Some(false) {
            return false;
        }
        match date.tomorrow() {
            Ok(next) => date = next,
            Err(_) => return false,
        }
    }
    true
}

fn undeterminable_end(reason: &str) -> RecurrenceRefusal {
    unexpressible(format!(
        "Graph recurrence UNTIL cannot be placed on an inclusive end date: {reason}"
    ))
}

/// The inclusive Graph `endDate` for a timed `UNTIL`: the cutoff's date in
/// the series zone, or the day before when the occurrence on that date
/// starts after the cutoff. Graph's `endDate` is a date and admits that
/// whole day, so writing the cutoff's date alone would add an occurrence the
/// rule excludes (a daily 10:00 meeting with `UNTIL` at 09:00 gains its last
/// day). Where the occurrence's position against the cutoff is not
/// determinable, the write is refused rather than written on a guess: a
/// start clock that cannot be read, a fold reading the start clock or the
/// occurrence both sides of the cutoff, an occurrence clock a DST gap skips
/// on that date, a UTC cutoff in a series zone that cannot be resolved, and a
/// UTC cutoff a rollback across midnight leaves inside a repeated day, where
/// no date bound separates the occurrences before it from those after.
fn timed_until_end(
    until: RRuleUntil,
    clock: &UntilClock,
    pattern: &GraphRecurrencePattern,
) -> Result<civil::Date, RecurrenceRefusal> {
    // Each verdict says whether one reading of the occurrence on the
    // cutoff's date is at or before the cutoff.
    let decide = |date: civil::Date, verdicts: Vec<bool>| {
        if verdicts.is_empty() {
            return Err(undeterminable_end(
                "the series start's time of day is not determinable",
            ));
        }
        if verdicts.iter().all(|kept| *kept) {
            Ok(date)
        } else if verdicts.iter().all(|kept| !kept) {
            date.yesterday()
                .map_err(|_| undeterminable_end("the day before the cutoff is out of range"))
        } else {
            Err(undeterminable_end(
                "a DST fold puts the occurrence on the cutoff date on both sides of it",
            ))
        }
    };
    match until {
        RRuleUntil::Date(date) => Ok(date),
        RRuleUntil::Floating(at) => {
            let date = at.date();
            if pattern_may_admit(pattern, date) == Some(false) {
                return Ok(date);
            }
            let verdicts = clock.clocks.iter().map(|clock| *clock <= at.time());
            decide(date, verdicts.collect())
        }
        RRuleUntil::Utc(at) => {
            let zone = clock.zone.as_ref().ok_or_else(|| {
                undeterminable_end(
                    "a UTC cutoff has no local date while the series' time zone cannot be \
                     resolved",
                )
            })?;
            let cutoff = Offset::UTC
                .to_timestamp(at)
                .map_err(|_| undeterminable_end("the UTC cutoff is out of range"))?;
            let date = zone.to_datetime(cutoff).date();
            // Every reading of the cutoff date's midnight must lie at or
            // before the cutoff, and every reading of the next date's after
            // it; otherwise part of a neighbouring date sits on the wrong
            // side and no date bound is exact.
            let readings = |day: civil::Date| {
                let ambiguous =
                    zone.to_ambiguous_timestamp(day.to_datetime(civil::Time::midnight()));
                [ambiguous.earlier(), ambiguous.later()]
            };
            let next = date
                .tomorrow()
                .map_err(|_| undeterminable_end("the day after the cutoff is out of range"))?;
            let separated = readings(date)
                .into_iter()
                .all(|reading| reading.is_ok_and(|reading| reading <= cutoff))
                && readings(next)
                    .into_iter()
                    .all(|reading| reading.is_ok_and(|reading| reading > cutoff));
            if !separated {
                return Err(undeterminable_end(
                    "a DST rollback across midnight puts the cutoff inside a repeated day",
                ));
            }
            if pattern_may_admit(pattern, date) == Some(false) {
                return Ok(date);
            }
            let mut verdicts = Vec::new();
            for start_clock in &clock.clocks {
                let ambiguous = zone.to_ambiguous_timestamp(date.to_datetime(*start_clock));
                if matches!(ambiguous.offset(), jiff::tz::AmbiguousOffset::Gap { .. }) {
                    return Err(undeterminable_end(
                        "a DST gap skips the series' start time on the cutoff date",
                    ));
                }
                for reading in [ambiguous.earlier(), ambiguous.later()] {
                    let reading = reading
                        .map_err(|_| undeterminable_end("the occurrence is out of range"))?;
                    verdicts.push(reading <= cutoff);
                }
            }
            decide(date, verdicts)
        }
    }
}

pub(crate) fn parse_start_date(value: &str) -> Option<civil::Date> {
    value.get(..10)?.parse().ok()
}

pub(crate) const GRAPH_WEEKDAYS: [&str; 7] = [
    "sunday",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
];

pub(crate) fn graph_weekday(date: civil::Date) -> &'static str {
    GRAPH_WEEKDAYS[usize::from(date.weekday().to_sunday_zero_offset().unsigned_abs())]
}

/// The Gregorian calendar repeats every 400 years: a month's length depends
/// only on its month and on its year modulo 400.
pub(crate) const GREGORIAN_CYCLE_MONTHS: i64 = 400 * 12;

/// Days in a month, counted by its index `year * 12 + month - 1`. The year is
/// reduced into one Gregorian cycle first, which leaves the answer unchanged
/// and keeps any index inside the range `civil::Date` accepts.
pub(crate) fn days_in_indexed_month(index: i64) -> i64 {
    let year = 2000 + (index.div_euclid(12) - 2000).rem_euclid(400);
    let month = index.rem_euclid(12) + 1;
    match (i16::try_from(year), i8::try_from(month)) {
        (Ok(year), Ok(month)) => civil::Date::new(year, month, 1)
            .map(|first| i64::from(first.days_in_month()))
            .unwrap_or(31),
        _ => 31,
    }
}

/// Refuse an absolute series that visits a month lacking its day.
///
/// RFC 5545 skips a recurrence date that does not exist (the 31st of a
/// 30-day month, February 29th outside a leap year). Graph's absolute
/// patterns do not skip: Exchange moves the occurrence to the month's last
/// day. Writing such a series would add occurrences the rule never asked for,
/// so it is refused. Only the months the series actually visits count: the
/// 31st every sixth month from July lands on July and January only and is
/// written as is.
///
/// The walk runs from the start's month in `step_months` steps; a candidate
/// before the start is not an occurrence, `COUNT` counts only real
/// occurrences, and `UNTIL` ends the series. A month's length depends only on
/// its position in the 400-year cycle, and the positions a series visits
/// repeat after at most one cycle's worth of steps, so walking that many
/// steps sees every month the series can ever reach: an open-ended or long
/// series is decided exactly, not by a horizon.
pub(crate) fn check_absolute_series(
    start: civil::Date,
    first_month: u32,
    step_months: u32,
    day: u32,
    count: Option<u32>,
    until: Option<civil::Date>,
) -> Result<(), RecurrenceRefusal> {
    let month_index = |date: civil::Date| i64::from(date.year()) * 12 + i64::from(date.month()) - 1;
    let first = i64::from(start.year()) * 12 + i64::from(first_month) - 1;
    let start_index = month_index(start);
    let until = until.map(|until| (month_index(until), i64::from(until.day())));
    let step = i64::from(step_months.max(1));
    let day = i64::from(day);
    let mut occurrences = 0u32;
    for steps in 0..=GREGORIAN_CYCLE_MONTHS {
        if count.is_some_and(|count| occurrences >= count) {
            break;
        }
        let index = first + steps * step;
        if until.is_some_and(|(until_index, _)| index > until_index) {
            break;
        }
        // A yearly series starts its walk at BYMONTH in the start's year,
        // which can lie before the start's month: not an occurrence, whether
        // or not that month has the day.
        if index < start_index {
            continue;
        }
        let in_until_month = until.filter(|(until_index, _)| index == *until_index);
        let last_day = days_in_indexed_month(index);
        if day > last_day {
            // Graph puts this occurrence on the month's last day; past UNTIL
            // it would not be written at all, and the series is over.
            if in_until_month.is_some_and(|(_, until_day)| last_day > until_day) {
                break;
            }
            // A date the month does not have always falls after a start in
            // that month, so it is a skipped occurrence, never a pre-start one.
            let (year, month) = (index.div_euclid(12), index.rem_euclid(12) + 1);
            return Err(unexpressible(format!(
                "Graph recurrence cannot express day {day} in a series that reaches \
                 {year}-{month:02}, which lacks it: Graph moves such an occurrence to the \
                 month's last day where RFC 5545 skips it"
            )));
        }
        let before_start = index == start_index && day < i64::from(start.day());
        let after_until = in_until_month.is_some_and(|(_, until_day)| day > until_day);
        if !before_start && !after_until {
            occurrences += 1;
        }
    }
    Ok(())
}

impl GraphRecurrenceRule {
    pub(crate) fn anchored(
        self,
        anchor: &RecurrenceAnchor,
    ) -> Result<GraphRecurrence, RecurrenceRefusal> {
        let start = anchor.start;
        let start_day = u32::from(start.day().unsigned_abs());
        let start_month = u32::from(start.month().unsigned_abs());
        let names =
            |days: Vec<&'static str>| Some(days.into_iter().map(ToString::to_string).collect());
        let mut pattern = GraphRecurrencePattern {
            kind: None,
            interval: Some(self.interval),
            month: None,
            day_of_month: None,
            days_of_week: None,
            first_day_of_week: None,
            index: None,
        };
        // An absolute pattern's month walk, run once the end date is known.
        let mut absolute = None;
        let kind = match self.shape {
            PatternShape::Daily => "daily",
            PatternShape::Weekly(days) => {
                pattern.days_of_week = names(days.unwrap_or_else(|| vec![graph_weekday(start)]));
                pattern.first_day_of_week = Some(self.first_day_of_week.to_string());
                "weekly"
            }
            PatternShape::AbsoluteMonthly(day) => {
                let day = day.unwrap_or(start_day);
                absolute = Some((start_month, self.interval, day));
                pattern.day_of_month = Some(day);
                "absoluteMonthly"
            }
            PatternShape::RelativeMonthly { days, index } => {
                pattern.days_of_week = names(days);
                pattern.index = Some(index.to_string());
                "relativeMonthly"
            }
            PatternShape::AbsoluteYearly { month, day } => {
                let month = month.unwrap_or(start_month);
                let day = day.unwrap_or(start_day);
                absolute = Some((month, self.interval.saturating_mul(12), day));
                pattern.month = Some(month);
                pattern.day_of_month = Some(day);
                "absoluteYearly"
            }
            PatternShape::RelativeYearly { month, days, index } => {
                pattern.month = Some(month);
                pattern.days_of_week = names(days);
                pattern.index = Some(index.to_string());
                "relativeYearly"
            }
        };
        pattern.kind = Some(kind.to_string());
        let until = self
            .until
            .map(|until| timed_until_end(until, &anchor.clock, &pattern))
            .transpose()?;
        if let Some(end) = until {
            // A range ending before it starts holds no occurrence, and Graph
            // takes no such range. It is refused rather than repaired: moving
            // either bound would write a series the caller did not ask for,
            // and an Outlook user is told an end before the start is not
            // accepted. Equal dates are a valid range. The end here is
            // already the last date the cutoff admits an occurrence on, so a
            // cutoff before the first occurrence's time of day on the start
            // date is refused too.
            if end < start {
                return Err(malformed_rrule(format!(
                    "Graph recurrence UNTIL ends on {end}, before the series starts on {start}"
                )));
            }
        }
        // Graph's first occurrence is the first pattern date on or after
        // `startDate`, so an event start the pattern cannot select (a
        // Monday-only series from a Tuesday, or a stored Monday series
        // restated to Wednesdays) would be written with that meeting silently
        // gone. RFC 5545 leaves an unsynchronized start undefined, and moving
        // the start onto the first pattern date writes a start nobody asked
        // for, so the rule is refused: an Outlook user expects the meeting
        // they placed to exist, and a refusal is the honest answer when Graph
        // cannot hold it. Interval and `firstDayOfWeek` only remove dates, so
        // `Some(false)` is a proof, not a guess. An inverted range is refused
        // first, as the caller's own contradiction. Like it, the pair is the
        // caller's contradiction (a rule that does not generate the start it
        // is written beside), so it is `Request(Malformed)` on
        // `recurrence.rrule`, as every provider refuses that pair.
        if pattern_may_admit(&pattern, start) == Some(false) {
            return Err(malformed_rrule(format!(
                "Graph recurrence cannot hold the event start on {start}, which its pattern \
                 does not select: Graph would begin the series on a later pattern date and drop \
                 that meeting"
            )));
        }
        if let Some(end) = until {
            // An ordered range can still hold no date the pattern selects (a
            // Monday-only series from a Tuesday to the Wednesday after).
            // Outlook refuses a recurrence with no occurrence in its range,
            // and Graph would hold the event with none, while the rule's own
            // start is its first instance under RFC 5545: the rule is well
            // formed, and Graph cannot hold it.
            if range_provably_empty(&pattern, start, end) {
                return Err(unexpressible(format!(
                    "Graph recurrence from {start} to {end} holds no date its pattern selects"
                )));
            }
        }
        if let Some((first_month, step, day)) = absolute.filter(|_| !self.month_end) {
            check_absolute_series(start, first_month, step, day, self.count, until)?;
        }
        let range_kind = if self.count.is_some() {
            "numbered"
        } else if until.is_some() {
            "endDate"
        } else {
            "noEnd"
        };
        Ok(GraphRecurrence {
            pattern: Some(pattern),
            range: Some(GraphRecurrenceRange {
                kind: Some(range_kind.to_string()),
                start_date: Some(start.to_string()),
                end_date: until.as_ref().map(ToString::to_string),
                recurrence_time_zone: anchor.zone_name.clone(),
                number_of_occurrences: self.count,
            }),
        })
    }
}

#[cfg(test)]
pub(crate) fn graph_recurrence_from_rrule(
    rrule: &str,
    start_date: &str,
) -> Result<GraphRecurrence, RecurrenceRefusal> {
    let start =
        parse_start_date(start_date).ok_or_else(|| malformed_rrule("test start is not a date"))?;
    let anchor = RecurrenceAnchor {
        start,
        zone_name: None,
        clock: UntilClock {
            zone: resolve_time_zone("UTC"),
            clocks: vec![civil::Time::midnight()],
        },
    };
    graph_recurrence_rule(rrule)?.anchored(&anchor)
}

/// Map an RRULE onto a Graph recurrence pattern, or refuse it.
///
/// Every part must land in the pattern with its meaning intact. Equivalent
/// shapes are rewritten: every-day-on-these-weekdays (DAILY with BYDAY) and
/// every-such-weekday of each month or year are weekly patterns, a lone
/// ordinal weekday (`2MO`, `-1FR`) is a relative pattern's index, and values
/// RFC 5545 takes from DTSTART come from the event start. A part Graph would
/// ignore for the chosen pattern type (BYDAY on an absolute pattern, BYMONTH
/// on anything but yearly, BYSETPOS on an absolute pattern) would widen or
/// narrow the series without the caller's knowledge, so it is refused rather
/// than sent.
pub(crate) fn graph_recurrence_rule(rrule: &str) -> Result<GraphRecurrenceRule, RecurrenceRefusal> {
    let parsed = rrule
        .parse::<bifrost_types::calendar::RecurrenceRule>()
        .map_err(|error| malformed_rrule(error.to_string()))?;
    compile_recurrence_rule(&parsed)
}

pub(crate) fn compile_recurrence_rule(
    parsed: &RecurrenceRule,
) -> Result<GraphRecurrenceRule, RecurrenceRefusal> {
    for (key, _) in parsed.parts() {
        if ![
            "FREQ",
            "INTERVAL",
            "BYMONTH",
            "BYMONTHDAY",
            "BYDAY",
            "BYSETPOS",
            "COUNT",
            "UNTIL",
            "WKST",
        ]
        .contains(&key)
        {
            return Err(unexpressible(format!(
                "Graph recurrence cannot express RRULE part {key}"
            )));
        }
    }
    let frequency = parsed
        .value("FREQ")
        .ok_or_else(|| malformed_rrule("RRULE has no FREQ"))?
        .to_ascii_uppercase();
    if !["DAILY", "WEEKLY", "MONTHLY", "YEARLY"].contains(&frequency.as_str()) {
        return Err(unexpressible(format!(
            "Graph recurrence has no FREQ={frequency}"
        )));
    }
    let interval = parsed.interval();
    let count = parsed.count();
    let until = parsed.until().map(project_until).transpose()?;
    let month = rrule_single_number(parsed, "BYMONTH")?;
    let mut month_end = month_end_day(parsed);
    let mut day_of_month = match month_end {
        Some(day) => Some(day),
        None => rrule_single_number(parsed, "BYMONTHDAY")?,
    };
    // A lone `BYMONTHDAY=-1` is the last day of every month the rule visits,
    // which is Graph's longest day of that month: Exchange places it on
    // `min(day, month length)`, the month's last day, in every month (31
    // monthly, February 29th yearly lands on the 28th in a common year). A
    // "last day of the month" picker is a common way to write it, and an
    // Outlook user who picks that expects the series saved, not refused.
    // With BYSETPOS or BYDAY it is not this shape and stays refused below.
    // YEARLY without BYMONTH is refused by the yearly arm as for any day.
    if day_of_month == Some(-1)
        && parsed.value("BYSETPOS").is_none()
        && parsed.value("BYDAY").is_none()
    {
        let longest = match frequency.as_str() {
            "YEARLY" => month
                .and_then(|month| u32::try_from(month).ok())
                .and_then(longest_month)
                .and_then(|day| i32::try_from(day).ok()),
            _ => Some(31),
        };
        if let Some(longest) = longest {
            month_end = Some(longest);
            day_of_month = Some(longest);
        }
    }
    if day_of_month.is_some_and(|day| day < 0) {
        return Err(unexpressible(
            "Graph recurrence cannot count BYMONTHDAY from the end of the month",
        ));
    }
    // The clamp form's BYSETPOS is part of the absolute day, not an index.
    let set_pos = match month_end {
        Some(_) => None,
        None => rrule_single_number(parsed, "BYSETPOS")?,
    };
    let index = set_pos
        .map(|position| {
            rrule_setpos_to_graph(position).ok_or_else(|| {
                unexpressible(format!(
                    "Graph recurrence index has no BYSETPOS={position}; it holds 1 to 4 or -1"
                ))
            })
        })
        .transpose()?;
    let month = month.map(i32::unsigned_abs);
    let day_of_month = day_of_month.map(i32::unsigned_abs);
    let days = parsed.value("BYDAY").map(|_| {
        parsed
            .by_day()
            .iter()
            .map(|day| {
                let name =
                    GRAPH_WEEKDAYS[usize::from(day.weekday.to_sunday_zero_offset().unsigned_abs())];
                RRuleByDay {
                    ordinal: day.ordinal.map(i32::from),
                    day: name,
                }
            })
            .collect::<Vec<_>>()
    });
    // WKST is carried as Graph's `firstDayOfWeek` on weekly patterns, the
    // only Graph pattern it changes; elsewhere RFC 5545 gives it meaning only
    // alongside BYWEEKNO, which is refused above.
    // The shared grammar already validates WKST. Its API retains only text,
    // so this lookup projects it to Graph spelling; keep a fallible boundary
    // rather than panic or silently substitute Monday if that contract changes.
    let first_day_of_week = parsed
        .value("WKST")
        .map(|week_start| {
            rrule_day_to_graph(week_start).ok_or_else(|| {
                malformed_rrule(format!("RRULE WKST {week_start:?} is not a weekday"))
            })
        })
        .transpose()?
        .unwrap_or("monday");

    let forbid = |key: &str, present: bool| {
        if present {
            Err(unexpressible(format!(
                "Graph recurrence cannot express {key} with FREQ={frequency} in this shape"
            )))
        } else {
            Ok(())
        }
    };
    let shape = match frequency.as_str() {
        "DAILY" => {
            forbid("BYMONTH", month.is_some())?;
            forbid("BYMONTHDAY", day_of_month.is_some())?;
            forbid("BYSETPOS", index.is_some())?;
            match days {
                None => PatternShape::Daily,
                // Every day, kept to the listed weekdays, is a weekly pattern
                // on those days. With INTERVAL > 1 the day stride and the week
                // no longer line up.
                Some(days) if interval == 1 => PatternShape::Weekly(Some(plain_days(&days))),
                Some(_) => {
                    return Err(unexpressible(
                        "Graph recurrence cannot express BYDAY on a FREQ=DAILY rule with \
                         INTERVAL > 1",
                    ));
                }
            }
        }
        "WEEKLY" => {
            forbid("BYMONTH", month.is_some())?;
            forbid("BYMONTHDAY", day_of_month.is_some())?;
            forbid("BYSETPOS", index.is_some())?;
            PatternShape::Weekly(days.as_deref().map(plain_days))
        }
        "MONTHLY" => {
            // BYMONTH on a MONTHLY rule keeps some months only; Graph's
            // monthly patterns run every month.
            forbid("BYMONTH", month.is_some())?;
            if let Some(day) = day_of_month {
                forbid("BYDAY", days.is_some())?;
                forbid("BYSETPOS", index.is_some())?;
                PatternShape::AbsoluteMonthly(Some(day))
            } else if let Some(days) = days {
                match relative_days(&days, index)? {
                    Some((days, index)) => PatternShape::RelativeMonthly { days, index },
                    // Every listed weekday of every month is every such
                    // weekday: a weekly pattern.
                    None if interval == 1 => PatternShape::Weekly(Some(plain_days(&days))),
                    None => {
                        return Err(unexpressible(
                            "Graph recurrence cannot express every BYDAY weekday of every n-th \
                             month",
                        ));
                    }
                }
            } else {
                forbid("BYSETPOS", index.is_some())?;
                PatternShape::AbsoluteMonthly(None)
            }
        }
        // YEARLY; FREQ was validated above.
        _ => {
            if let Some(day) = day_of_month {
                forbid("BYDAY", days.is_some())?;
                forbid("BYSETPOS", index.is_some())?;
                let Some(month) = month else {
                    return Err(unexpressible(
                        "Graph recurrence cannot express BYMONTHDAY in every month of a \
                         FREQ=YEARLY rule without BYMONTH",
                    ));
                };
                PatternShape::AbsoluteYearly {
                    month: Some(month),
                    day: Some(day),
                }
            } else if let Some(days) = days {
                let plain = index.is_none() && days.iter().all(|day| day.ordinal.is_none());
                match month {
                    // With BYMONTH, a BYDAY ordinal counts within the month.
                    Some(month) => match relative_days(&days, index)? {
                        Some((days, index)) => PatternShape::RelativeYearly { month, days, index },
                        None => {
                            return Err(unexpressible(
                                "Graph recurrence cannot express every BYDAY weekday of one \
                                 month",
                            ));
                        }
                    },
                    // Every listed weekday of every year is a weekly pattern.
                    None if plain && interval == 1 => PatternShape::Weekly(Some(plain_days(&days))),
                    None => {
                        return Err(unexpressible(
                            "Graph recurrence cannot express a BYDAY weekday counted through a \
                             whole year",
                        ));
                    }
                }
            } else {
                forbid("BYSETPOS", index.is_some())?;
                PatternShape::AbsoluteYearly { month, day: None }
            }
        }
    };
    Ok(GraphRecurrenceRule {
        shape,
        interval,
        first_day_of_week,
        count,
        until,
        month_end: month_end.is_some(),
    })
}

/// One BYDAY item: a Graph weekday name and its RFC 5545 ordinal, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RRuleByDay {
    pub(crate) ordinal: Option<i32>,
    pub(crate) day: &'static str,
}

pub(crate) fn plain_days(days: &[RRuleByDay]) -> Vec<&'static str> {
    days.iter().map(|day| day.day).collect()
}

/// The `daysOfWeek` and `index` of a Graph relative pattern, or `None` when
/// the BYDAY list names every such weekday (no position at all).
///
/// Graph's `index` picks ONE day out of the `daysOfWeek` set, which is exactly
/// BYSETPOS over plain weekdays. An ordinal weekday maps the same way only on
/// its own: `1MO,1TU` is the first Monday AND the first Tuesday, two
/// occurrences, where Graph's first of Monday-or-Tuesday is one.
pub(crate) fn relative_days(
    days: &[RRuleByDay],
    index: Option<&'static str>,
) -> Result<Option<(Vec<&'static str>, &'static str)>, RecurrenceRefusal> {
    if days.iter().all(|day| day.ordinal.is_none()) {
        return Ok(index.map(|index| (plain_days(days), index)));
    }
    match days {
        [
            RRuleByDay {
                ordinal: Some(ordinal),
                day,
            },
        ] if index.is_none() => rrule_setpos_to_graph(*ordinal)
            .map(|index| Some((vec![*day], index)))
            .ok_or_else(|| {
                unexpressible(format!(
                    "Graph recurrence index has no position {ordinal}; it holds 1 to 4 or -1"
                ))
            }),
        _ => Err(unexpressible(
            "Graph recurrence cannot express several ordinal BYDAY values, or an ordinal BYDAY \
             with BYSETPOS",
        )),
    }
}

/// The absolute day N of the month-end clamp form `rrule_from_graph` writes,
/// `BYMONTHDAY=28,..,N;BYSETPOS=-1` with N from 29 to 31 and no BYDAY: the
/// latest of those dates each month has, which is Graph's absolute day N.
/// Any other list stays refused by `rrule_single_number`.
fn month_end_day(parsed: &bifrost_types::calendar::RecurrenceRule) -> Option<i32> {
    if parsed.value("BYDAY").is_some() || parsed.value("BYSETPOS")?.trim() != "-1" {
        return None;
    }
    let mut days = parsed
        .value("BYMONTHDAY")?
        .split(',')
        .map(|day| day.trim().parse::<i32>().ok())
        .collect::<Option<Vec<_>>>()?;
    days.sort_unstable();
    days.dedup();
    let last = *days.last()?;
    ((29..=31).contains(&last) && days.iter().copied().eq(28..=last)).then_some(last)
}

/// These numeric lists were validated by the shared grammar. Graph can
/// carry only one item; cardinality is provider expressibility, not validity.
fn rrule_single_number(
    parsed: &bifrost_types::calendar::RecurrenceRule,
    key: &str,
) -> Result<Option<i32>, RecurrenceRefusal> {
    let Some(value) = parsed.value(key) else {
        return Ok(None);
    };
    if value.contains(',') {
        return Err(unexpressible(format!(
            "Graph recurrence holds a single {key} value"
        )));
    }
    value
        .parse::<i32>()
        .map(Some)
        .map_err(|_| unexpressible(format!("Graph cannot express {key}={value}")))
}

// Same Sunday-first indices as GRAPH_WEEKDAYS and jiff's weekday offsets.
const RRULE_WEEKDAYS: [&str; 7] = ["SU", "MO", "TU", "WE", "TH", "FR", "SA"];

pub(crate) fn graph_day_to_rrule(day: &str) -> Option<&'static str> {
    GRAPH_WEEKDAYS
        .iter()
        .position(|name| name.eq_ignore_ascii_case(day))
        .map(|index| RRULE_WEEKDAYS[index])
}

pub(crate) fn rrule_day_to_graph(day: &str) -> Option<&'static str> {
    RRULE_WEEKDAYS
        .iter()
        .position(|name| name.eq_ignore_ascii_case(day))
        .map(|index| GRAPH_WEEKDAYS[index])
}

pub(crate) fn graph_index_to_setpos(index: &str) -> Option<i32> {
    match index.to_ascii_lowercase().as_str() {
        "first" => Some(1),
        "second" => Some(2),
        "third" => Some(3),
        "fourth" => Some(4),
        "last" => Some(-1),
        _ => None,
    }
}

pub(crate) fn rrule_setpos_to_graph(position: i32) -> Option<&'static str> {
    match position {
        1 => Some("first"),
        2 => Some("second"),
        3 => Some("third"),
        4 => Some("fourth"),
        -1 => Some("last"),
        _ => None,
    }
}

/// RFC 5545 UNTIL is a DATE (`YYYYMMDD`), a floating DATE-TIME
/// (`YYYYMMDDTHHMMSS`) or a UTC DATE-TIME (the same with `Z`). Graph's range
/// end is a local date, which a UTC value only yields once the event's time
/// zone is known.
fn project_until(until: RecurrenceUntil) -> Result<RRuleUntil, RecurrenceRefusal> {
    match until {
        RecurrenceUntil::Date(date) => Ok(RRuleUntil::Date(date)),
        RecurrenceUntil::DateTime {
            date,
            hour,
            minute,
            second,
            utc,
        } => {
            let hour = i8::try_from(hour)
                .map_err(|_| unexpressible("Graph UNTIL hour is out of range"))?;
            let minute = i8::try_from(minute)
                .map_err(|_| unexpressible("Graph UNTIL minute is out of range"))?;
            let second = i8::try_from(second)
                .map_err(|_| unexpressible("Graph UNTIL second is out of range"))?;
            let time = civil::Time::new(hour, minute, second, 0)
                .map_err(|_| unexpressible("Graph cannot express an UNTIL leap second"))?;
            Ok(if utc {
                RRuleUntil::Utc(date.to_datetime(time))
            } else {
                RRuleUntil::Floating(date.to_datetime(time))
            })
        }
        _ => Err(unexpressible("Graph cannot express this UNTIL shape")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(kind: &str) -> GraphRecurrencePattern {
        GraphRecurrencePattern {
            kind: Some(kind.to_string()),
            interval: Some(1),
            month: None,
            day_of_month: None,
            days_of_week: None,
            first_day_of_week: None,
            index: None,
        }
    }

    fn date(value: &str) -> civil::Date {
        value.parse().expect("test date")
    }

    fn anchor(zone: TimeZone, clock: &str) -> UntilClock {
        UntilClock {
            zone: Some(zone),
            clocks: vec![clock.parse().expect("test clock")],
        }
    }

    fn utc(value: &str) -> RRuleUntil {
        RRuleUntil::Utc(value.parse().expect("test datetime"))
    }

    fn absolute(kind: &str, month: Option<u32>, day: u32) -> GraphRecurrence {
        let mut pattern = pattern(kind);
        pattern.month = month;
        pattern.day_of_month = Some(day);
        GraphRecurrence {
            pattern: Some(pattern),
            range: None,
        }
    }

    /// Exchange puts an absolute day a month lacks on its last day; the read
    /// rule says so, rather than skipping the short month as RFC 5545 would
    /// with a plain BYMONTHDAY.
    #[test]
    fn absolute_day_a_month_lacks_reads_as_the_month_end_clamp() {
        for (recurrence, rule) in [
            (
                absolute("absoluteMonthly", None, 28),
                "FREQ=MONTHLY;BYMONTHDAY=28",
            ),
            (
                absolute("absoluteMonthly", None, 29),
                "FREQ=MONTHLY;BYMONTHDAY=28,29;BYSETPOS=-1",
            ),
            (
                absolute("absoluteMonthly", None, 31),
                "FREQ=MONTHLY;BYMONTHDAY=28,29,30,31;BYSETPOS=-1",
            ),
            (
                absolute("absoluteYearly", Some(2), 29),
                "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=28,29;BYSETPOS=-1",
            ),
            (
                absolute("absoluteYearly", Some(4), 31),
                "FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=28,29,30,31;BYSETPOS=-1",
            ),
            (
                absolute("absoluteYearly", Some(1), 31),
                "FREQ=YEARLY;BYMONTH=1;BYMONTHDAY=31",
            ),
            (
                absolute("absoluteYearly", Some(4), 30),
                "FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=30",
            ),
        ] {
            assert_eq!(rrule_from_graph(&recurrence).as_deref(), Some(rule));
        }
    }

    /// The clamp form reads back as Graph's plain day with no short-month
    /// refusal, echoes in any order, and is never an echo of the plain day,
    /// which RFC 5545 reads as a different series.
    #[test]
    fn month_end_clamp_round_trips_and_echoes() {
        let written = graph_recurrence_from_rrule(
            "FREQ=MONTHLY;BYMONTHDAY=28,29,30,31;BYSETPOS=-1",
            "2026-01-31",
        )
        .expect("clamp form is Graph's day 31");
        let pattern = written.pattern.as_ref().expect("pattern");
        assert_eq!(pattern.kind.as_deref(), Some("absoluteMonthly"));
        assert_eq!(pattern.day_of_month, Some(31));
        assert_eq!(pattern.index, None);
        let yearly = graph_recurrence_from_rrule(
            "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29,28;BYSETPOS=-1",
            "2028-02-29",
        )
        .expect("clamp form is Graph's February 29th");
        let pattern = yearly.pattern.as_ref().expect("pattern");
        assert_eq!((pattern.month, pattern.day_of_month), (Some(2), Some(29)));
        // The plain day still visits February and is still refused.
        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=MONTHLY;BYMONTHDAY=31", "2026-01-31"),
            Err(RecurrenceRefusal::Unsupported(_))
        ));
        // Not the clamp shape: still one value too many for Graph.
        for rule in [
            "FREQ=MONTHLY;BYMONTHDAY=29,30,31;BYSETPOS=-1",
            "FREQ=MONTHLY;BYMONTHDAY=28,29,30,31;BYSETPOS=1",
            "FREQ=MONTHLY;BYMONTHDAY=28,29,30,31",
            "FREQ=YEARLY;BYMONTHDAY=28,29;BYSETPOS=-1",
        ] {
            assert!(
                matches!(
                    graph_recurrence_from_rrule(rule, "2026-01-31"),
                    Err(RecurrenceRefusal::Unsupported(_))
                ),
                "{rule}"
            );
        }
        let stored = absolute("absoluteMonthly", None, 31);
        assert!(rrule_echoes(
            "FREQ=MONTHLY;BYMONTHDAY=31,30,29,28;BYSETPOS=-1",
            &stored,
            None
        ));
        assert!(!rrule_echoes("FREQ=MONTHLY;BYMONTHDAY=31", &stored, None));
    }

    /// A lone `BYMONTHDAY=-1` is Graph's longest day of the month, written
    /// without the short-month refusal, and echoes every stored pattern that
    /// lands on each month's last day.
    #[test]
    fn last_day_of_month_is_graphs_longest_day() {
        for (rule, start, month, day) in [
            ("FREQ=MONTHLY;BYMONTHDAY=-1", "2026-02-28", None, 31),
            (
                "FREQ=MONTHLY;INTERVAL=2;BYMONTHDAY=-1;COUNT=6",
                "2026-04-30",
                None,
                31,
            ),
            (
                "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=-1",
                "2026-02-28",
                Some(2),
                29,
            ),
            (
                "FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=-1",
                "2026-04-30",
                Some(4),
                30,
            ),
            (
                "FREQ=YEARLY;BYMONTH=1;BYMONTHDAY=-1",
                "2026-01-31",
                Some(1),
                31,
            ),
        ] {
            let written = graph_recurrence_from_rrule(rule, start).expect(rule);
            let pattern = written.pattern.as_ref().expect("pattern");
            assert_eq!(
                (
                    pattern.month,
                    pattern.day_of_month,
                    pattern.index.as_deref()
                ),
                (month, Some(day), None),
                "{rule}"
            );
        }
        // A start that is not a month end is not selected by the rule: the
        // caller's malformed pair.
        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=MONTHLY;BYMONTHDAY=-1", "2026-01-30"),
            Err(RecurrenceRefusal::Malformed { .. })
        ));
        for rule in [
            "FREQ=MONTHLY;BYMONTHDAY=-2",
            "FREQ=MONTHLY;BYMONTHDAY=-1;BYSETPOS=-1",
            "FREQ=MONTHLY;BYMONTHDAY=-1;BYDAY=FR",
            "FREQ=YEARLY;BYMONTHDAY=-1",
        ] {
            assert!(
                matches!(
                    graph_recurrence_from_rrule(rule, "2026-01-31"),
                    Err(RecurrenceRefusal::Unsupported(_))
                ),
                "{rule}"
            );
        }
        assert!(rrule_echoes(
            "FREQ=MONTHLY;BYMONTHDAY=-1",
            &absolute("absoluteMonthly", None, 31),
            None
        ));
        assert!(rrule_echoes(
            "FREQ=YEARLY;BYMONTH=1;BYMONTHDAY=-1",
            &absolute("absoluteYearly", Some(1), 31),
            None
        ));
        // April 31st is April 30th under Exchange's clamp.
        for day in [30, 31] {
            assert!(rrule_echoes(
                "FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=-1",
                &absolute("absoluteYearly", Some(4), day),
                None
            ));
        }
        for stored in [
            absolute("absoluteMonthly", None, 30),
            absolute("absoluteYearly", Some(2), 28),
            absolute("absoluteYearly", Some(4), 29),
        ] {
            assert!(!rrule_echoes("FREQ=MONTHLY;BYMONTHDAY=-1", &stored, None));
            assert!(!rrule_echoes(
                "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=-1",
                &stored,
                None
            ));
        }
        assert!(!rrule_echoes(
            "FREQ=MONTHLY;BYMONTHDAY=-1;BYSETPOS=-1",
            &absolute("absoluteMonthly", None, 31),
            None
        ));
    }

    /// A timed `UNTIL` echoes a stored end date exactly when the write
    /// path's cutoff rule lands on it; not without an anchor, and not where
    /// the projection drops a field deciding which dates occur.
    #[test]
    fn a_timed_until_echoes_the_stored_end_date() {
        // Daily at 10:00 Oslo (08:00 UTC in April), ending 2026-04-29.
        let mut stored = GraphRecurrence {
            pattern: Some(pattern("daily")),
            range: Some(GraphRecurrenceRange {
                kind: Some("endDate".to_string()),
                start_date: Some("2026-04-01".to_string()),
                end_date: Some("2026-04-29".to_string()),
                recurrence_time_zone: Some("Europe/Oslo".to_string()),
                number_of_occurrences: None,
            }),
        };
        let anchor = UntilClock {
            zone: resolve_time_zone("Europe/Oslo"),
            clocks: vec![civil::time(10, 0, 0, 0)],
        };
        // 07:00 UTC on the 30th is before that day's 10:00 meeting.
        for rule in [
            "FREQ=DAILY;UNTIL=20260430T070000Z",
            "FREQ=DAILY;UNTIL=20260430T090000",
            "FREQ=DAILY;UNTIL=20260429T080000Z",
            "FREQ=DAILY;UNTIL=20260429",
        ] {
            assert!(rrule_echoes(rule, &stored, Some(&anchor)), "{rule}");
        }
        for rule in [
            // The 30th's meeting is admitted: a later end.
            "FREQ=DAILY;UNTIL=20260430T080000Z",
            // The 29th's meeting is cut: an earlier end.
            "FREQ=DAILY;UNTIL=20260429T075959Z",
            "FREQ=DAILY;UNTIL=20260430",
        ] {
            assert!(!rrule_echoes(rule, &stored, Some(&anchor)), "{rule}");
        }
        assert!(!rrule_echoes(
            "FREQ=DAILY;UNTIL=20260430T070000Z",
            &stored,
            None
        ));
        // A relative pattern with no index is Graph's first Monday, read
        // exactly as the explicit `first`; every Monday is a different
        // series. The cutoff, on Wednesday the 29th, is on no date any of
        // these patterns selects, so the cutoff rule alone lands on the
        // stored end.
        let mut relative = pattern("relativeMonthly");
        relative.days_of_week = Some(vec!["Monday".to_string()]);
        for index in [None, Some("first"), Some("First")] {
            relative.index = index.map(str::to_string);
            stored.pattern = Some(relative.clone());
            assert!(
                rrule_echoes(
                    "FREQ=MONTHLY;BYDAY=MO;BYSETPOS=1;UNTIL=20260429T080000Z",
                    &stored,
                    Some(&anchor)
                ),
                "{index:?}"
            );
            assert!(!rrule_echoes(
                "FREQ=MONTHLY;BYDAY=MO;UNTIL=20260429T080000Z",
                &stored,
                Some(&anchor)
            ));
        }
        // An unrecognised index leaves the projection inexact, and the shown
        // rule with a timed UNTIL still echoes: the cutoff is placed on the
        // stored pattern, which cannot rule the 29th out, so the 10:00 Oslo
        // meeting decides and the 29th is kept, the stored end.
        relative.index = Some("fifth".to_string());
        stored.pattern = Some(relative);
        assert!(rrule_echoes(
            "FREQ=MONTHLY;BYDAY=MO;UNTIL=20260429T080000Z",
            &stored,
            Some(&anchor)
        ));
    }

    /// Over an inexact projection, the shown rule with only its UNTIL moved
    /// keeps the stored pattern instead of compiling the lossy rule; a cutoff
    /// that cannot be placed on the stored series is refused. Over an exact
    /// one the same request is an ordinary replacement.
    #[test]
    fn an_inexact_series_end_moves_without_its_lossy_rule() {
        let mut weekly = pattern("weekly");
        weekly.days_of_week = Some(vec!["funday".to_string()]);
        let mut stored = GraphRecurrence {
            pattern: Some(weekly),
            range: Some(GraphRecurrenceRange {
                kind: Some("endDate".to_string()),
                start_date: Some("2026-04-01".to_string()),
                end_date: Some("2026-04-29".to_string()),
                recurrence_time_zone: Some("Europe/Oslo".to_string()),
                number_of_occurrences: None,
            }),
        };
        let anchor = UntilClock {
            zone: resolve_time_zone("Europe/Oslo"),
            clocks: vec![civil::time(10, 0, 0, 0)],
        };
        let shown = project_graph_rule(&stored).into_rule().expect("weekly");
        assert!(!shown.exact);
        assert_eq!(shown.rule, "FREQ=WEEKLY;UNTIL=20260429");
        let check = |rule: &str, anchor: Option<&UntilClock>, stored: &GraphRecurrence| {
            match_stored_rule(rule, stored, anchor).map_err(|refusal| format!("{refusal:?}"))
        };
        for (rule, expected) in [
            ("FREQ=WEEKLY;UNTIL=20260429", StoredRuleMatch::Echo),
            ("FREQ=WEEKLY;UNTIL=20260429T080000Z", StoredRuleMatch::Echo),
            (
                "FREQ=WEEKLY;UNTIL=20260520",
                StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(2026, 5, 20))),
            ),
            // 07:00 UTC on 20 May is before that day's 10:00 Oslo meeting.
            (
                "FREQ=WEEKLY;UNTIL=20260520T070000Z",
                StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(2026, 5, 19))),
            ),
            // A part the shown rule left out is a deliberate replacement.
            (
                "FREQ=WEEKLY;BYDAY=WE;UNTIL=20260520",
                StoredRuleMatch::Replace,
            ),
            (
                "FREQ=WEEKLY;INTERVAL=2;UNTIL=20260520",
                StoredRuleMatch::Replace,
            ),
            // A spelled default of a field that was read, or that decides
            // nothing here, is the default.
            (
                "FREQ=WEEKLY;WKST=MO;UNTIL=20260520",
                StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(2026, 5, 20))),
            ),
            (
                "FREQ=WEEKLY;INTERVAL=1;UNTIL=20260429",
                StoredRuleMatch::Echo,
            ),
            // Any other range change keeps the stored pattern too: a COUNT
            // in place of the end, or the shown end dropped.
            (
                "FREQ=WEEKLY;COUNT=6",
                StoredRuleMatch::RangeEdit(RangeEnd::Count(6)),
            ),
            ("FREQ=WEEKLY", StoredRuleMatch::RangeEdit(RangeEnd::NoEnd)),
        ] {
            assert_eq!(check(rule, Some(&anchor), &stored), Ok(expected), "{rule}");
        }
        assert!(check("FREQ=WEEKLY;COUNT=6;UNTIL=20260520", Some(&anchor), &stored).is_err());
        // A DATE end needs no anchor; a timed one cannot be placed without.
        assert_eq!(
            check("FREQ=WEEKLY;UNTIL=20260520", None, &stored),
            Ok(StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(
                2026, 5, 20
            ))))
        );
        assert!(check("FREQ=WEEKLY;UNTIL=20260520T070000Z", None, &stored).is_err());
        // A spelled default that supplies the unread field restates the
        // pattern: an unreadable interval, or an unreadable week start on a
        // series that skips weeks.
        let mut unread_interval = stored.clone();
        unread_interval.pattern.as_mut().expect("pattern").interval = Some(0);
        assert_eq!(
            check(
                "FREQ=WEEKLY;INTERVAL=1;UNTIL=20260520",
                Some(&anchor),
                &unread_interval
            ),
            Ok(StoredRuleMatch::Replace)
        );
        // A readable Sunday week start beside that unreadable interval is
        // left out of the shown rule too, so `WKST=MO` restates it.
        unread_interval
            .pattern
            .as_mut()
            .expect("pattern")
            .first_day_of_week = Some("sunday".to_string());
        assert_eq!(
            check(
                "FREQ=WEEKLY;WKST=MO;UNTIL=20260520",
                Some(&anchor),
                &unread_interval
            ),
            Ok(StoredRuleMatch::Replace)
        );
        assert_eq!(
            check(
                "FREQ=WEEKLY;WKST=MO;UNTIL=20260429",
                Some(&anchor),
                &unread_interval
            ),
            Ok(StoredRuleMatch::Replace)
        );
        let mut unread_week_start = stored.clone();
        if let Some(pattern) = unread_week_start.pattern.as_mut() {
            pattern.interval = Some(2);
            pattern.first_day_of_week = Some("someday".to_string());
        }
        assert_eq!(
            project_graph_rule(&unread_week_start)
                .into_rule()
                .map(|projection| projection.rule),
            Some("FREQ=WEEKLY;INTERVAL=2;UNTIL=20260429".to_string())
        );
        assert_eq!(
            check(
                "FREQ=WEEKLY;INTERVAL=2;WKST=MO;UNTIL=20260520",
                Some(&anchor),
                &unread_week_start
            ),
            Ok(StoredRuleMatch::Replace)
        );
        assert_eq!(
            check(
                "FREQ=WEEKLY;INTERVAL=2;UNTIL=20260520",
                Some(&anchor),
                &unread_week_start
            ),
            Ok(StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(
                2026, 5, 20
            ))))
        );
        // Readable weekdays: the same request names the stored series with
        // another end and compiles exactly.
        stored.pattern.as_mut().expect("pattern").days_of_week =
            Some(vec!["Wednesday".to_string()]);
        assert_eq!(
            check(
                "FREQ=WEEKLY;BYDAY=WE;UNTIL=20260520",
                Some(&anchor),
                &stored
            ),
            Ok(StoredRuleMatch::Replace)
        );
        assert_eq!(
            check("FREQ=WEEKLY;BYDAY=WE;UNTIL=20260520T070000Z", None, &stored),
            Ok(StoredRuleMatch::Replace)
        );
    }

    /// Over an inexact projection the stored range is classified directly: a
    /// numbered, noEnd, unknown-kind or unreadable range takes any explicit
    /// new bound as a range edit, a rule restating the shown one (which left
    /// an unreadable bound out) is an echo, and a COUNT out of range is
    /// refused rather than compiled into the lossy rule.
    #[test]
    fn an_inexact_series_takes_any_range_edit_without_its_lossy_rule() {
        let mut weekly = pattern("weekly");
        weekly.days_of_week = Some(vec!["funday".to_string()]);
        let stored = |kind: &str, end: Option<&str>, count: Option<u32>| GraphRecurrence {
            pattern: Some(weekly.clone()),
            range: Some(GraphRecurrenceRange {
                kind: Some(kind.to_string()),
                start_date: Some("2026-04-01".to_string()),
                end_date: end.map(str::to_string),
                recurrence_time_zone: Some("Europe/Oslo".to_string()),
                number_of_occurrences: count,
            }),
        };
        let check = |rule: &str, stored: &GraphRecurrence| {
            match_stored_rule(rule, stored, None).map_err(|refusal| format!("{refusal:?}"))
        };
        let numbered = stored("numbered", Some("0001-01-01"), Some(10));
        assert_eq!(
            project_graph_rule(&numbered)
                .into_rule()
                .map(|projection| projection.rule),
            Some("FREQ=WEEKLY;COUNT=10".to_string())
        );
        for (rule, expected) in [
            ("FREQ=WEEKLY;COUNT=10", StoredRuleMatch::Echo),
            (
                "FREQ=WEEKLY;COUNT=12",
                StoredRuleMatch::RangeEdit(RangeEnd::Count(12)),
            ),
            (
                "FREQ=WEEKLY;UNTIL=20260520",
                StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(2026, 5, 20))),
            ),
            ("FREQ=WEEKLY", StoredRuleMatch::RangeEdit(RangeEnd::NoEnd)),
            ("FREQ=WEEKLY;BYDAY=MO;COUNT=12", StoredRuleMatch::Replace),
        ] {
            assert_eq!(check(rule, &numbered), Ok(expected), "{rule}");
        }
        assert!(check("FREQ=WEEKLY;COUNT=0", &numbered).is_err());
        assert!(check("FREQ=WEEKLY;COUNT=2147483648", &numbered).is_err());
        // A noEnd series, and ranges whose end or kind cannot be read: the
        // shown rule has no bound, so restating it is an echo and an explicit
        // bound is a range edit.
        for stored in [
            stored("noEnd", Some("0001-01-01"), None),
            stored("endDate", Some("someday"), None),
            stored("sometimes", None, None),
            stored("numbered", None, Some(0)),
        ] {
            assert_eq!(check("FREQ=WEEKLY", &stored), Ok(StoredRuleMatch::Echo));
            assert_eq!(
                check("FREQ=WEEKLY;COUNT=4", &stored),
                Ok(StoredRuleMatch::RangeEdit(RangeEnd::Count(4)))
            );
            assert_eq!(
                check("FREQ=WEEKLY;UNTIL=20260520", &stored),
                Ok(StoredRuleMatch::RangeEdit(RangeEnd::Until(civil::date(
                    2026, 5, 20
                ))))
            );
        }
        // Over an exact projection a range change is still a replacement.
        let mut readable = numbered.clone();
        readable.pattern.as_mut().expect("pattern").days_of_week =
            Some(vec!["Wednesday".to_string()]);
        assert_eq!(
            check("FREQ=WEEKLY;BYDAY=WE;COUNT=12", &readable),
            Ok(StoredRuleMatch::Replace)
        );
        assert_eq!(
            check("FREQ=WEEKLY;BYDAY=WE", &readable),
            Ok(StoredRuleMatch::Replace)
        );
    }

    /// Every date-deciding field is read the way Graph holds it: names in
    /// any case, an absent index as `first`, an absent week start as Sunday.
    /// A field that cannot be read is left out, the rule stays a valid RRULE
    /// (no lone BYSETPOS, no out-of-range number, no BYMONTHDAY without its
    /// yearly month), and the projection is inexact.
    /// An absent pattern, an absent kind and an unknown kind leave no rule,
    /// and the series reads as such rather than as a one-off; a rule
    /// requested over it sets the pattern, a replacement.
    #[test]
    fn unreadable_pattern_kind_projects_no_rule_and_is_replaced() {
        for recurrence in [
            serde_json::json!({ "range": { "type": "noEnd", "startDate": "2026-03-23" } }),
            serde_json::json!({ "pattern": { "interval": 1 },
                "range": { "type": "noEnd", "startDate": "2026-03-23" } }),
            serde_json::json!({ "pattern": { "type": "fortnightlyLunar", "interval": 1 },
                "range": { "type": "endDate", "startDate": "2026-03-23", "endDate": "2026-08-31" } }),
        ] {
            let stored: GraphRecurrence = serde_json::from_value(recurrence).unwrap();
            let projection = project_graph_rule(&stored);
            assert_eq!(projection, SeriesProjection::Unreadable);
            assert_eq!(projection.rule(), None);
            assert!(projection.incomplete());
            assert!(matches!(
                match_stored_rule("FREQ=WEEKLY;BYDAY=MO", &stored, None),
                Ok(StoredRuleMatch::Replace)
            ));
        }
    }

    #[test]
    fn read_projection_keeps_or_flags_every_date_deciding_field() {
        let project = |pattern: GraphRecurrencePattern, range: Option<GraphRecurrenceRange>| {
            let projection = project_graph_rule(&GraphRecurrence {
                pattern: Some(pattern),
                range,
            })
            .into_rule()
            .expect("known kind");
            (projection.rule, projection.exact)
        };
        let with = |kind: &str,
                    days: Option<&[&str]>,
                    index: Option<&str>,
                    month: Option<u32>,
                    day: Option<u32>,
                    interval: Option<u32>,
                    week_start: Option<&str>| {
            let mut pattern = pattern(kind);
            pattern.days_of_week =
                days.map(|days| days.iter().map(|day| (*day).to_string()).collect());
            pattern.index = index.map(str::to_string);
            pattern.month = month;
            pattern.day_of_month = day;
            pattern.interval = interval;
            pattern.first_day_of_week = week_start.map(str::to_string);
            pattern
        };
        let no_end = || {
            Some(GraphRecurrenceRange {
                kind: Some("noEnd".to_string()),
                start_date: Some("2026-04-01".to_string()),
                end_date: None,
                recurrence_time_zone: None,
                number_of_occurrences: None,
            })
        };
        let mo = Some(&["Monday"][..]);
        for (pattern, rule, exact) in [
            (
                with("relativeMonthly", mo, None, None, None, Some(1), None),
                "FREQ=MONTHLY;BYDAY=MO;BYSETPOS=1",
                true,
            ),
            (
                with(
                    "relativeYearly",
                    mo,
                    Some("Last"),
                    Some(5),
                    None,
                    Some(1),
                    None,
                ),
                "FREQ=YEARLY;BYMONTH=5;BYDAY=MO;BYSETPOS=-1",
                true,
            ),
            (
                with(
                    "weekly",
                    Some(&["MONDAY", "friday"]),
                    None,
                    None,
                    None,
                    Some(2),
                    Some("Monday"),
                ),
                "FREQ=WEEKLY;BYDAY=MO,FR;INTERVAL=2",
                true,
            ),
            (
                with("weekly", mo, None, None, None, Some(2), None),
                "FREQ=WEEKLY;BYDAY=MO;INTERVAL=2;WKST=SU",
                true,
            ),
            (
                with(
                    "absoluteYearly",
                    None,
                    None,
                    Some(4),
                    Some(30),
                    Some(1),
                    None,
                ),
                "FREQ=YEARLY;BYMONTH=4;BYMONTHDAY=30",
                true,
            ),
            // Graph requires the interval; the shared grammar caps it.
            (
                with("daily", None, None, None, None, None, None),
                "FREQ=DAILY",
                false,
            ),
            (
                with("daily", None, None, None, None, Some(1 << 31), None),
                "FREQ=DAILY",
                false,
            ),
            (
                with(
                    "weekly",
                    Some(&["monday", "funday"]),
                    None,
                    None,
                    None,
                    Some(1),
                    None,
                ),
                "FREQ=WEEKLY;BYDAY=MO",
                false,
            ),
            (
                with("weekly", mo, None, None, None, Some(2), Some("someday")),
                "FREQ=WEEKLY;BYDAY=MO;INTERVAL=2",
                false,
            ),
            (
                with(
                    "relativeMonthly",
                    Some(&["funday"]),
                    Some("second"),
                    None,
                    None,
                    Some(1),
                    None,
                ),
                "FREQ=MONTHLY",
                false,
            ),
            (
                with(
                    "relativeMonthly",
                    mo,
                    Some("fifth"),
                    None,
                    None,
                    Some(1),
                    None,
                ),
                "FREQ=MONTHLY;BYDAY=MO",
                false,
            ),
            (
                with(
                    "relativeYearly",
                    mo,
                    Some("second"),
                    None,
                    None,
                    Some(1),
                    None,
                ),
                "FREQ=YEARLY",
                false,
            ),
            (
                with("absoluteMonthly", None, None, None, Some(0), Some(1), None),
                "FREQ=MONTHLY",
                false,
            ),
            (
                with("absoluteMonthly", None, None, None, None, Some(1), None),
                "FREQ=MONTHLY",
                false,
            ),
            (
                with(
                    "absoluteYearly",
                    None,
                    None,
                    Some(13),
                    Some(5),
                    Some(1),
                    None,
                ),
                "FREQ=YEARLY",
                false,
            ),
            (
                with("absoluteYearly", None, None, None, Some(5), Some(1), None),
                "FREQ=YEARLY",
                false,
            ),
            (
                with("absoluteYearly", None, None, Some(5), None, Some(1), None),
                "FREQ=YEARLY;BYMONTH=5",
                false,
            ),
            (
                with("daily", None, None, None, None, Some(0), None),
                "FREQ=DAILY",
                false,
            ),
        ] {
            assert_eq!(
                project(pattern, no_end()),
                (rule.to_string(), exact),
                "{rule}"
            );
        }
        // A missing range is no evidence the series runs forever.
        assert_eq!(
            project(pattern("daily"), None),
            ("FREQ=DAILY".to_string(), false)
        );
        let range = |kind: &str, end: Option<&str>, count: Option<u32>| {
            Some(GraphRecurrenceRange {
                kind: Some(kind.to_string()),
                start_date: Some("2026-04-01".to_string()),
                end_date: end.map(str::to_string),
                recurrence_time_zone: None,
                number_of_occurrences: count,
            })
        };
        for (range, rule, exact) in [
            (
                range("endDate", Some("2026-04-29"), None),
                "FREQ=DAILY;UNTIL=20260429",
                true,
            ),
            // An EWS xs:date with a zone suffix.
            (
                range("endDate", Some("2026-04-29-07:00"), None),
                "FREQ=DAILY;UNTIL=20260429",
                true,
            ),
            (range("numbered", None, Some(3)), "FREQ=DAILY;COUNT=3", true),
            (range("noEnd", None, None), "FREQ=DAILY", true),
            (
                range("endDate", Some("2026-02-30"), None),
                "FREQ=DAILY",
                false,
            ),
            (range("endDate", None, None), "FREQ=DAILY", false),
            (
                range("endDate", Some("2026-04-29Z"), None),
                "FREQ=DAILY;UNTIL=20260429",
                true,
            ),
            (
                range("endDate", Some("2026-04-29garbage"), None),
                "FREQ=DAILY",
                false,
            ),
            (range("numbered", None, Some(1 << 31)), "FREQ=DAILY", false),
            (range("numbered", None, Some(0)), "FREQ=DAILY", false),
            (range("someday", None, None), "FREQ=DAILY", false),
        ] {
            assert_eq!(
                project(pattern("daily"), range),
                (rule.to_string(), exact),
                "{rule}"
            );
        }
    }

    /// The admission check reads the same fields the projection does.
    #[test]
    fn admission_reads_names_in_any_case() {
        let mut relative = pattern("relativeMonthly");
        relative.days_of_week = Some(vec!["MONDAY".to_string()]);
        relative.index = Some("Second".to_string());
        // 2026-06-08 is June's second Monday, 2026-06-01 its first.
        assert_eq!(pattern_may_admit(&relative, date("2026-06-08")), Some(true));
        assert_eq!(
            pattern_may_admit(&relative, date("2026-06-01")),
            Some(false)
        );
        relative.index = None;
        assert_eq!(pattern_may_admit(&relative, date("2026-06-01")), Some(true));
    }

    /// A caller's start the pattern cannot select would be written with that
    /// meeting dropped, since Graph begins at the next pattern date: refused
    /// as the caller's malformed rule, as every provider refuses that pair.
    #[test]
    fn off_pattern_start_is_refused() {
        // 2026-06-02 is a Tuesday, 2026-06-01 a Monday.
        for (rrule, start) in [
            ("FREQ=WEEKLY;BYDAY=MO", "2026-06-02"),
            ("FREQ=MONTHLY;BYDAY=1MO", "2026-06-02"),
            ("FREQ=MONTHLY;BYMONTHDAY=1", "2026-06-02"),
            ("FREQ=YEARLY;BYMONTH=7;BYMONTHDAY=2", "2026-06-02"),
        ] {
            assert!(
                matches!(
                    graph_recurrence_from_rrule(rrule, start),
                    Err(RecurrenceRefusal::Malformed {
                        field: "recurrence.rrule",
                        ..
                    })
                ),
                "{rrule} from {start}"
            );
        }
        for (rrule, start) in [
            ("FREQ=WEEKLY;BYDAY=MO", "2026-06-01"),
            ("FREQ=WEEKLY", "2026-06-02"),
            ("FREQ=WEEKLY;INTERVAL=2;BYDAY=MO,TU", "2026-06-02"),
            ("FREQ=MONTHLY;BYDAY=1MO", "2026-06-01"),
        ] {
            assert!(
                graph_recurrence_from_rrule(rrule, start).is_ok(),
                "{rrule} from {start}"
            );
        }
        // An end before an off-pattern start is refused as the inverted
        // range, which is judged first.
        assert!(matches!(
            graph_recurrence_from_rrule("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260601", "2026-06-02"),
            Err(RecurrenceRefusal::Malformed { .. })
        ));
        // The month walk decides an off-pattern start on its own: February
        // 2028 precedes the start and is no occurrence, so COUNT=1 reaches
        // February 2029, which Graph would clamp, and a February 2027 start
        // reaches 2028 whole.
        assert!(check_absolute_series(date("2028-03-29"), 2, 12, 29, Some(1), None).is_err());
        assert!(check_absolute_series(date("2027-03-01"), 2, 12, 29, Some(1), None).is_ok());
    }

    /// A relative pattern indexes over the union of its weekdays across the
    /// whole month, and an absolute day a month lacks lands on its last day,
    /// as Graph places it. Ignoring the interval only adds dates.
    #[test]
    fn pattern_admission_follows_graph_placement() {
        let mut relative = pattern("relativeMonthly");
        relative.days_of_week = Some(vec!["monday".to_string(), "tuesday".to_string()]);
        relative.index = Some("second".to_string());
        // March 2026: Monday the 2nd, Tuesday the 3rd.
        assert_eq!(pattern_may_admit(&relative, date("2026-03-03")), Some(true));
        assert_eq!(
            pattern_may_admit(&relative, date("2026-03-09")),
            Some(false)
        );
        relative.index = Some("last".to_string());
        assert_eq!(pattern_may_admit(&relative, date("2026-03-31")), Some(true));
        assert_eq!(
            pattern_may_admit(&relative, date("2026-03-30")),
            Some(false)
        );

        let mut absolute = pattern("absoluteMonthly");
        absolute.day_of_month = Some(31);
        absolute.interval = Some(5);
        assert_eq!(pattern_may_admit(&absolute, date("2026-02-28")), Some(true));
        assert_eq!(
            pattern_may_admit(&absolute, date("2026-02-27")),
            Some(false)
        );

        let mut weekly = pattern("weekly");
        assert_eq!(pattern_may_admit(&weekly, date("2026-03-02")), None);
        weekly.days_of_week = Some(vec!["monday".to_string()]);
        assert!(range_provably_empty(
            &weekly,
            date("2026-03-03"),
            date("2026-03-08")
        ));
        assert!(!range_provably_empty(
            &weekly,
            date("2026-03-03"),
            date("2026-03-09")
        ));
        weekly.days_of_week = Some(vec!["funday".to_string()]);
        assert!(!range_provably_empty(
            &weekly,
            date("2026-03-03"),
            date("2026-03-08")
        ));
    }

    /// A UTC cutoff the occurrence on its date starts after ends the range
    /// the day before; one at or after it keeps the date.
    #[test]
    fn a_timed_until_ends_on_the_last_date_it_admits() {
        let oslo = resolve_time_zone("Europe/Oslo").expect("Oslo resolves");
        let daily = pattern("daily");
        let at_ten = anchor(oslo.clone(), "10:00");
        let end = |until| timed_until_end(until, &at_ten, &daily).expect("end date");
        assert_eq!(end(utc("2026-01-15T09:00:00")), date("2026-01-15"));
        assert_eq!(end(utc("2026-01-15T08:59:59")), date("2026-01-14"));
        assert_eq!(
            end(RRuleUntil::Floating("2026-01-15T09:59:59".parse().unwrap())),
            date("2026-01-14")
        );
        assert_eq!(
            end(RRuleUntil::Floating("2026-01-15T10:00:00".parse().unwrap())),
            date("2026-01-15")
        );
        assert_eq!(
            end(RRuleUntil::Date(date("2026-01-15"))),
            date("2026-01-15")
        );

        // A start clock nothing can read refuses only a cutoff it decides.
        let mut unknown = at_ten.clone();
        unknown.clocks.clear();
        assert!(timed_until_end(utc("2026-01-15T08:00:00"), &unknown, &daily).is_err());
        let mut mondays = pattern("weekly");
        mondays.days_of_week = Some(vec!["monday".to_string()]);
        // 2026-01-18 is a Sunday: no occurrence for the cutoff to cut.
        assert_eq!(
            timed_until_end(utc("2026-01-18T08:00:00"), &unknown, &mondays).ok(),
            Some(date("2026-01-18"))
        );

        // A UTC cutoff with no zone to read it in has no local date.
        let mut zoneless = at_ten;
        zoneless.zone = None;
        assert!(timed_until_end(utc("2026-01-15T12:00:00"), &zoneless, &daily).is_err());
    }

    /// Where the occurrence's position against the cutoff is not
    /// determinable, the end is refused rather than guessed.
    #[test]
    fn an_undeterminable_cutoff_is_refused() {
        let oslo = resolve_time_zone("Europe/Oslo").expect("Oslo resolves");
        let daily = pattern("daily");
        // 02:30 on 2026-10-25 happens at 00:30Z and again at 01:30Z.
        let fold = anchor(oslo.clone(), "02:30");
        let refusal = timed_until_end(utc("2026-10-25T01:00:00"), &fold, &daily);
        assert!(refusal.is_err());
        assert_eq!(
            timed_until_end(utc("2026-10-25T02:00:00"), &fold, &daily).ok(),
            Some(date("2026-10-25"))
        );
        // 02:30 on 2026-03-29 never happens.
        let gap = timed_until_end(utc("2026-03-29T12:00:00"), &fold, &daily);
        assert!(gap.is_err());

        // A zone falling back from 00:15 to 23:15 the day before: a cutoff
        // in the repeated 23:30 comes after that day's midnight occurrence
        // of the next date, so no date bound is exact.
        let rollback = TimeZone::posix("STD-1DST,M3.5.0/2,M10.5.0/0:15").expect("test POSIX zone");
        let midnight = anchor(rollback, "00:00");
        let refusal = timed_until_end(utc("2026-10-24T22:30:00"), &midnight, &daily);
        assert!(refusal.is_err());
    }
}
