//! Recurrence date keys: the one syntax and clock every provider puts
//! [`EventRecurrence::rdate`], [`EventRecurrence::exdate`] and
//! [`EventRecurrence::recurrence_id`] in, and the RFC 5545 duration arithmetic
//! a period and a VEVENT end share.
//!
//! # The key
//!
//! An occurrence is named by its original start as a wall clock on the
//! SERIES CLOCK, the clock of the series' start ([`SeriesClock::of_start`]):
//! its named zone when the start names one, the start's own numeric offset
//! when it is an explicit instant with no zone, floating otherwise. An
//! all-day occurrence is a bare date. [`OccurrenceKey`] carries it typed, and
//! spells it as the shared `EventTime` does (`2026-06-03`,
//! `2026-06-03T09:00:00`). A wall clock follows the series: an RRULE expands
//! on the start's wall clock, so a key on that clock keeps naming the same
//! slot when the series moves to another zone, where an instant would not.
//! JSCalendar keys overrides the same way (RFC 8984 s4.3.5), and the ruling
//! that settled this asked for exactly that shape.
//!
//! Each provider converts at its own edge: a line value in UTC or another
//! zone is taken to the instant it names and then to the series clock
//! ([`SeriesClock::key_of_instant`]); a value in the series' own zone keeps
//! its written wall clock without resolving the zone at all, so a zone only
//! the resource's VTIMEZONE defines still reads; a floating value is read as
//! a series-local wall clock; a date stays a date. A writer converts the other
//! way, from the clock the caller's start names to the clock the provider
//! writes the start in ([`SeriesClock::rekey`]). CalDAV and JMAP use UTC for
//! a zoneless explicit-offset start when there is no rule or the rule is
//! proven to expand alike there. When that proof fails, a named fixed-offset
//! zone preserves the caller's wall clock and key labels. CalDAV can define
//! a resource-local zone. JMAP requires a supported whole-hour zone.
//!
//! # What cannot be represented
//!
//! A value that cannot be put on the series clock is DROPPED and the
//! recurrence is marked [`EventRecurrence::incomplete`], never guessed:
//! a malformed member, a value type the property does not allow, a zone the
//! provider cannot resolve, and an instant whose wall clock does not name it
//! back (the second pass of a fall-back hour: RFC 5545 s3.3.5 resolves a
//! repeated wall clock to the first pass). Two distinct date-time keys of one
//! series that name the same instant (a written spring-forward gap time and
//! the time after the gap) also mark it incomplete ([`aliased_keys`]), since a
//! consumer matching keys would keep an occurrence the source excludes. A
//! provider that replaces a whole recurrence from its projection must refuse
//! to do so over a read that dropped anything: the replacement would delete
//! the dropped exclusion, and an Outlook-style user who only changed the
//! repeat rule would see the meeting they cancelled come back.
//!
//! [`EventRecurrence`]: super::EventRecurrence
//! [`EventRecurrence::rdate`]: super::EventRecurrence::rdate
//! [`EventRecurrence::exdate`]: super::EventRecurrence::exdate
//! [`EventRecurrence::recurrence_id`]: super::EventRecurrence::recurrence_id
//! [`EventRecurrence::incomplete`]: super::EventRecurrence::incomplete

use std::fmt;

use jiff::civil::{Date, DateTime, Time};
use jiff::tz::{Offset, TimeZone};
use jiff::{SignedDuration, Span, Timestamp};

use super::{EventTime, EventTimeKind};

/// One occurrence of a series, by its original start on the series clock
/// (see the module doc).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum OccurrenceKey {
    /// An all-day occurrence.
    Date(Date),
    /// A timed occurrence's wall clock on the series clock.
    DateTime(DateTime),
}

impl fmt::Display for OccurrenceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Date(date) => date.fmt(f),
            Self::DateTime(datetime) => datetime.fmt(f),
        }
    }
}

/// A key spelled as [`OccurrenceKey`]'s `Display` writes it: `YYYY-MM-DD` or
/// `YYYY-MM-DDTHH:MM:SS` (fractional seconds allowed), nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("expected a date (YYYY-MM-DD) or a local date-time (YYYY-MM-DDTHH:MM:SS)")]
pub struct OccurrenceKeyError;

impl std::str::FromStr for OccurrenceKey {
    type Err = OccurrenceKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let well_formed = value.is_ascii()
            && value.get(4..5) == Some("-")
            && value.get(7..8) == Some("-")
            && (value.len() == 10
                || (value.get(10..11) == Some("T")
                    && value.get(13..14) == Some(":")
                    && value.get(16..17) == Some(":")
                    && value.len() >= 19));
        if !well_formed {
            return Err(OccurrenceKeyError);
        }
        if value.len() == 10 {
            return value
                .parse()
                .map(Self::Date)
                .map_err(|_| OccurrenceKeyError);
        }
        value
            .parse()
            .map(Self::DateTime)
            .map_err(|_| OccurrenceKeyError)
    }
}

/// One member of [`EventRecurrence::rdate`]: an added occurrence, or an
/// RFC 5545 period (an added occurrence with its own length).
///
/// [`EventRecurrence::rdate`]: super::EventRecurrence::rdate
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecurrenceDate {
    Occurrence(OccurrenceKey),
    Period(Period),
}

impl From<OccurrenceKey> for RecurrenceDate {
    fn from(key: OccurrenceKey) -> Self {
        Self::Occurrence(key)
    }
}

impl fmt::Display for RecurrenceDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Occurrence(key) => key.fmt(f),
            Self::Period(period) => period.fmt(f),
        }
    }
}

/// An RDATE period: a start on the series clock and an end that runs
/// forwards from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Period {
    pub start: DateTime,
    pub end: PeriodEnd,
}

impl fmt::Display for Period {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.start, self.end)
    }
}

/// A period's end: a wall clock on the series clock, or a duration from the
/// start (a nominal day part runs on the series' wall clock, RFC 5545
/// s3.3.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeriodEnd {
    At(DateTime),
    Duration(RfcDuration),
}

impl fmt::Display for PeriodEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::At(end) => end.fmt(f),
            Self::Duration(duration) => duration.fmt(f),
        }
    }
}

/// The clock a series' keys are on (see the module doc).
///
/// `name` is the zone the series' start names, as the provider spells it;
/// `zone` the rules the provider resolved for it, when it could. A zoneless
/// explicit-offset start has a fixed-offset `zone` and no name; a floating or
/// zoneless all-day start has neither.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesClock {
    name: Option<String>,
    zone: Option<TimeZone>,
}

impl SeriesClock {
    /// A floating clock: keys are wall clocks read in the viewer's zone.
    #[must_use]
    pub fn floating() -> Self {
        Self {
            name: None,
            zone: None,
        }
    }

    /// The clock of a named zone, with the rules the provider resolved for
    /// that name (`None` when it could not).
    #[must_use]
    pub fn named(name: impl Into<String>, zone: Option<TimeZone>) -> Self {
        Self {
            name: Some(name.into()),
            zone,
        }
    }

    /// A fixed-offset clock with no zone name. `Offset::UTC` is the UTC clock.
    #[must_use]
    pub fn fixed(offset: Offset) -> Self {
        Self {
            name: None,
            zone: Some(TimeZone::fixed(offset)),
        }
    }

    /// The clock of a series whose start is `start`. The named zone governs
    /// when there is one (`09:00+01:00` annotated `Europe/Oslo` is on the Oslo
    /// clock); `resolve` is the provider's lookup for that name. A zoneless
    /// explicit instant is on its own numeric offset's clock. Anything else
    /// (floating, a zoneless date, an unusable value) is floating.
    pub fn of_start(start: &EventTime, resolve: impl FnOnce(&str) -> Option<TimeZone>) -> Self {
        if let Some(name) = start.timezone().filter(|name| !name.is_empty()) {
            let zone = resolve(name);
            return Self::named(name, zone);
        }
        if let (EventTimeKind::Offset(at), Some(local)) = (start.kind(), start.local_datetime()) {
            let offset = Offset::UTC
                .to_timestamp(local)
                .ok()
                .map(|wall| wall.duration_since(at).as_secs())
                .and_then(|seconds| i32::try_from(seconds).ok())
                .and_then(|seconds| Offset::from_seconds(seconds).ok());
            if let Some(offset) = offset {
                return Self::fixed(offset);
            }
        }
        Self::floating()
    }

    /// The zone name, when the start named one.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The resolved rules, when there are any.
    #[must_use]
    pub fn zone(&self) -> Option<&TimeZone> {
        self.zone.as_ref()
    }

    /// Whether this is the UTC clock with no zone name: the clock a writer
    /// spells with a `Z` suffix.
    #[must_use]
    pub fn is_unnamed_utc(&self) -> bool {
        self.name.is_none()
            && self
                .zone
                .as_ref()
                .is_some_and(|zone| zone.to_fixed_offset().ok() == Some(Offset::UTC))
    }

    /// Whether keys on `self` and on `other` are the same wall clocks with no
    /// conversion: the same zone name, both floating, or the same fixed
    /// offset.
    #[must_use]
    pub fn same_clock(&self, other: &Self) -> bool {
        match (&self.name, &other.name) {
            (Some(left), Some(right)) => left == right,
            (None, None) => match (&self.zone, &other.zone) {
                (None, None) => true,
                (Some(left), Some(right)) => {
                    left.to_fixed_offset().ok().is_some()
                        && left.to_fixed_offset().ok() == right.to_fixed_offset().ok()
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// The instant a wall clock on this clock names, compatibly resolved (a
    /// fold takes the earlier pass, a gap the pre-transition offset).
    #[must_use]
    pub fn instant_of(&self, wall: DateTime) -> Option<Timestamp> {
        resolve(self.zone.as_ref()?, wall)
    }

    /// The wall clock on this clock that names `at`, only when it names it
    /// back: the second pass of a fall-back hour has no key of its own.
    #[must_use]
    pub fn key_of_instant(&self, at: Timestamp) -> Option<DateTime> {
        let zone = self.zone.as_ref()?;
        let wall = zone.to_datetime(at);
        (resolve(zone, wall) == Some(at)).then_some(wall)
    }

    /// `key`, a key on this clock, as the key on `to` naming the same
    /// occurrence. Dates do not move. `None` when the clocks differ and either
    /// cannot resolve, or the instant has no key of its own on `to`.
    #[must_use]
    pub fn rekey(&self, key: OccurrenceKey, to: &Self) -> Option<OccurrenceKey> {
        match key {
            OccurrenceKey::Date(_) => Some(key),
            OccurrenceKey::DateTime(_) if self.same_clock(to) => Some(key),
            OccurrenceKey::DateTime(wall) => to
                .key_of_instant(self.instant_of(wall)?)
                .map(OccurrenceKey::DateTime),
        }
    }

    fn rekey_wall(&self, wall: DateTime, to: &Self) -> Option<DateTime> {
        match self.rekey(OccurrenceKey::DateTime(wall), to)? {
            OccurrenceKey::DateTime(wall) => Some(wall),
            OccurrenceKey::Date(_) => None,
        }
    }
}

/// Whether `rule`, written beside `start` on the `wire` clock, is proven to
/// generate the occurrences it names on `keys`, the clock the caller's start
/// names (see [`RecurrenceRule::expands_alike_after_shift`]). Writers use
/// this to decide whether a zoneless explicit-offset start can use UTC with
/// the rule. Where the proof fails, a named fixed-offset zone can preserve
/// the wall clock the rule and keys use.
///
/// `false` whenever the shift cannot be shown constant: a clock without fixed
/// offset rules, or a start with no instant.
///
/// [`RecurrenceRule::expands_alike_after_shift`]: super::RecurrenceRule::expands_alike_after_shift
#[must_use]
pub fn rule_survives_rekey(
    rule: &super::RecurrenceRule,
    start: &EventTime,
    keys: &SeriesClock,
    wire: &SeriesClock,
) -> bool {
    if keys.same_clock(wire) {
        return true;
    }
    // A fixed offset, or a named zone with no transition ever (`Etc/UTC`
    // from the tz database is not a `TimeZone::fixed`).
    let fixed = |clock: &SeriesClock| {
        clock.zone().is_some_and(|zone| {
            zone.to_fixed_offset().is_ok() || zone.following(Timestamp::MIN).next().is_none()
        })
    };
    let Some(at) = start.instant() else {
        return false;
    };
    if !fixed(keys) || !fixed(wire) {
        return false;
    }
    let (Some(spelled), Some(written)) = (keys.key_of_instant(at), wire.key_of_instant(at)) else {
        return false;
    };
    rule.expands_alike_after_shift(spelled, written)
}

/// The IANA name for a whole-hour fixed offset, verified against the tz database.
#[must_use]
pub fn fixed_offset_iana_name(offset: Offset) -> Option<String> {
    let seconds = offset.seconds();
    let hours = seconds / 3600;
    if seconds % 3600 != 0 || !(-12..=14).contains(&hours) {
        return None;
    }
    let name = if hours == 0 {
        "Etc/GMT".to_string()
    } else {
        format!("Etc/GMT{:+}", -hours)
    };
    let zone = TimeZone::get(&name).ok()?;
    (zone.following(Timestamp::MIN).next().is_none() && zone.to_offset(Timestamp::MIN) == offset)
        .then_some(name)
}

/// Whether two distinct date-time keys among `keys` name the same instant on
/// `clock` (a written spring-forward gap time and the time after the gap).
/// A recurrence holding such a pair is incomplete: a consumer matching keys
/// would keep an occurrence the source excludes, or show one occurrence
/// twice. Without resolvable rules nothing can alias.
pub fn aliased_keys<'a>(
    clock: &SeriesClock,
    keys: impl IntoIterator<Item = &'a OccurrenceKey>,
) -> bool {
    let mut seen = std::collections::HashMap::new();
    for key in keys {
        let OccurrenceKey::DateTime(wall) = key else {
            continue;
        };
        let Some(at) = clock.instant_of(*wall) else {
            return false;
        };
        if seen.insert(at, *wall).is_some_and(|other| other != *wall) {
            return true;
        }
    }
    false
}

/// The keys of every member of an `rdate` list: an occurrence's key and a
/// period's start.
pub fn rdate_keys(rdate: &[RecurrenceDate]) -> impl Iterator<Item = OccurrenceKey> + '_ {
    rdate.iter().map(|date| match date {
        RecurrenceDate::Occurrence(key) => *key,
        RecurrenceDate::Period(period) => OccurrenceKey::DateTime(period.start),
    })
}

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

/// The basis an iCalendar line states for its values: the `TZID` it names
/// (the provider's spelling, compared with the series clock's name, and the
/// rules the provider resolved for it), or none.
#[derive(Clone, Copy, Debug)]
pub struct LineZone<'a> {
    pub name: &'a str,
    pub zone: Option<&'a TimeZone>,
}

/// One member of an iCalendar RDATE / EXDATE / RECURRENCE-ID value list, put
/// on `series` (see the module doc), or `None` when it must be dropped. An
/// empty member is a drop.
#[must_use]
pub fn read_value(
    property: DateProperty,
    value_type: DateValueType,
    tzid: Option<LineZone<'_>>,
    series: &SeriesClock,
    value: &str,
) -> Option<RecurrenceDate> {
    if let Some((start, end)) = value.split_once('/') {
        // A period is RDATE only, declared or not.
        let allowed = property == DateProperty::Rdate
            && matches!(value_type, DateValueType::Period | DateValueType::Inferred);
        return allowed
            .then(|| read_period(start, end, tzid, series))?
            .map(RecurrenceDate::Period);
    }
    if value_type == DateValueType::Period {
        return None;
    }
    if is_date(value) {
        if !matches!(value_type, DateValueType::Date | DateValueType::Inferred) {
            return None;
        }
        return Some(OccurrenceKey::Date(parse_date(value)?).into());
    }
    if !matches!(
        value_type,
        DateValueType::DateTime | DateValueType::Inferred
    ) {
        return None;
    }
    read_wall(value, tzid, series).map(|wall| OccurrenceKey::DateTime(wall).into())
}

/// One date-time on the series clock.
fn read_wall(value: &str, tzid: Option<LineZone<'_>>, series: &SeriesClock) -> Option<DateTime> {
    let (civil, utc) = parse_date_time(value)?;
    if utc {
        return series.key_of_instant(Offset::UTC.to_timestamp(civil).ok()?);
    }
    match tzid {
        // The series' own zone: the written slot, unresolved.
        Some(line) if series.name() == Some(line.name) => Some(civil),
        Some(line) => series.key_of_instant(resolve(line.zone?, civil)?),
        // Floating: a series-local wall clock.
        None => Some(civil),
    }
}

/// The clock a line's own values are on, for period arithmetic.
fn line_clock(tzid: Option<LineZone<'_>>, utc: bool) -> SeriesClock {
    match tzid {
        _ if utc => SeriesClock::fixed(Offset::UTC),
        Some(line) => SeriesClock::named(line.name, line.zone.cloned()),
        None => SeriesClock::floating(),
    }
}

fn read_period(
    start: &str,
    end: &str,
    tzid: Option<LineZone<'_>>,
    series: &SeriesClock,
) -> Option<Period> {
    let start_wall = read_wall(start, tzid, series)?;
    let (start_civil, start_utc) = parse_date_time(start)?;
    let source = line_clock(tzid, start_utc);
    let end = if end.starts_with(['P', 'p', '+', '-']) {
        let duration = RfcDuration::parse(end)?;
        if duration.negative || duration.is_zero() {
            return None;
        }
        if duration.days == 0 || source.same_clock(series) || source.zone().is_none() {
            // Exact time is the same everywhere, and on the series' own clock
            // (or a floating one) a nominal day means what it says.
            PeriodEnd::Duration(duration)
        } else {
            // A nominal day runs on the line's clock: evaluate it there and
            // carry the end as the wall clock it lands on.
            let start_at = source.instant_of(start_civil)?;
            let end_at = zoned_end(source.zone()?, start_at, &duration)?;
            PeriodEnd::At(series.key_of_instant(end_at)?)
        }
    } else {
        PeriodEnd::At(read_wall(end, tzid, series)?)
    };
    let period = Period {
        start: start_wall,
        end,
    };
    period_runs_forwards(&period, series).then_some(period)
}

fn period_runs_forwards(period: &Period, clock: &SeriesClock) -> bool {
    match period.end {
        // The fields are public, so each component's sign is checked too.
        PeriodEnd::Duration(duration) => {
            !duration.negative
                && duration.days >= 0
                && !duration.exact.is_negative()
                && !duration.is_zero()
        }
        PeriodEnd::At(end) => match (clock.instant_of(period.start), clock.instant_of(end)) {
            (Some(start), Some(end)) => end > start,
            _ => end > period.start,
        },
    }
}

/// Why a writer refused a stored value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DateWriteRefusal {
    /// A period supplied for EXDATE, which only accepts occurrence keys.
    ExdatePeriod,
    /// A period that does not run forwards.
    BackwardsPeriod,
    /// The key is on a clock the written start's clock cannot be converted
    /// to or from (an unresolvable zone, or the second pass of a fall-back
    /// hour that has no wall clock of its own on the written clock).
    Unconvertible,
    /// A key with a fractional second: iCalendar date-times are whole
    /// seconds, and truncating could merge two keys or empty a period.
    FractionalSecond,
    /// The zone name holds a character no `TZID` parameter can carry (a
    /// double quote or a control character).
    UnwritableZone,
}

impl DateWriteRefusal {
    /// A short reason, phrased to follow the field name.
    #[must_use]
    pub fn reason(self) -> &'static str {
        match self {
            Self::ExdatePeriod => "is a period, which EXDATE cannot carry",
            Self::BackwardsPeriod => "is a period that does not run forwards",
            Self::Unconvertible => "cannot be converted to the clock the event start is written in",
            Self::FractionalSecond => "has a fractional second, which iCalendar cannot carry",
            Self::UnwritableZone => "is on a zone whose name no TZID parameter can carry",
        }
    }
}

/// How a writer spells keys: the clock the provider writes the start in. A
/// named clock is written with `TZID=`, the unnamed UTC clock with `Z`, a
/// floating one bare. Any other unnamed fixed offset is written as UTC.
fn spelled_clock(wire: &SeriesClock) -> SeriesClock {
    if wire.name().is_none() && wire.zone().is_some() {
        SeriesClock::fixed(Offset::UTC)
    } else {
        wire.clone()
    }
}

/// The content line for one key under `name` (`RECURRENCE-ID`, or a
/// one-value `RDATE` / `EXDATE`), converted from `keys` (the clock the
/// caller's start names) to `wire` (the clock the start is written in).
pub fn write_key(
    name: &str,
    key: OccurrenceKey,
    keys: &SeriesClock,
    wire: &SeriesClock,
) -> Result<String, DateWriteRefusal> {
    let wire = spelled_clock(wire);
    match keys
        .rekey(key, &wire)
        .ok_or(DateWriteRefusal::Unconvertible)?
    {
        OccurrenceKey::Date(date) => Ok(format!("{name};VALUE=DATE:{}", ical_date(date))),
        OccurrenceKey::DateTime(wall) => Ok(format!(
            "{name}{}:{}",
            tzid_param(&wire)?,
            ical_wall(wall, &wire)?
        )),
    }
}

/// The content lines for an `rdate` or `exdate` list, one value per line,
/// converted as [`write_key`] does. Only RDATE accepts periods. A period's
/// nominal duration is carried as written on the same clock, and as the end
/// it lands on otherwise.
pub fn write_lines(
    property: DateProperty,
    values: &[RecurrenceDate],
    keys: &SeriesClock,
    wire: &SeriesClock,
) -> Result<Vec<String>, DateWriteRefusal> {
    let name = property.name();
    let spelled = spelled_clock(wire);
    values
        .iter()
        .map(|value| match value {
            RecurrenceDate::Occurrence(key) => write_key(name, *key, keys, wire),
            // Reject a value that a reader would discard and leave the
            // excluded meeting visible after sync.
            RecurrenceDate::Period(_) if property == DateProperty::Exdate => {
                Err(DateWriteRefusal::ExdatePeriod)
            }
            RecurrenceDate::Period(period) => {
                if !period_runs_forwards(period, keys) {
                    return Err(DateWriteRefusal::BackwardsPeriod);
                }
                // `RfcDuration`'s fields are public, so a caller can build an
                // exact part no RFC 5545 duration spells; its `Display` would
                // truncate it (500 ms becomes `PT0S`).
                if let PeriodEnd::Duration(duration) = period.end
                    && duration.exact.subsec_nanos() != 0
                {
                    return Err(DateWriteRefusal::FractionalSecond);
                }
                let start = keys
                    .rekey_wall(period.start, &spelled)
                    .ok_or(DateWriteRefusal::Unconvertible)?;
                let end = match period.end {
                    PeriodEnd::Duration(duration)
                        if duration.days == 0 || keys.same_clock(&spelled) =>
                    {
                        duration.to_string()
                    }
                    PeriodEnd::Duration(duration) => {
                        let start_at = keys
                            .instant_of(period.start)
                            .ok_or(DateWriteRefusal::Unconvertible)?;
                        let end_at = keys
                            .zone()
                            .and_then(|zone| zoned_end(zone, start_at, &duration))
                            .ok_or(DateWriteRefusal::Unconvertible)?;
                        ical_wall(
                            spelled
                                .key_of_instant(end_at)
                                .ok_or(DateWriteRefusal::Unconvertible)?,
                            &spelled,
                        )?
                    }
                    PeriodEnd::At(end) => ical_wall(
                        keys.rekey_wall(end, &spelled)
                            .ok_or(DateWriteRefusal::Unconvertible)?,
                        &spelled,
                    )?,
                };
                Ok(format!(
                    "{name};VALUE=PERIOD{}:{}/{end}",
                    tzid_param(&spelled)?,
                    ical_wall(start, &spelled)?
                ))
            }
        })
        .collect()
}

/// `;TZID=zone` for a named clock, nothing otherwise, encoded as the
/// `DTSTART` writers encode a parameter so the date lines name the same zone
/// on reread: RFC 6868 caret escapes (`^` as `^^`, `"` as `^'`, a newline as
/// `^n`), then double quotes around a value holding `:`, `;` or `,` (RFC 5545
/// s3.2). Any other control character cannot be carried at all.
fn tzid_param(clock: &SeriesClock) -> Result<String, DateWriteRefusal> {
    let Some(zone) = clock.name() else {
        return Ok(String::new());
    };
    // The same encoding bifrost-dav-core's `param_value` applies to DTSTART.
    let mut encoded = String::with_capacity(zone.len());
    let mut chars = zone.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '^' => encoded.push_str("^^"),
            '"' => encoded.push_str("^'"),
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                encoded.push_str("^n");
            }
            '\n' => encoded.push_str("^n"),
            '\t' => encoded.push(ch),
            ch if ch.is_ascii_control() => return Err(DateWriteRefusal::UnwritableZone),
            ch => encoded.push(ch),
        }
    }
    Ok(if encoded.contains([':', ';', ',']) {
        format!(";TZID=\"{encoded}\"")
    } else {
        format!(";TZID={encoded}")
    })
}

fn ical_wall(wall: DateTime, clock: &SeriesClock) -> Result<String, DateWriteRefusal> {
    if wall.subsec_nanosecond() != 0 {
        return Err(DateWriteRefusal::FractionalSecond);
    }
    let text = wall.strftime("%Y%m%dT%H%M%S").to_string();
    Ok(if clock.is_unnamed_utc() {
        format!("{text}Z")
    } else {
        text
    })
}

fn ical_date(date: Date) -> String {
    date.strftime("%Y%m%d").to_string()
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
    /// wants `PT1H0M1S`). The `Display` form is canonical RFC 5545 (weeks as
    /// days, every time unit spelled). Fractions, years and months are
    /// refused: they are not iCalendar, and a reader that accepted them would
    /// store a value another client cannot read.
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

impl fmt::Display for RfcDuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.negative {
            f.write_str("-")?;
        }
        f.write_str("P")?;
        // The fields are public: an exact part is spelled even when `has_time`
        // says none was written, so `Display` never drops a length.
        let has_time = self.has_time || !self.exact.is_zero();
        if self.days != 0 || !has_time {
            write!(f, "{}D", self.days)?;
        }
        if has_time {
            // RFC 5545 spells the units from the first non-zero one to the
            // last without skipping any between (`PT1H0M1S`, not `PT1H1S`).
            let seconds = self.exact.as_secs();
            let parts = [
                (seconds / 3600, 'H'),
                ((seconds % 3600) / 60, 'M'),
                (seconds % 60, 'S'),
            ];
            f.write_str("T")?;
            let first = parts.iter().position(|(amount, _)| *amount != 0);
            let last = parts.iter().rposition(|(amount, _)| *amount != 0);
            match (first, last) {
                (Some(first), Some(last)) => {
                    for (amount, unit) in &parts[first..=last] {
                        write!(f, "{amount}{unit}")?;
                    }
                }
                _ => f.write_str("0S")?,
            }
        }
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    fn duration(text: &str) -> Option<(bool, i64, i64, bool)> {
        RfcDuration::parse(text).map(|d| (d.negative, d.days, d.exact.as_secs(), d.has_time))
    }

    fn oslo() -> SeriesClock {
        SeriesClock::named("Europe/Oslo", TimeZone::get("Europe/Oslo").ok())
    }

    fn key(text: &str) -> OccurrenceKey {
        text.parse().unwrap()
    }

    fn read(series: &SeriesClock, tzid: Option<&str>, value: &str) -> Option<String> {
        let zone = tzid.and_then(|name| TimeZone::get(name).ok());
        let line = tzid.map(|name| LineZone {
            name,
            zone: zone.as_ref(),
        });
        read_value(
            DateProperty::Rdate,
            DateValueType::Inferred,
            line,
            series,
            value,
        )
        .map(|value| value.to_string())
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
        for (text, canonical) in [("P1W2D", "P9D"), ("PT1H1S", "PT1H0M1S"), ("-P1D", "-P1D")] {
            assert_eq!(RfcDuration::parse(text).unwrap().to_string(), canonical);
        }
        let built = RfcDuration {
            negative: false,
            days: 0,
            exact: SignedDuration::from_secs(1),
            has_time: false,
        };
        assert_eq!(built.to_string(), "PT1S");
    }

    #[test]
    fn keys_spell_like_event_times_and_parse_strictly() {
        assert_eq!(key("2026-06-03").to_string(), "2026-06-03");
        assert_eq!(
            key("2026-06-03T09:00:00").to_string(),
            "2026-06-03T09:00:00"
        );
        for bad in [
            "20260603",
            "20260603T090000",
            "2026-06-03T09:00:00Z",
            "2026-06-03T09:00",
            "2026-06-03 09:00:00",
            "2026-02-30",
            "",
        ] {
            assert!(bad.parse::<OccurrenceKey>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_rule_written_on_a_shifted_clock_is_checked_on_both_walls() {
        let start = EventTime::from_observed("2026-06-01T00:30:00+01:00", None);
        let keys = SeriesClock::of_start(&start, |_| None);
        let rule = |text: &str| text.parse::<super::super::RecurrenceRule>().unwrap();
        for wire in [
            SeriesClock::fixed(Offset::UTC),
            SeriesClock::named("Etc/UTC", TimeZone::get("Etc/UTC").ok()),
        ] {
            assert!(!rule_survives_rekey(
                &rule("FREQ=WEEKLY;BYDAY=MO"),
                &start,
                &keys,
                &wire
            ));
            assert!(rule_survives_rekey(
                &rule("FREQ=WEEKLY"),
                &start,
                &keys,
                &wire
            ));
        }
        // The same clock needs no proof; a clock with transitions has none.
        assert!(rule_survives_rekey(
            &rule("FREQ=WEEKLY;BYDAY=MO"),
            &start,
            &keys,
            &keys
        ));
        assert!(!rule_survives_rekey(
            &rule("FREQ=WEEKLY"),
            &start,
            &keys,
            &oslo()
        ));
    }

    #[test]
    fn line_values_land_on_the_series_clock() {
        let series = oslo();
        // Winter and summer offsets differ; each UTC value converts on its date.
        assert_eq!(
            read(&series, None, "20260301T080000Z").as_deref(),
            Some("2026-03-01T09:00:00")
        );
        assert_eq!(
            read(&series, None, "20260701T070000Z").as_deref(),
            Some("2026-07-01T09:00:00")
        );
        // Another zone goes through its instant.
        assert_eq!(
            read(&series, Some("America/New_York"), "20260701T030000").as_deref(),
            Some("2026-07-01T09:00:00")
        );
        // The series' own zone keeps the written slot, even in a gap.
        assert_eq!(
            read(&series, Some("Europe/Oslo"), "20260329T023000").as_deref(),
            Some("2026-03-29T02:30:00")
        );
        // An unresolvable zone named by the series still copies; a different
        // one cannot.
        let custom = SeriesClock::named("Office", None);
        assert_eq!(
            read(&custom, Some("Office"), "20260301T090000").as_deref(),
            Some("2026-03-01T09:00:00")
        );
        assert_eq!(read(&custom, None, "20260301T080000Z"), None);
        // Floating is series-local; a date stays a date.
        assert_eq!(
            read(&series, None, "20260301T090000").as_deref(),
            Some("2026-03-01T09:00:00")
        );
        assert_eq!(
            read(&series, None, "20260301").as_deref(),
            Some("2026-03-01")
        );
        // The second pass of the Oslo fall-back hour has no key of its own.
        assert_eq!(read(&series, None, "20261025T013000Z"), None);
        assert_eq!(
            read(&series, None, "20261025T003000Z").as_deref(),
            Some("2026-10-25T02:30:00")
        );
    }

    #[test]
    fn gap_aliases_are_detected_across_a_set() {
        let series = oslo();
        let keys = [key("2026-03-29T02:30:00"), key("2026-03-29T03:30:00")];
        assert!(aliased_keys(&series, &keys));
        assert!(!aliased_keys(&series, &keys[..1]));
        assert!(!aliased_keys(&SeriesClock::floating(), &keys));
    }

    #[test]
    fn periods_keep_their_length_on_the_series_clock() {
        let series = oslo();
        // Noon Saturday to noon Sunday across the Oslo spring change: on the
        // series' own clock the nominal day is kept as written.
        assert_eq!(
            read(&series, Some("Europe/Oslo"), "20260328T120000/P1D").as_deref(),
            Some("2026-03-28T12:00:00/P1D")
        );
        // A UTC nominal day is 24 hours, which on the Oslo clock ends at 13:00.
        assert_eq!(
            read(&series, None, "20260328T110000Z/P1D").as_deref(),
            Some("2026-03-28T12:00:00/2026-03-29T13:00:00")
        );
        assert_eq!(
            read(&series, None, "20260328T110000Z/PT1H").as_deref(),
            Some("2026-03-28T12:00:00/PT1H")
        );
        for bad in [
            "20260501T100000Z/20260501T090000Z",
            "20260501T090000Z/PT0S",
            "20260501T090000Z/-PT1H",
            "20260501T090000Z/PT1.5H",
        ] {
            assert_eq!(read(&series, None, bad), None, "{bad}");
        }
        assert_eq!(
            read_value(
                DateProperty::Exdate,
                DateValueType::Inferred,
                None,
                &series,
                "20260501T090000Z/PT1H"
            ),
            None
        );
    }

    #[test]
    fn leap_second_clamps_and_past_sixty_drops() {
        let utc = SeriesClock::fixed(Offset::UTC);
        assert_eq!(
            read(&utc, None, "20261231T235960Z").as_deref(),
            Some("2026-12-31T23:59:59")
        );
        assert_eq!(read(&utc, None, "20261231T235961Z"), None);
        assert_eq!(read(&utc, None, "20261231T235999"), None);
    }

    #[test]
    fn writers_spell_the_written_clock_and_rekey_a_zoneless_offset() {
        let oslo = oslo();
        let values = [
            RecurrenceDate::from(key("2026-04-06")),
            key("2026-04-20T09:00:00").into(),
            RecurrenceDate::Period(Period {
                start: "2026-05-01T09:00:00".parse().unwrap(),
                end: PeriodEnd::Duration(RfcDuration::parse("PT1H").unwrap()),
            }),
        ];
        assert_eq!(
            write_lines(DateProperty::Rdate, &values, &oslo, &oslo),
            Ok(vec![
                "RDATE;VALUE=DATE:20260406".to_owned(),
                "RDATE;TZID=Europe/Oslo:20260420T090000".to_owned(),
                "RDATE;VALUE=PERIOD;TZID=Europe/Oslo:20260501T090000/PT1H".to_owned(),
            ])
        );
        // Writing an unnamed fixed clock as UTC moves its key labels.
        let plus_one = SeriesClock::fixed(Offset::constant(1));
        assert_eq!(
            write_key("EXDATE", key("2026-04-20T09:00:00"), &plus_one, &plus_one),
            Ok("EXDATE:20260420T080000Z".to_owned())
        );
        assert_eq!(
            write_key(
                "RECURRENCE-ID",
                key("2026-04-20T09:00:00"),
                &SeriesClock::floating(),
                &SeriesClock::floating()
            ),
            Ok("RECURRENCE-ID:20260420T090000".to_owned())
        );
        assert_eq!(
            write_key(
                "EXDATE",
                key("2026-04-20T09:00:00"),
                &SeriesClock::floating(),
                &oslo
            ),
            Err(DateWriteRefusal::Unconvertible)
        );
        // Whole seconds only, and a TZID quoted where DTSTART's would be.
        assert_eq!(
            write_key("EXDATE", key("2026-04-20T09:00:00.5"), &oslo, &oslo),
            Err(DateWriteRefusal::FractionalSecond)
        );
        let custom = SeriesClock::named("Office: HQ", None);
        assert_eq!(
            write_key("EXDATE", key("2026-04-20T09:00:00"), &custom, &custom),
            Ok("EXDATE;TZID=\"Office: HQ\":20260420T090000".to_owned())
        );
        let caret = SeriesClock::named("Office^n\"HQ\"", None);
        assert_eq!(
            write_key("EXDATE", key("2026-04-20T09:00:00"), &caret, &caret),
            Ok("EXDATE;TZID=Office^^n^'HQ^':20260420T090000".to_owned())
        );
        let control = SeriesClock::named("Bad\u{7}Zone", None);
        assert_eq!(
            write_key("EXDATE", key("2026-04-20T09:00:00"), &control, &control),
            Err(DateWriteRefusal::UnwritableZone)
        );
        let half_second = [RecurrenceDate::Period(Period {
            start: "2026-05-01T09:00:00".parse().unwrap(),
            end: PeriodEnd::Duration(RfcDuration {
                negative: false,
                days: 0,
                exact: SignedDuration::from_millis(500),
                has_time: true,
            }),
        })];
        assert_eq!(
            write_lines(DateProperty::Rdate, &half_second, &oslo, &oslo),
            Err(DateWriteRefusal::FractionalSecond)
        );
        let signed_inside = [RecurrenceDate::Period(Period {
            start: "2026-05-01T09:00:00".parse().unwrap(),
            end: PeriodEnd::Duration(RfcDuration {
                negative: false,
                days: 0,
                exact: SignedDuration::from_secs(-1),
                has_time: true,
            }),
        })];
        assert_eq!(
            write_lines(DateProperty::Rdate, &signed_inside, &oslo, &oslo),
            Err(DateWriteRefusal::BackwardsPeriod)
        );
        let backwards = [RecurrenceDate::Period(Period {
            start: "2026-05-01T09:00:00".parse().unwrap(),
            end: PeriodEnd::At("2026-05-01T08:00:00".parse().unwrap()),
        })];
        assert_eq!(
            write_lines(DateProperty::Rdate, &backwards, &oslo, &oslo),
            Err(DateWriteRefusal::BackwardsPeriod)
        );
    }

    #[test]
    fn write_lines_refuses_exdate_period() {
        let clock = SeriesClock::floating();
        let values = [
            key("2026-04-20T09:00:00").into(),
            RecurrenceDate::Period(Period {
                start: "2026-05-01T09:00:00".parse().unwrap(),
                end: PeriodEnd::Duration(RfcDuration::parse("PT1H").unwrap()),
            }),
        ];
        assert_eq!(
            write_lines(DateProperty::Exdate, &values, &clock, &clock),
            Err(DateWriteRefusal::ExdatePeriod)
        );
    }

    #[test]
    fn series_clock_follows_the_named_zone_then_the_offset() {
        let named =
            EventTime::from_observed("2026-06-02T09:00:00+01:00", Some("Europe/Oslo".into()));
        assert_eq!(
            SeriesClock::of_start(&named, |name| TimeZone::get(name).ok()),
            oslo()
        );
        let offset = EventTime::from_observed("2026-06-02T09:00:00+01:00", None);
        assert_eq!(
            SeriesClock::of_start(&offset, |_| None),
            SeriesClock::fixed(Offset::constant(1))
        );
        let utc = EventTime::from_observed("2026-06-02T09:00:00Z", None);
        assert!(SeriesClock::of_start(&utc, |_| None).is_unnamed_utc());
        let floating = EventTime::from_observed("2026-06-02T09:00:00", None);
        assert_eq!(
            SeriesClock::of_start(&floating, |_| None),
            SeriesClock::floating()
        );
    }
}
