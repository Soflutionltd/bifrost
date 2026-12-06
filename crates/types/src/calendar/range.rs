//! The viewer's side of a calendar range read.
//!
//! A range is a question a person asks of their own clock: "what is on June
//! 2", "what is on this afternoon". A floating 23:30 meeting, an all-day
//! birthday and a bare-date bound all mean something only on some clock, and
//! the clock is the viewer's, as Outlook shows it. [`ViewerZone`] names that
//! clock and [`RangeWindow`] is the one place that turns a range's bounds into
//! what every provider then puts on its wire and checks its rows against:
//!
//! - the timed interval `[start, end)` as instants: an explicit offset is
//!   itself, a zoned wall clock is the instant its provider resolved, a
//!   floating wall clock is read on the viewer's clock and a date is the
//!   viewer's start of that day;
//! - the civil dates the viewer sees in that interval, which is what an
//!   all-day row is matched on (its label is its meaning, in any zone).

use jiff::civil::{Date, DateTime};
use jiff::tz::{Offset, TimeZone};
use jiff::{SignedDuration, Timestamp};

use super::{CalendarEvent, EventTime, EventTimeKind};

/// The time zone a range read is viewed in: a tz-database zone with its IANA
/// name, since protocols name the zone on the wire (a JMAP query `timeZone`,
/// a CalDAV `VTIMEZONE` `TZID`).
#[derive(Debug, Clone)]
pub struct ViewerZone {
    name: String,
    zone: TimeZone,
}

impl ViewerZone {
    /// The zone the tz database knows by `name`.
    pub fn new(name: &str) -> Result<Self, ViewerZoneError> {
        let zone = TimeZone::get(name).map_err(|_| ViewerZoneError)?;
        Self::named(zone, name)
    }

    /// A zone that carries its IANA name, such as the system zone when the
    /// platform names it. A zone without a name cannot be put on the wire.
    pub fn from_time_zone(zone: TimeZone) -> Result<Self, ViewerZoneError> {
        let name = zone.iana_name().ok_or(ViewerZoneError)?.to_owned();
        Self::named(zone, &name)
    }

    /// A viewer on UTC, for a caller whose clock really is UTC.
    #[must_use]
    pub fn utc() -> Self {
        Self {
            name: "Etc/UTC".to_owned(),
            zone: TimeZone::UTC,
        }
    }

    fn named(zone: TimeZone, name: &str) -> Result<Self, ViewerZoneError> {
        let name = zone.iana_name().unwrap_or(name).to_owned();
        if name.is_empty() {
            return Err(ViewerZoneError);
        }
        Ok(Self { name, zone })
    }

    /// The IANA name sent to providers.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn time_zone(&self) -> &TimeZone {
        &self.zone
    }

    /// The wall clock the viewer reads at `at`.
    #[must_use]
    pub fn label(&self, at: Timestamp) -> DateTime {
        self.zone.to_offset(at).to_datetime(at)
    }

    /// The offsets in force before and at each transition in `(after, until]`.
    pub fn transitions(
        &self,
        after: Timestamp,
        until: Timestamp,
    ) -> impl Iterator<Item = Transition> + '_ {
        self.zone
            .following(after)
            .map(|transition| transition.timestamp())
            .filter(move |at| *at > after)
            .take_while(move |at| *at <= until)
            .map(|at| Transition {
                at,
                before: self.zone.to_offset(at.checked_sub(TICK).unwrap_or(at)),
                after: self.zone.to_offset(at),
            })
    }
}

/// Two viewers are the same when they name the same zone.
impl PartialEq for ViewerZone {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for ViewerZone {}

/// One change of the viewer's offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transition {
    pub at: Timestamp,
    pub before: Offset,
    pub after: Offset,
}

/// The tz database knows no zone by that name, or the zone has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("expected a tz database zone with an IANA name")]
pub struct ViewerZoneError;

/// A range whose bounds name no window on the viewer's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RangeWindowError {
    /// The bound is missing or malformed.
    #[error("range {field} is not a date, a local date-time or an offset date-time")]
    Invalid { field: &'static str },
    /// A zoned wall clock whose zone the provider could not resolve: reading
    /// it on the viewer's clock or on UTC would query a window the caller did
    /// not ask for.
    #[error("range {field} names a time zone that could not be resolved")]
    Unresolved { field: &'static str },
    /// The end does not follow the start.
    #[error("range end does not follow its start")]
    Inverted,
}

impl RangeWindowError {
    /// The bound at fault, `start` or `end`; `None` for the pair.
    #[must_use]
    pub fn field(&self) -> Option<&'static str> {
        match self {
            Self::Invalid { field } | Self::Unresolved { field } => Some(field),
            Self::Inverted => None,
        }
    }
}

/// A range's bounds on the viewer's clock. Built by `EventRange::window` once
/// the provider has attached the instants its own zone rules give the range's
/// zoned bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeWindow {
    start: Timestamp,
    end: Timestamp,
    dates: (Date, Date),
    requested_dates: bool,
    zone: ViewerZone,
}

/// Further than any two tz-database offsets differ (they all lie within about
/// sixteen hours of UTC), so no wall clock this far from an instant can name a
/// time on the other side of it.
const LOOKAROUND: SignedDuration = SignedDuration::from_hours(48);

impl RangeWindow {
    pub(crate) fn new(
        start: &EventTime,
        end: &EventTime,
        zone: ViewerZone,
    ) -> Result<Self, RangeWindowError> {
        let from = instant(start, &zone, "start")?;
        let to = instant(end, &zone, "end")?;
        let requested = match (start.kind(), end.kind()) {
            (EventTimeKind::Date(first), EventTimeKind::Date(last)) => Some((first, last)),
            _ => None,
        };
        // A date the viewer's zone skipped (Samoa's 2011-12-30) is a
        // nonempty day request over an empty timed interval.
        let ordered = match requested {
            Some((first, last)) => last > first && to >= from,
            None => to > from,
        };
        if !ordered {
            return Err(RangeWindowError::Inverted);
        }
        let dates = match requested {
            Some(dates) => dates,
            None => {
                let first = min_label(&zone, from, to);
                let last = max_label(&zone, from, to);
                (first.date(), last.date().tomorrow().unwrap_or(last.date()))
            }
        };
        Ok(Self {
            start: from,
            end: to,
            dates,
            requested_dates: requested.is_some(),
            zone,
        })
    }

    /// The first instant in the window.
    #[must_use]
    pub fn start(&self) -> Timestamp {
        self.start
    }

    /// The instant the window ends before.
    #[must_use]
    pub fn end(&self) -> Timestamp {
        self.end
    }

    /// The viewer's dates the window covers, end exclusive: the requested
    /// dates for a pair of dates, otherwise every date the viewer's clock
    /// reads inside the window (a hull, so a date a transition skipped inside
    /// it is included).
    #[must_use]
    pub fn dates(&self) -> (Date, Date) {
        self.dates
    }

    #[must_use]
    pub fn zone(&self) -> &ViewerZone {
        &self.zone
    }

    /// Wall clocks on the viewer's clock that cover the window for a provider
    /// comparing rows by their labels on that clock (a JMAP query in the
    /// viewer's `timeZone`): every row whose end is at or after the window
    /// start has an end label strictly after the first value, and every row
    /// whose start is before the window end has a start label strictly before
    /// the second. Whole seconds, since that is what a LocalDateTime carries.
    ///
    /// Labels run backward at a fall-back transition, so a row ending in the
    /// repeated hour after the window start can carry a lower label than the
    /// start; and a floating label inside a spring-forward gap names a later
    /// instant than it reads. Both edges look around by `LOOKAROUND`. A pair
    /// of dates also covers its own midnights, so a skipped date still has a
    /// nonempty filter.
    #[must_use]
    pub fn label_cover(&self) -> (DateTime, DateTime) {
        let zone = &self.zone;
        let back = |at: Timestamp| at.checked_sub(LOOKAROUND).unwrap_or(Timestamp::MIN);
        let ahead = |at: Timestamp| at.checked_add(LOOKAROUND).unwrap_or(Timestamp::MAX);
        let mut lower = zone.label(self.start);
        for transition in zone.transitions(self.start, ahead(self.start)) {
            lower = lower.min(transition.after.to_datetime(transition.at));
        }
        for transition in zone.transitions(back(self.start), self.start) {
            if transition.after > transition.before {
                // A label in the gap reads on the clock before the jump.
                lower = lower.min(transition.before.to_datetime(self.start));
            }
        }
        let mut upper = zone.label(self.end);
        for transition in zone.transitions(back(self.end), self.end) {
            upper = upper.max(transition.before.to_datetime(transition.at));
        }
        if self.requested_dates {
            lower = lower.min(self.dates.0.to_datetime(jiff::civil::Time::MIN));
            upper = upper.max(self.dates.1.to_datetime(jiff::civil::Time::MIN));
        }
        // The provider's lower comparison is strict, and a point row at the
        // window start ends exactly there.
        let floor = floor_second(lower);
        let lower = floor
            .checked_sub(SignedDuration::from_secs(1))
            .unwrap_or(floor);
        (lower, ceil_second(upper))
    }

    /// Defensive overlap guard for provider-selected candidates, not a
    /// recurrence expander or a replacement for the provider's range query.
    /// `true` means overlap is possible; it does not prove an occurrence
    /// exists in the window.
    ///
    /// An all-day row is matched by its date labels against [`Self::dates`],
    /// since a June 2 birthday belongs on the viewer's June 2 whatever zone
    /// its calendar keeps; a row whose labels are missing or name no span is
    /// kept. A timed row is compared by `EventTime::resolved_instant` when
    /// its start and end both name one. Floating rows, zoned rows nobody
    /// resolved, unknown ends and recurring series retain the provider's
    /// decision: their selection rests on arithmetic (a duration across a
    /// transition, the provider's zone rules) this seam cannot reproduce, and
    /// a meeting must not disappear on a guess.
    #[must_use]
    pub fn admits(&self, event: &CalendarEvent) -> bool {
        if event
            .recurrence
            .rrule
            .as_ref()
            .is_some_and(|rule| !rule.is_empty())
            || !event.recurrence.rdate.is_empty()
            || event.recurrence.incomplete
        {
            // UNTIL bounds occurrence starts, not ends; RDATE and overrides can
            // also extend a series. Comparing the master loses valid meetings.
            // An incomplete recurrence may have lost the very RDATE that put
            // it in the window.
            return true;
        }
        if event.is_all_day() {
            let (EventTimeKind::Date(first), Some(EventTimeKind::Date(last))) =
                (event.start.kind(), event.end.as_ref().map(EventTime::kind))
            else {
                return true;
            };
            if last <= first {
                // Deletion evidence or a damaged row, not a proven span.
                return true;
            }
            return first < self.dates.1 && last > self.dates.0;
        }
        let instant = EventTime::resolved_instant;
        let Some(event_start) = instant(&event.start) else {
            return true;
        };
        let Some(event_end) = event.end.as_ref().and_then(instant) else {
            // Missing end can mean an unknown duration, not only an instant.
            return true;
        };
        if event_end < event_start {
            return true;
        }
        if self.end == self.start {
            // A day the viewer's clock skipped holds no timed instant.
            return false;
        }
        // RFC 4791 section 9.9: instants include the window start; intervals
        // have exclusive ends. Neither shape includes the window end.
        if event_start == event_end {
            self.start <= event_start && event_start < self.end
        } else {
            event_start < self.end && event_end > self.start
        }
    }
}

fn instant(
    time: &EventTime,
    zone: &ViewerZone,
    field: &'static str,
) -> Result<Timestamp, RangeWindowError> {
    let invalid = RangeWindowError::Invalid { field };
    match time.kind() {
        // The viewer's start of the day; a midnight a transition skipped
        // moves forward to the day's first instant.
        EventTimeKind::Date(date) => zone
            .time_zone()
            .to_timestamp(date.to_datetime(jiff::civil::Time::MIN))
            .map_err(|_| invalid),
        EventTimeKind::Floating(local) => zone.time_zone().to_timestamp(local).map_err(|_| invalid),
        EventTimeKind::Zoned(_) => time
            .resolved_instant()
            .ok_or(RangeWindowError::Unresolved { field }),
        EventTimeKind::Offset(at) => Ok(at),
        _ => Err(invalid),
    }
}

/// The lowest wall clock the viewer reads in `[from, to)`.
fn min_label(zone: &ViewerZone, from: Timestamp, to: Timestamp) -> DateTime {
    zone.transitions(from, to)
        .filter(|transition| transition.at < to)
        .map(|transition| transition.after.to_datetime(transition.at))
        .fold(zone.label(from), DateTime::min)
}

/// The highest wall clock the viewer reads in `[from, to)`: the last
/// instant of each clock segment, read on that segment's offset.
fn max_label(zone: &ViewerZone, from: Timestamp, to: Timestamp) -> DateTime {
    let last = |at: Timestamp, offset: Offset| {
        let wall = offset.to_datetime(at);
        wall.checked_sub(TICK).unwrap_or(wall)
    };
    let end_offset = zone
        .time_zone()
        .to_offset(to.checked_sub(TICK).unwrap_or(to));
    zone.transitions(from, to)
        .map(|transition| last(transition.at, transition.before))
        .fold(last(to, end_offset), DateTime::max)
}

const TICK: SignedDuration = SignedDuration::from_nanos(1);

fn floor_second(time: DateTime) -> DateTime {
    time.with().subsec_nanosecond(0).build().unwrap_or(time)
}

fn ceil_second(time: DateTime) -> DateTime {
    let floor = floor_second(time);
    if floor == time {
        time
    } else {
        floor
            .checked_add(SignedDuration::from_secs(1))
            .unwrap_or(time)
    }
}

#[cfg(test)]
mod tests;
