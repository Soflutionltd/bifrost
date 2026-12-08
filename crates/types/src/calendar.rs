//! Calendar and event primitives for the unified PIM surface.
//!
//! Providers expose JSCalendar, Google Calendar JSON, Microsoft Graph
//! events, or iCalendar through CalDAV. These types preserve native ids,
//! etags, recurrence text, and provenance while keeping the shared
//! Account surface small.

pub mod range;
pub mod recurrence;
pub mod recurrence_dates;
pub use range::{RangeWindow, RangeWindowError, Transition, ViewerZone, ViewerZoneError};
pub use recurrence::{
    RecurrenceDay, RecurrenceEnd, RecurrenceEndKind, RecurrenceRule, RecurrenceRuleError,
    RecurrenceUntil,
};
pub use recurrence_dates::{
    OccurrenceKey, OccurrenceKeyError, Period, PeriodEnd, RecurrenceDate, SeriesClock,
};

use crate::cursor::ProtocolKind;

/// Engine-facing calendar identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CalendarId(pub String);

impl From<String> for CalendarId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for CalendarId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Engine-facing event identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EventId(pub String);

/// Wire-level provenance for a calendar or event id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CalendarProvenance {
    /// Which protocol family minted the native id.
    pub provider: ProtocolKind,
    /// Native id string used by the provider on the wire.
    pub native: String,
    /// Native calendar id, when the provider scopes events under a
    /// calendar collection.
    pub calendar_native: Option<String>,
}

/// Calendar collection exposed by a provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Calendar {
    pub id: CalendarId,
    pub native_id: String,
    pub name: String,
    pub color: Option<String>,
    pub provenance: CalendarProvenance,
    pub is_default: bool,
    /// The account user may create events in this calendar.
    pub can_create_events: bool,
    /// The account user may update events in this calendar.
    pub can_update_events: bool,
    /// The account user may delete events from this calendar. This is an
    /// EVENT right: a provider's right to delete or rename the calendar
    /// itself (JMAP `mayDelete`, for one) is a different permission and must
    /// not be mapped here. A writer share that cannot delete the calendar can
    /// still delete meetings in it, which is what an Outlook user who can edit
    /// a team calendar expects.
    pub can_delete_events: bool,
}

/// Event transparency / availability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventAvailability {
    Busy,
    Free,
    Tentative,
    OutOfOffice,
    Unknown,
}

/// Event visibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventVisibility {
    Default,
    Public,
    Private,
    Confidential,
}

/// Event lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventStatus {
    Confirmed,
    Tentative,
    Cancelled,
    Unknown,
}

/// Attendee participation status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RsvpStatus {
    NeedsAction,
    Accepted,
    Declined,
    Tentative,
    Delegated,
    Unknown,
}

/// Attendee role.
///
/// [`Self::Informational`] is a recipient copied for information only
/// (JSCalendar `informational`, iCalendar `ROLE=NON-PARTICIPANT` on a person
/// or group): they receive the meeting but are not asked to attend or reply.
/// An Outlook user copying a meeting expects such a recipient to stay a copy
/// rather than start being asked to RSVP, so the role is carried through a
/// copy. Providers with no such role (Graph, Google) write it as optional on
/// create, which keeps the recipient on the invitation, and refuse it in an
/// attendee edit, where reporting success while the attendee stays optional
/// would misstate what the organizer changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AttendeeRole {
    Required,
    Optional,
    Resource,
    Chair,
    Informational,
    Unknown,
}

/// Parsed calendar time, independent of any enclosing event flag.
///
/// Dates are all-day values. Missing or malformed observations can retain
/// all-day mode through `converted` without inventing a date. Date ends are
/// exclusive: a single day on
/// 2026-06-02 starts on that date and ends on 2026-06-03. Local date-times
/// remain floating unless accompanied by a timezone. Named zones are retained
/// without requiring an IANA lookup, including provider-specific TZIDs.
///
/// A zoned wall clock may also carry the instant it names, attached by the
/// provider that resolved it (`zoned_at`, `resolved_in`). Parsing never
/// resolves a zone name: which rules a name stands for (tzdb, a Windows name
/// map, a resource's own VTIMEZONE) is the provider's knowledge, not this
/// type's. The attached instant is what tells the two passes of a fall-back
/// hour apart, so equality includes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventTime {
    value: String,
    timezone: Option<String>,
    kind: EventTimeKind,
    all_day: bool,
    local: Option<jiff::civil::DateTime>,
    resolved: Option<jiff::Timestamp>,
}

/// The parsed meaning of an event bound. Unknown observations are explicit,
/// so a malformed provider value cannot be mistaken for a valid appointment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventTimeKind {
    Date(jiff::civil::Date),
    Floating(jiff::civil::DateTime),
    Zoned(jiff::civil::DateTime),
    Offset(jiff::Timestamp),
    Unspecified,
    Invalid,
}

impl EventTime {
    /// Parse a caller-supplied date, local date-time or offset date-time.
    /// Missing and malformed values are refused here, before provider I/O.
    pub fn parse(
        value: impl Into<String>,
        timezone: Option<String>,
    ) -> Result<Self, EventTimeError> {
        let time = Self::from_observed(value, timezone);
        match time.kind {
            EventTimeKind::Invalid | EventTimeKind::Unspecified => Err(EventTimeError),
            _ => Ok(time),
        }
    }

    /// Retain an observed provider value, including missing or malformed data.
    /// Calendar users must still be able to inspect and edit metadata on a
    /// damaged meeting. Providers must reject invalid bounds when writing them.
    #[must_use]
    pub fn from_observed(value: impl Into<String>, timezone: Option<String>) -> Self {
        let value = value.into();
        let kind = if value.trim().is_empty() {
            EventTimeKind::Unspecified
        } else if value.len() == 10 {
            value
                .parse()
                .map(EventTimeKind::Date)
                .unwrap_or(EventTimeKind::Invalid)
        } else if let Ok(instant) = value.parse::<jiff::Timestamp>() {
            EventTimeKind::Offset(instant)
        } else if !value.contains(['Z', 'z', '+', '['])
            && !value
                .rsplit('T')
                .next()
                .is_some_and(|time| time.contains('-'))
        {
            value
                .parse()
                .map(|local| {
                    if timezone.as_deref().is_some_and(|zone| !zone.is_empty()) {
                        EventTimeKind::Zoned(local)
                    } else {
                        EventTimeKind::Floating(local)
                    }
                })
                .unwrap_or(EventTimeKind::Invalid)
        } else {
            EventTimeKind::Invalid
        };
        let local = match kind {
            EventTimeKind::Date(date) => Some(date.to_datetime(jiff::civil::Time::MIN)),
            EventTimeKind::Floating(local) | EventTimeKind::Zoned(local) => Some(local),
            EventTimeKind::Offset(at) => Some(
                value
                    .parse()
                    .unwrap_or_else(|_| jiff::tz::Offset::UTC.to_datetime(at)),
            ),
            _ => None,
        };
        Self {
            value,
            timezone,
            kind,
            all_day: matches!(kind, EventTimeKind::Date(_)),
            local,
            resolved: None,
        }
    }

    /// A zoned wall clock with the instant the provider resolved it to. The
    /// instant is the provider's word: in a spring-forward gap it does not
    /// read back as `local`, and in a fall-back hour it names which pass.
    #[must_use]
    pub fn zoned_at(
        local: jiff::civil::DateTime,
        timezone: impl Into<String>,
        at: jiff::Timestamp,
    ) -> Self {
        Self::from(local)
            .with_timezone(Some(timezone.into()))
            .with_resolution(at)
    }

    /// Attach the instant a zoned wall clock names in `zone`, with RFC 5545 /
    /// RFC 8984 compatible disambiguation (a fold takes the earlier instant, a
    /// gap moves forward). A value that already carries an instant, or is not
    /// a zoned wall clock, is returned unchanged.
    #[must_use]
    pub fn resolved_in(self, zone: &jiff::tz::TimeZone) -> Self {
        match self.kind {
            EventTimeKind::Zoned(local) if self.resolved.is_none() => {
                match zone.to_timestamp(local) {
                    Ok(at) => self.with_resolution(at),
                    Err(_) => self,
                }
            }
            _ => self,
        }
    }

    /// This bound with any attached resolution removed, for a decision that
    /// must not rest on the provider's zone rules.
    #[must_use]
    pub fn without_resolution(mut self) -> Self {
        self.resolved = None;
        self
    }

    fn with_resolution(mut self, at: jiff::Timestamp) -> Self {
        if matches!(self.kind, EventTimeKind::Zoned(_)) {
            self.resolved = Some(at);
        }
        self
    }

    /// Original wire spelling, retained for lossless projection and diagnostics.
    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }

    #[must_use]
    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    #[must_use]
    pub fn kind(&self) -> EventTimeKind {
        self.kind
    }

    #[must_use]
    pub fn is_all_day(&self) -> bool {
        self.all_day
    }

    #[must_use]
    pub fn is_unspecified(&self) -> bool {
        matches!(self.kind, EventTimeKind::Unspecified)
    }

    /// Return this bound with a different provider timezone annotation. A
    /// changed zone reinterprets the wall clock, so an attached instant is
    /// dropped; the same zone keeps it.
    #[must_use]
    pub fn with_timezone(mut self, timezone: Option<String>) -> Self {
        if self.timezone != timezone {
            self.resolved = None;
        }
        if let EventTimeKind::Floating(local) | EventTimeKind::Zoned(local) = self.kind {
            self.kind = if timezone.as_deref().is_some_and(|zone| !zone.is_empty()) {
                EventTimeKind::Zoned(local)
            } else {
                EventTimeKind::Floating(local)
            };
        }
        self.timezone = timezone;
        self
    }

    /// An explicit instant only; floating values are never anchored implicitly.
    #[must_use]
    pub fn instant(&self) -> Option<jiff::Timestamp> {
        match self.kind {
            EventTimeKind::Offset(at) => Some(at),
            _ => None,
        }
    }

    /// The instant this bound names: an explicit offset's, or the one a
    /// provider attached to a zoned wall clock. Floating values and zoned
    /// values nobody resolved have none.
    #[must_use]
    pub fn resolved_instant(&self) -> Option<jiff::Timestamp> {
        self.instant().or(self.resolved)
    }

    /// The value's wall clock, retaining its own numeric offset rather than
    /// shifting it to UTC. Named-zone resolution remains provider-specific.
    #[must_use]
    pub fn local_datetime(&self) -> Option<jiff::civil::DateTime> {
        self.local
    }

    /// Refuse an absent or malformed observation at a write boundary.
    pub fn validate(&self) -> Result<(), EventTimeError> {
        match self.kind {
            EventTimeKind::Unspecified | EventTimeKind::Invalid => Err(EventTimeError),
            _ => Ok(()),
        }
    }

    /// Validate an exclusive end in the same time domain. Date-only ranges
    /// must cover at least one day; a date never pairs with a timed bound.
    ///
    /// Timed bounds are ordered by instant when both name one (an explicit
    /// offset, or a provider-attached resolution), so an explicit-instant
    /// start pairs with a resolved zoned end and a fall-back end in the second
    /// pass orders after a start in the first. Without instants, two wall
    /// clocks in the same zone (or both floating) order by wall clock, an
    /// explicit offset counting its own clock under the same unresolved named
    /// zone (the clock a writer keeps for a zone it does not know). An explicit
    /// instant never pairs with a floating wall clock. Any other pair (different
    /// zones nobody resolved) is left to the provider, which must resolve the
    /// bounds it writes before calling this.
    pub fn validate_end(&self, end: &Self) -> Result<(), EventTimeError> {
        self.validate()?;
        end.validate()?;
        use EventTimeKind::{Date, Floating, Offset, Zoned};
        fn named(time: &EventTime) -> Option<&str> {
            time.timezone().filter(|zone| !zone.is_empty())
        }
        let ordered = match (self.kind, end.kind) {
            (Date(start), Date(end)) => end > start,
            (Date(_), _) | (_, Date(_)) => false,
            _ => match (self.resolved_instant(), end.resolved_instant()) {
                (Some(start), Some(end_at)) => end_at >= start,
                _ => match (self.kind, end.kind) {
                    (Offset(_), Floating(_)) | (Floating(_), Offset(_)) => false,
                    (Floating(start), Floating(end_time)) => end_time >= start,
                    (Zoned(_) | Offset(_), Zoned(_) | Offset(_))
                        if named(self).is_some() && named(self) == named(end) =>
                    {
                        match (self.local_datetime(), end.local_datetime()) {
                            (Some(start), Some(end_time)) => end_time >= start,
                            _ => false,
                        }
                    }
                    // An explicit instant beside a zoned clock nobody resolved
                    // has no common basis to order them on.
                    (Offset(_), Zoned(_)) | (Zoned(_), Offset(_)) => false,
                    _ => true,
                },
            },
        };
        if ordered { Ok(()) } else { Err(EventTimeError) }
    }

    /// Convert a stored bound for an explicit all-day/timed patch instruction.
    /// Dates become midnight with their retained timezone annotation, or
    /// floating midnight when no timezone was supplied. Missing or malformed
    /// observations retain their spelling and kind while recording the mode: an
    /// all-day meeting must remain an all-day row even without a usable start.
    #[must_use]
    pub fn converted(&self, all_day: bool) -> Self {
        let Some(local) = self.local_datetime() else {
            let mut converted = self.clone();
            converted.all_day = all_day;
            return converted;
        };
        let converted = if all_day {
            Self::from(local.date())
        } else if self.is_all_day() {
            Self::from(local)
        } else {
            return self.clone();
        };
        converted.with_timezone(self.timezone.clone())
    }
}

impl From<jiff::civil::Date> for EventTime {
    fn from(date: jiff::civil::Date) -> Self {
        Self {
            value: date.to_string(),
            timezone: None,
            kind: EventTimeKind::Date(date),
            all_day: true,
            local: Some(date.to_datetime(jiff::civil::Time::MIN)),
            resolved: None,
        }
    }
}

impl From<jiff::civil::DateTime> for EventTime {
    fn from(local: jiff::civil::DateTime) -> Self {
        Self {
            value: local.to_string(),
            timezone: None,
            kind: EventTimeKind::Floating(local),
            all_day: false,
            local: Some(local),
            resolved: None,
        }
    }
}

impl From<jiff::Timestamp> for EventTime {
    fn from(instant: jiff::Timestamp) -> Self {
        Self {
            value: instant.to_string(),
            timezone: None,
            kind: EventTimeKind::Offset(instant),
            all_day: false,
            local: Some(jiff::tz::Offset::UTC.to_datetime(instant)),
            resolved: None,
        }
    }
}

/// A caller supplied a missing or malformed calendar time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("expected a date, a local date-time or an offset date-time")]
pub struct EventTimeError;

/// Whether a relative reminder offset is measured from the event start
/// or end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReminderRelativeTo {
    Start,
    End,
}

/// When a reminder fires. Faithfully preserves the provider's trigger
/// timing for event-detail display.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReminderTrigger {
    /// Fires at a parsed offset relative to the event start or end.
    Relative {
        offset: ReminderOffset,
        relative_to: ReminderRelativeTo,
    },
    /// Fires at an absolute instant.
    Absolute(jiff::Timestamp),
    /// Malformed provider data retained for event-detail diagnostics.
    /// `relative_to` distinguishes a broken duration from a broken instant.
    Unparsed {
        value: String,
        relative_to: Option<ReminderRelativeTo>,
    },
}

impl ReminderTrigger {
    /// Decode a provider duration without inventing or dropping an alarm.
    #[must_use]
    pub fn relative(value: &str, relative_to: ReminderRelativeTo) -> Self {
        match value.parse() {
            Ok(offset) => Self::Relative {
                offset,
                relative_to,
            },
            Err(_) => Self::Unparsed {
                value: value.to_string(),
                relative_to: Some(relative_to),
            },
        }
    }

    /// Decode a provider instant without inventing or dropping an alarm.
    #[must_use]
    pub fn absolute(value: &str) -> Self {
        match value.parse() {
            Ok(at) => Self::Absolute(at),
            Err(_) => Self::Unparsed {
                value: value.to_string(),
                relative_to: None,
            },
        }
    }
}

/// A parsed reminder duration. Nominal days and weeks stay distinct from
/// exact hours so daylight-saving transitions do not silently shift alarms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReminderOffset(jiff::SpanFieldwise);

impl ReminderOffset {
    #[must_use]
    pub fn span(self) -> jiff::Span {
        self.0.0
    }
}

impl std::str::FromStr for ReminderOffset {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if !value
            .strip_prefix(['-', '+'])
            .unwrap_or(value)
            .starts_with('P')
        {
            return Err("expected an ISO 8601 reminder duration");
        }
        let span = value
            .parse::<jiff::Span>()
            .map_err(|_| "invalid reminder duration")?;
        Ok(Self(span.fieldwise()))
    }
}

impl std::fmt::Display for ReminderOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.0.fmt(f)
    }
}

/// A reminder / alarm attached to an event.
///
/// Read-only projection surfaced for event-detail display. Populated
/// from iCalendar `VALARM` components (CalDAV) and JSCalendar `alerts`
/// (JMAP); providers that do not expose reminders leave
/// `CalendarEvent::reminders` empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventReminder {
    /// When the reminder fires.
    pub trigger: ReminderTrigger,
    /// Provider action (`DISPLAY`, `EMAIL`, `AUDIO`, ...) when supplied.
    pub action: Option<String>,
}

/// The scheduling identity of an attendee or organizer: where invitations
/// and replies for that calendar user are routed.
///
/// Most calendar users are mailboxes. CalDAV `CAL-ADDRESS` values and JMAP
/// `calendarAddress` may also name a user by another URI (`urn:uuid:`,
/// `sip:`, `tel:`, a server-specific scheme). An Outlook user expects such an
/// attendee listed with their name and response and removable like any
/// other, and never expects the URI to be treated as a mail address, nor a
/// separate contact mailbox to become the invitation destination. So the
/// identity is the scheduling address itself: a provider whose scheduling
/// address is a single-mailbox `mailto:` projects [`Self::Email`], any other
/// valid URI projects [`Self::Uri`] even when the provider also stores a
/// contact email. A provider that can only route to mailboxes (Graph, Google)
/// refuses a write carrying [`Self::Uri`] as `Unsupported` before any I/O
/// rather than dropping the row or inventing a mailbox.
///
/// Two copy losses are accepted here, so an event copied from a read keeps
/// its routing but not every stored byte. A participant's separate contact
/// email beside a non-mailbox URI is not carried: it is not shown, it is not
/// established as an equivalent destination, and the URI is what the copy
/// must keep scheduling. And a `mailto:` with RFC 6068 header fields
/// (`?subject=`) projects as its one mailbox; those fields are composition
/// hints for a message, not part of who is invited, and projecting the whole
/// URI as [`Self::Uri`] would make mailbox-only providers refuse an ordinary
/// mailbox attendee.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CalendarAddress {
    /// A mailbox (RFC 5322 addr-spec), without the `mailto:` scheme.
    Email(String),
    /// A scheduling URI that is not a mailbox, in the spelling the provider
    /// gave it. Writers check it with [`is_scheduling_uri`] before sending.
    Uri(String),
}

impl CalendarAddress {
    /// The scheduling mailbox, when the identity is one. `None` for a URI
    /// identity, even when the provider also stores a contact mailbox.
    #[must_use]
    pub fn email(&self) -> Option<&str> {
        match self {
            Self::Email(email) => Some(email),
            Self::Uri(_) => None,
        }
    }

    /// The identity as text for display and search: the mailbox, or the URI.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Email(value) | Self::Uri(value) => value,
        }
    }
}

/// Whether `value` is an absolute URI (RFC 3986 section 3) a calendar writer
/// may send as a non-mailbox scheduling address: a scheme of a letter then
/// letters, digits, `+`, `-` or `.`, a colon, and a non-empty remainder made
/// only of unreserved, reserved and well-formed percent-encoded octets.
/// Square brackets appear only as one `[...]` IP-literal host after `//` and
/// optional userinfo, and at most one `#` begins a fragment. This is a
/// syntax screen, not a full RFC 3986 parser. `mailto:` is refused: a
/// mailbox is [`CalendarAddress::Email`].
#[must_use]
pub fn is_scheduling_uri(value: &str) -> bool {
    let Some((scheme, rest)) = value.split_once(':') else {
        return false;
    };
    let mut scheme_bytes = scheme.bytes();
    if !scheme_bytes.next().is_some_and(|b| b.is_ascii_alphabetic())
        || !scheme_bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        || scheme.eq_ignore_ascii_case("mailto")
        || rest.is_empty()
    {
        return false;
    }
    let bytes = rest.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        match byte {
            b'%' => {
                if !bytes
                    .get(index + 1..index + 3)
                    .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
                {
                    return false;
                }
                index += 3;
                continue;
            }
            b'[' | b']' => {}
            _ if byte.is_ascii_alphanumeric() || b"-._~:/?#@!$&'()*+,;=".contains(&byte) => {}
            _ => return false,
        }
        index += 1;
    }
    if rest.matches('#').count() > 1 {
        return false;
    }
    match (rest.find('['), rest.find(']')) {
        (None, None) => true,
        (Some(open), Some(close)) => {
            // `//` then optional `userinfo@`, then the IP-literal host, which
            // must end the authority (a port, path, query or fragment after).
            let before = &rest[..open];
            let authority_start = before == "//"
                || (before.starts_with("//")
                    && before.ends_with('@')
                    && !before[2..before.len() - 1].contains(['/', '?', '#', '@']));
            let literal = &rest[open + 1..close];
            let after = &rest[close + 1..];
            authority_start
                && close > open + 1
                && rest.matches('[').count() == 1
                && rest.matches(']').count() == 1
                && (literal
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
                    && literal.contains(':')
                    || literal.starts_with(['v', 'V']))
                && (after.is_empty() || after.starts_with([':', '/', '?', '#']))
        }
        _ => false,
    }
}

/// Event attendee.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventAttendee {
    pub address: CalendarAddress,
    pub name: Option<String>,
    pub role: AttendeeRole,
    pub status: RsvpStatus,
}

/// Event organizer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventOrganizer {
    pub address: CalendarAddress,
    pub name: Option<String>,
}

/// Canonical recurrence payload. `rrule` is RFC 5545 RRULE text. `rdate`,
/// `exdate` and `recurrence_id` are [`OccurrenceKey`]s: an occurrence's
/// original start as a wall clock on the series clock (the zone the series'
/// start names, its own offset for a zoneless explicit instant, floating
/// otherwise), a bare date for an all-day occurrence. Every provider converts
/// to and from that one form at its edge; [`recurrence_dates`] holds the
/// rules. On an occurrence row, `recurrence_id` is still on its SERIES' clock,
/// not on the clock of the occurrence's own (possibly moved) start.
///
/// A consumer expanding `rrule` must match generated slots against these keys
/// on the same clock: in a spring-forward gap a written wall clock and the time
/// after the gap name one instant (RFC 5545 s3.3.5).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventRecurrence {
    pub rrule: Option<String>,
    pub rdate: Vec<RecurrenceDate>,
    pub exdate: Vec<OccurrenceKey>,
    pub recurrence_id: Option<OccurrenceKey>,
    /// The schedule shown here may not be the series' real one: the provider
    /// read recurrence data it could not represent. Causes include a date
    /// value dropped (malformed, an unresolvable zone, the second pass of a
    /// fall-back hour), two explicit keys naming one instant, a rule the
    /// provider could not read or could not read exactly, a rule line the
    /// shared model has no room for (a second RRULE, an EXRULE), or an
    /// occurrence whose original start has no key on its series' clock, so
    /// `recurrence_id` is absent though the row belongs to a series. The
    /// source (`raw_ical` where the provider has one) is authoritative.
    ///
    /// On writes it is read, not ignored. A schedule copied from such a read
    /// is what the read could carry, not what the series holds, so writing it
    /// would silently drop what was lost: an [`EventCreate`] whose recurrence
    /// is marked is refused `Unsupported` before any I/O, whatever it carries
    /// (an empty marked value cannot tell a keyless occurrence from an
    /// unreadable series), and a [`RecurrenceEdit::Set`] carrying a rule or
    /// dates is refused the same way unless the provider proves it an echo or
    /// end-only range edit of what it stores (Graph). A `Set` with no rule and
    /// no dates stays no edit whatever this says. A caller copying one
    /// occurrence as a standalone event, or writing a schedule the user
    /// built, sends a fresh recurrence, which is not marked. A caller changing
    /// only the rule or its end of a marked series sends
    /// [`RecurrenceEdit::Rule`] or [`RecurrenceEdit::End`], which keep the
    /// stored dates rather than restating them.
    pub incomplete: bool,
}

impl EventRecurrence {
    /// Parse the rule before interpreting or writing it. Raw text stays at the
    /// observation boundary so a malformed server rule does not erase a user's
    /// meeting or prevent unrelated scalar edits. Providers must not implement
    /// separate validity grammars over this retained text.
    pub fn parsed_rule(&self) -> Result<Option<RecurrenceRule>, RecurrenceRuleError> {
        self.rrule.as_deref().map(str::parse).transpose()
    }
}

/// Unified calendar event returned by calendar primitives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CalendarEvent {
    pub id: EventId,
    pub calendar_id: CalendarId,
    pub native_id: String,
    pub uid: Option<String>,
    /// Read-minted version to pass unchanged to conditional mutations.
    pub version: Option<crate::mutation::ServerVersion>,
    pub provenance: CalendarProvenance,
    pub title: Option<String>,
    pub description: Option<String>,
    pub location: Option<String>,
    pub start: EventTime,
    /// `None` when the provider gave no end: Google's
    /// `endTimeUnspecified`, an iCalendar VEVENT with neither DTEND nor a
    /// resolvable DURATION, a JSCalendar event with no `start` to measure a
    /// duration from, or a tombstone. Echoing it into `EventPatch::end`
    /// leaves the stored end alone.
    pub end: Option<EventTime>,
    pub status: EventStatus,
    pub availability: EventAvailability,
    pub visibility: EventVisibility,
    /// The opened account user's participation status when the provider
    /// exposes it independently from attendee rows.
    pub self_response: RsvpStatus,
    pub organizer: Option<EventOrganizer>,
    pub attendees: Vec<EventAttendee>,
    /// Reminders / alarms attached to the event. Read surface for
    /// event-detail display; empty when the provider exposes none.
    pub reminders: Vec<EventReminder>,
    pub recurrence: EventRecurrence,
    pub html_link: Option<String>,
    pub raw_ical: Option<String>,
}

impl CalendarEvent {
    /// Whether the start carries the all-day mode.
    #[must_use]
    pub fn is_all_day(&self) -> bool {
        self.start.is_all_day()
    }
}

/// Provider-side event range query.
///
/// `viewer_zone` is the clock the window is read on, and it is required:
/// floating meetings, all-day rows and date or floating bounds only name a
/// time on some clock, and the person looking at the calendar expects their
/// own (a floating 23:30 on their 23:30, a June 2 birthday on their June 2).
/// A caller whose clock really is UTC says so with `ViewerZone::utc()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRange {
    pub calendar_id: CalendarId,
    pub start: EventTime,
    pub end: EventTime,
    pub viewer_zone: ViewerZone,
    pub page_cursor: Option<crate::PageCursor>,
    pub limit: Option<u32>,
}

impl EventRange {
    /// Construct a calendar window without pagination or a result limit.
    /// Bounds are retained verbatim; providers resolve their zoned bounds and
    /// plan the window (`window`) when executing the query.
    #[must_use]
    pub fn new(
        calendar_id: CalendarId,
        start: EventTime,
        end: EventTime,
        viewer_zone: ViewerZone,
    ) -> Self {
        Self {
            calendar_id,
            start,
            end,
            viewer_zone,
            page_cursor: None,
            limit: None,
        }
    }

    /// The window on the viewer's clock: the one rule every provider derives
    /// its wire bounds and its row guard from. Call it after attaching the
    /// instants the provider's zone rules give the zoned bounds: a zoned bound
    /// still unresolved is refused rather than read on some other clock.
    pub fn window(&self) -> Result<RangeWindow, RangeWindowError> {
        RangeWindow::new(&self.start, &self.end, self.viewer_zone.clone())
    }
}

/// Event creation payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventCreate {
    pub calendar_id: CalendarId,
    pub title: Option<String>,
    pub description: Option<String>,
    pub location: Option<String>,
    pub start: EventTime,
    pub end: EventTime,
    pub status: EventStatus,
    pub availability: EventAvailability,
    pub visibility: EventVisibility,
    pub organizer: Option<EventOrganizer>,
    pub attendees: Vec<EventAttendee>,
    /// Refused `Unsupported` before any I/O when marked
    /// [`incomplete`](EventRecurrence::incomplete), even with no rule and no
    /// dates: an Outlook user copying a meeting series expects the copy to
    /// repeat as the original does or to be told it cannot, never a copy on a
    /// different schedule or a silent one-off. `recurrence_id` is never
    /// written.
    pub recurrence: EventRecurrence,
}

impl EventCreate {
    /// Whether the start carries the all-day mode.
    #[must_use]
    pub fn is_all_day(&self) -> bool {
        self.start.is_all_day()
    }
}

/// Partial event update payload.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct EventPatch {
    /// Caller-observed version. Providers must enforce this atomically or
    /// refuse with `Unsupported`; they must never silently discard it.
    /// `None` retains the provider's ordinary update behavior.
    pub expected_version: Option<crate::mutation::ServerVersion>,
    pub calendar_id: Option<CalendarId>,
    pub title: Option<Option<String>>,
    pub description: Option<Option<String>>,
    pub location: Option<Option<String>>,
    pub start: Option<EventTime>,
    pub end: Option<EventTime>,
    /// Explicit conversion of stored bounds. This is an operation, not the
    /// type of any supplied time: supplied dates and date-times carry that
    /// themselves. Providers may require both bounds for a conversion.
    pub is_all_day: Option<bool>,
    pub status: Option<EventStatus>,
    pub availability: Option<EventAvailability>,
    pub visibility: Option<EventVisibility>,
    pub attendees: Option<Vec<EventAttendee>>,
    /// `None` leaves the recurrence alone; see [`RecurrenceEdit`].
    pub recurrence: Option<RecurrenceEdit>,
}

/// A patch's recurrence change.
///
/// Clearing is its own operation, never an empty value: a recurrence read
/// back with no rule and no dates is how a one-off, an occurrence, and a
/// series whose rule the provider could not read (`incomplete`) are all
/// delivered, and a consumer copying the event it read into a patch while
/// editing only its title must not turn a meeting series into a one-off.
/// An Outlook user editing a meeting's title expects its schedule untouched,
/// neither cleared nor refused, so [`Set`](Self::Set) of such a value is no
/// edit at all. A `Set` carrying a rule or dates is a schedule write, which a
/// provider may still refuse (or, for Graph, recognise as an echo of what it
/// holds); one marked [`incomplete`](EventRecurrence::incomplete) is refused
/// unless so recognised. An editor should leave `recurrence` out when the user
/// did not touch the schedule.
///
/// [`Rule`](Self::Rule) and [`End`](Self::End) name what changes instead of
/// restating the schedule, so they work on a series read `incomplete`: the
/// stored RDATE / EXDATE values (including any the read could not show) are
/// never restated, so nothing the read lost can be deleted. An Outlook user
/// who changes when a series repeats, or when it stops, expects the meetings
/// they cancelled to stay cancelled and the ones they added to stay added,
/// whether or not this client could display them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecurrenceEdit {
    /// Write this recurrence. One with no rule, no RDATE and no EXDATE is no
    /// edit (see the type docs).
    Set(EventRecurrence),
    /// Replace the series' rule (its end included) with this one the user
    /// built, keeping every stored RDATE and EXDATE as stored. On an event
    /// with no rule it makes the event recur. Refused `Unsupported` where the
    /// stored rule part is beyond the shared model (a second RRULE, an
    /// EXRULE or its JSCalendar equivalent), where edited occurrences would
    /// be orphaned, and when the patch also moves the start or the all-day
    /// mode while stored dates are kept (they are keys on the stored clock).
    Rule(RecurrenceRule),
    /// Change only how the stored rule terminates, keeping its pattern, its
    /// anchor and every stored RDATE and EXDATE: the edit that works when the
    /// pattern itself was read inexactly. It is a RULE end: an RDATE after
    /// the cutoff still adds its meeting. Refused `Unsupported` on an event
    /// with no stored rule, where the stored rule part is beyond the shared
    /// model (Graph excepted: its single pattern is kept natively), and
    /// whenever the patch also carries `start` or `is_all_day`.
    End(RecurrenceEnd),
    /// Make the event a one-off. A provider may refuse where removing the
    /// rule would lose data it holds (edited occurrences, dates it could not
    /// read).
    Clear,
}

/// What every provider writer sees for [`RecurrenceEdit::Clear`]: a
/// recurrence with nothing in it. Inside a provider an empty recurrence
/// means "clear", an invariant [`EventPatch::recurrence_write`] establishes.
static CLEARED_RECURRENCE: EventRecurrence = EventRecurrence {
    rrule: None,
    rdate: Vec::new(),
    exdate: Vec::new(),
    recurrence_id: None,
    incomplete: false,
};

impl EventRecurrence {
    /// No rule and no dates: what a one-off, an occurrence, or a series whose
    /// rule could not be read carries.
    #[must_use]
    pub fn is_schedule_empty(&self) -> bool {
        self.rrule.is_none() && self.rdate.is_empty() && self.exdate.is_empty()
    }
}

impl EventPatch {
    /// Drop a [`RecurrenceEdit::Set`] that writes no schedule, so the patch's
    /// presence checks (is anything changing, does a snapshot need reading)
    /// see what it really changes. Every provider applies this at its update
    /// entry before reading the patch.
    #[must_use]
    pub fn without_recurrence_echo(mut self) -> Self {
        if matches!(&self.recurrence, Some(RecurrenceEdit::Set(recurrence)) if recurrence.is_schedule_empty())
        {
            self.recurrence = None;
        }
        self
    }

    /// The whole-schedule recurrence a provider writes: `None` leaves it
    /// alone, an empty value (no rule, no dates) clears it, anything else is
    /// the schedule to write. A `Set` that writes no schedule reads as `None`,
    /// and so do [`RecurrenceEdit::Rule`] and [`RecurrenceEdit::End`], which
    /// restate no schedule: see [`rule_edit`](Self::rule_edit) and
    /// [`end_edit`](Self::end_edit).
    #[must_use]
    pub fn recurrence_write(&self) -> Option<&EventRecurrence> {
        match self.recurrence.as_ref()? {
            RecurrenceEdit::Set(recurrence) if recurrence.is_schedule_empty() => None,
            RecurrenceEdit::Set(recurrence) => Some(recurrence),
            RecurrenceEdit::Clear => Some(&CLEARED_RECURRENCE),
            RecurrenceEdit::Rule(_) | RecurrenceEdit::End(_) => None,
        }
    }

    /// The rule a [`RecurrenceEdit::Rule`] installs over the stored dates.
    #[must_use]
    pub fn rule_edit(&self) -> Option<&RecurrenceRule> {
        match self.recurrence.as_ref()? {
            RecurrenceEdit::Rule(rule) => Some(rule),
            _ => None,
        }
    }

    /// The termination a [`RecurrenceEdit::End`] gives the stored rule.
    #[must_use]
    pub fn end_edit(&self) -> Option<&RecurrenceEnd> {
        match self.recurrence.as_ref()? {
            RecurrenceEdit::End(end) => Some(end),
            _ => None,
        }
    }

    /// Whether the patch changes the recurrence at all: a whole-schedule
    /// write, a rule edit or an end edit.
    #[must_use]
    pub fn changes_recurrence(&self) -> bool {
        self.recurrence_write().is_some() || self.rule_edit().is_some() || self.end_edit().is_some()
    }
}

/// Provider-side event search request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventSearchRequest {
    pub query: String,
    pub calendar_id: Option<CalendarId>,
    pub page_cursor: Option<crate::PageCursor>,
    pub limit: Option<u32>,
    /// When `false` (the default) events whose status is
    /// [`EventStatus::Cancelled`] are excluded from the results; when `true`
    /// they are returned. Every `event_search` implementation must honour it.
    pub include_cancelled: bool,
}

impl EventSearchRequest {
    #[must_use]
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            calendar_id: None,
            page_cursor: None,
            limit: None,
            include_cancelled: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduling_uris_are_absolute_well_formed_non_mailto_uris() {
        for good in [
            "urn:uuid:7f1c2e8a-0000-4000-8000-000000000001",
            "sip:desk@example.test",
            "tel:+47-1234",
            "https://cal.example.test/u/ada?x=1#y",
            "http://[2001:db8::1]/principal",
            "https://user@[2001:db8::1]:8443/u",
            "x-cal:ab%2Fcd",
        ] {
            assert!(is_scheduling_uri(good), "{good}");
        }
        for bad in [
            "",
            "urn",
            "urn:",
            "1urn:x",
            "mailto:a@example.test",
            "MAILTO:a@example.test",
            "sip:bad address",
            "urn:x%ZZ",
            "urn:x%4",
            "https://[broken",
            "https://[broken]/u",
            "https://[::1]x/u",
            "urn:x#one#two",
            "https://a/[b]",
            "urn:a\r\nX-EVIL:1",
            "urn:\u{e9}",
        ] {
            assert!(!is_scheduling_uri(bad), "{bad:?}");
        }
    }

    #[test]
    fn unknown_event_time_retains_all_day_mode_without_inventing_a_date() {
        for value in ["", "  ", "invalid"] {
            let original = EventTime::from_observed(value, Some("Europe/Oslo".into()));
            let all_day = original.converted(true);
            assert!(all_day.is_all_day());
            assert_eq!(all_day.kind(), original.kind());
            assert_eq!(all_day.value(), value);
            assert_eq!(all_day.timezone(), original.timezone());
            assert!(all_day.validate().is_err());
            assert_eq!(all_day.local_datetime(), None);
            assert_eq!(all_day.instant(), None);
            assert!(all_day.clone().with_timezone(None).is_all_day());
            assert_eq!(all_day.converted(false), original);
        }
    }

    #[test]
    fn event_time_classifies_once_and_retains_unknown_observations() {
        let date = EventTime::parse("2028-02-29", None).unwrap();
        assert!(matches!(date.kind(), EventTimeKind::Date(_)));
        assert!(date.is_all_day());
        let floating = EventTime::parse("2026-06-02T12:00:00", None).unwrap();
        assert!(matches!(floating.kind(), EventTimeKind::Floating(_)));
        assert_eq!(floating.instant(), None);
        let zoned = floating
            .clone()
            .with_timezone(Some("Custom/Enterprise".to_string()));
        assert!(matches!(zoned.kind(), EventTimeKind::Zoned(_)));
        assert_eq!(zoned.local_datetime(), floating.local_datetime());
        assert_eq!(zoned.timezone(), Some("Custom/Enterprise"));
        let offset = EventTime::parse("2026-06-02T12:00:00+02:00", None).unwrap();
        assert_eq!(
            offset.instant(),
            Some("2026-06-02T10:00:00Z".parse().unwrap())
        );
        assert_eq!(offset.local_datetime(), floating.local_datetime());
        for value in ["2026-02-30", "2026-06-02T99:00:00", "unknown"] {
            assert!(EventTime::parse(value, None).is_err());
            let observed = EventTime::from_observed(value, None);
            assert_eq!(observed.kind(), EventTimeKind::Invalid);
            assert_eq!(observed.value(), value);
            assert!(observed.validate().is_err());
        }
        assert!(EventTime::parse("", None).is_err());
        assert!(EventTime::from_observed("", None).is_unspecified());
    }

    #[test]
    fn event_time_end_validation_owns_shape_order_and_exclusive_dates() {
        for (start, end, valid) in [
            ("2026-06-02", "2026-06-03", true),
            ("2026-06-02", "2026-06-02", false),
            ("2026-06-02", "2026-06-01", false),
            ("2026-06-02", "2026-06-03T00:00:00Z", false),
            ("2026-06-02T12:00:00", "2026-06-02T12:00:00", true),
            ("2026-06-02T12:00:00", "2026-06-02T11:00:00", false),
            ("2026-06-02T12:00:00", "2026-06-02T13:00:00Z", false),
            ("2026-06-02T12:00:00+02:00", "2026-06-02T10:30:00Z", true),
            ("2026-06-02T12:00:00+02:00", "2026-06-02T09:30:00Z", false),
            ("unknown", "2026-06-03", false),
            ("2026-06-02", "", false),
        ] {
            assert_eq!(
                time(start).validate_end(&time(end)).is_ok(),
                valid,
                "{start} / {end}"
            );
        }
    }

    #[test]
    fn resolved_bounds_order_by_instant_and_unresolved_ones_by_their_clock() {
        let oslo = jiff::tz::TimeZone::get("Europe/Oslo").unwrap();
        let zoned = |value: &str| {
            EventTime::from_observed(value, Some("Europe/Oslo".into())).resolved_in(&oslo)
        };
        // 02:45 in the first pass plus 30 minutes is 02:15 in the second.
        let start = zoned("2026-10-25T02:45:00");
        let second_pass = EventTime::zoned_at(
            "2026-10-25T02:15:00".parse().unwrap(),
            "Europe/Oslo",
            "2026-10-25T01:15:00Z".parse().unwrap(),
        );
        assert!(start.validate_end(&second_pass).is_ok());
        let first_pass = zoned("2026-10-25T02:15:00");
        assert!(start.validate_end(&first_pass).is_err());
        assert_ne!(second_pass, first_pass);
        // An explicit-instant start pairs with a resolved zoned end.
        let offset =
            EventTime::from_observed("2026-06-02T12:00:00+00:00", Some("Europe/Oslo".into()));
        assert!(offset.validate_end(&zoned("2026-06-02T15:00:00")).is_ok());
        assert!(offset.validate_end(&zoned("2026-06-02T13:30:00")).is_err());
        // Different zones order by their instants.
        let new_york =
            EventTime::from_observed("2026-06-02T08:00:00", Some("America/New_York".into()))
                .resolved_in(&jiff::tz::TimeZone::get("America/New_York").unwrap());
        assert!(zoned("2026-06-02T13:00:00").validate_end(&new_york).is_ok());
        assert!(
            zoned("2026-06-02T15:00:00")
                .validate_end(&new_york)
                .is_err()
        );
        // Unresolved: an offset counts its own clock under the same named zone,
        // never pairs with a floating clock, and a date never pairs with time.
        let custom = |value: &str| EventTime::from_observed(value, Some("Custom/Office".into()));
        assert!(
            time("2026-06-02T12:00:00Z")
                .validate_end(&custom("2026-06-02T13:00:00"))
                .is_err()
        );
        assert!(
            custom("2026-06-02T12:00:00+05:00")
                .validate_end(&custom("2026-06-02T12:30:00"))
                .is_ok()
        );
        assert!(
            custom("2026-06-02T12:00:00+05:00")
                .validate_end(&custom("2026-06-02T11:30:00"))
                .is_err()
        );
        assert!(
            time("2026-06-02T12:00:00Z")
                .validate_end(&time("2026-06-02T13:00:00"))
                .is_err()
        );
        assert!(
            time("2026-06-02")
                .validate_end(&zoned("2026-06-03T00:00:00"))
                .is_err()
        );
        // A zone change reinterprets the clock; the same zone keeps the instant.
        assert_eq!(
            second_pass
                .clone()
                .with_timezone(Some("Europe/Oslo".into())),
            second_pass
        );
        assert_eq!(
            second_pass
                .clone()
                .with_timezone(Some("UTC".into()))
                .resolved_instant(),
            None
        );
        assert_eq!(
            second_pass.clone().without_resolution().resolved_instant(),
            None
        );
        assert_eq!(second_pass.instant(), None);
    }

    #[test]
    fn range_excludes_resolved_zoned_rows_outside_the_window() {
        let oslo = jiff::tz::TimeZone::get("Europe/Oslo").unwrap();
        let range = range();
        let zoned = |value: &str| {
            EventTime::from_observed(value, Some("Europe/Oslo".into())).resolved_in(&oslo)
        };
        let mut event = event("2026-06-01T23:00:00Z", "2026-06-02T01:00:00Z", false);
        // 01:00 to 02:00 Oslo summer time is 23:00 to 00:00 UTC, the day before.
        event.start = zoned("2026-06-02T01:00:00");
        event.end = Some(zoned("2026-06-02T02:00:00"));
        assert!(!range.admits(&event));
        event.end = Some(zoned("2026-06-02T02:30:00"));
        assert!(range.admits(&event));
        // Nobody resolved it: the provider's decision stands.
        event.start = event.start.clone().without_resolution();
        event.end = Some(zoned("2026-06-02T02:00:00").without_resolution());
        assert!(range.admits(&event));
    }

    #[test]
    fn reminder_triggers_have_parsed_timing_and_preserve_broken_observations() {
        let days: ReminderOffset = "-P1D".parse().unwrap();
        let hours: ReminderOffset = "-PT24H".parse().unwrap();
        assert_ne!(days, hours);
        assert_eq!(days.span().get_days(), -1);
        assert_eq!(hours.span().get_hours(), -24);
        assert_eq!(
            ReminderTrigger::relative("-P1D", ReminderRelativeTo::End),
            ReminderTrigger::Relative {
                offset: days,
                relative_to: ReminderRelativeTo::End
            }
        );
        assert!(matches!(
            ReminderTrigger::absolute("2026-06-02T12:00:00Z"),
            ReminderTrigger::Absolute(_)
        ));
        assert!(matches!(
            ReminderTrigger::absolute("broken"),
            ReminderTrigger::Unparsed {
                relative_to: None,
                ..
            }
        ));
        assert!(matches!(
            ReminderTrigger::relative("broken", ReminderRelativeTo::Start),
            ReminderTrigger::Unparsed {
                relative_to: Some(ReminderRelativeTo::Start),
                ..
            }
        ));
    }

    fn time(value: &str) -> EventTime {
        EventTime::from_observed(value.to_string(), None)
    }

    fn event(start: &str, end: &str, expected_all_day: bool) -> CalendarEvent {
        assert_eq!(time(start).is_all_day(), expected_all_day);
        CalendarEvent {
            id: EventId("/cal/one.ics".to_string()),
            calendar_id: CalendarId("/cal/".to_string()),
            native_id: "/cal/one.ics".to_string(),
            uid: None,
            version: None,
            provenance: CalendarProvenance {
                provider: ProtocolKind::CalDav,
                native: "/cal/one.ics".to_string(),
                calendar_native: None,
            },
            title: None,
            description: None,
            location: None,
            start: time(start),
            end: Some(time(end)).filter(|end| !end.value.is_empty()),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            self_response: RsvpStatus::Unknown,
            organizer: None,
            attendees: Vec::new(),
            reminders: Vec::new(),
            recurrence: EventRecurrence::default(),
            html_link: None,
            raw_ical: None,
        }
    }

    fn range() -> RangeWindow {
        EventRange::new(
            CalendarId("/cal/".to_string()),
            time("2026-06-02T00:00:00Z"),
            time("2026-06-03T00:00:00Z"),
            ViewerZone::utc(),
        )
        .window()
        .unwrap()
    }

    #[test]
    fn range_admits_interval_and_instant_boundaries() {
        let range = range();
        for (start, end, admitted) in [
            ("2026-06-01T23:00:00Z", "2026-06-02T01:00:00Z", true),
            ("2026-06-01T23:00:00Z", "2026-06-02T00:00:00Z", false),
            ("2026-06-03T00:00:00Z", "2026-06-03T01:00:00Z", false),
            ("2026-06-02T00:00:00Z", "2026-06-02T00:00:00Z", true),
            ("2026-06-03T00:00:00Z", "2026-06-03T00:00:00Z", false),
            ("2026-06-01T23:59:59Z", "2026-06-01T23:59:59Z", false),
            (
                "2026-06-02T02:00:00+02:00",
                "2026-06-02T02:00:00+02:00",
                true,
            ),
        ] {
            assert_eq!(
                range.admits(&event(start, end, false)),
                admitted,
                "{start} / {end}"
            );
        }
    }

    #[test]
    fn range_retains_provider_timezone_and_unknown_end_decisions() {
        let range = range();
        // A floating row's end may come from civil arithmetic across a
        // transition, so it is never compared; an all-day row with no
        // usable span keeps its provider's decision.
        for (start, end, all_day) in [
            ("2026-06-01T23:30:00", "2026-06-01T23:45:00", false),
            ("2026-06-01T23:00:00Z", "", false),
            ("2026-06-01T23:00:00Z", "unknown", false),
            ("", "", false),
            ("2026-06-01", "2026-06-01", true),
            ("2026-06-01", "", true),
        ] {
            assert!(range.admits(&event(start, end, all_day)), "{start} / {end}");
        }
    }

    #[test]
    fn range_retains_recurring_masters_and_checks_detached_instances() {
        let range = range();
        let mut master = event("2026-05-01T00:00:00Z", "2026-05-01T01:00:00Z", false);
        master.recurrence.rrule = Some("FREQ=DAILY;UNTIL=20260601T233000Z".to_string());
        assert!(range.admits(&master));
        master.recurrence.rrule = None;
        master
            .recurrence
            .rdate
            .push(OccurrenceKey::DateTime("2026-06-02T12:00:00".parse().unwrap()).into());
        assert!(range.admits(&master));
        master.recurrence.rdate.clear();
        master.recurrence.incomplete = true;
        assert!(range.admits(&master));
        master.recurrence.incomplete = false;
        master.recurrence.recurrence_id = Some(OccurrenceKey::DateTime(
            "2026-05-01T00:00:00".parse().unwrap(),
        ));
        assert!(!range.admits(&master));
    }
}
