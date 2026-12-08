# Calendar times, ranges and recurrence

This page covers the shared calendar vocabulary every calendar provider
writes against: parsed event times, the range planning rule and row guard,
recurrence rules and their observed text, recurrence edits, occurrence keys
and calendar rights. Each provider's wire mapping is in its own reference.

## Calendar times and range guard

`EventTime` is immutable parsed state. `EventTimeKind` distinguishes:

- a civil `Date`
- a `Floating` local date-time
- a `Zoned` local date-time with a kept provider timezone
- an `Offset` instant

`parse(value, timezone)` refuses missing or malformed input; `From<Date>`,
`From<DateTime>` and `From<Timestamp>` also construct valid bounds.
`value()` keeps the original spelling, including offset and fractional
precision, and `timezone()` keeps unknown provider TZIDs. `kind()`,
`instant()` and `local_datetime()` read the parsed state without repeating
provider-local shape grammars. A named timezone is an annotation, not proof
that the local time resolves uniquely in an IANA database: parsing never
resolves one.

### Resolved instants

A zoned wall clock can also have the instant it names, attached by the
provider that resolved it:

- **`resolved_in(zone)`**: attaches the compatible resolution (a fold takes
  the earlier pass, a gap moves forward), the RFC 5545 and RFC 8984 rule.
- **`zoned_at(local, zone, at)`**: attaches an instant the provider
  computed, such as a duration end in the second pass of a fall-back hour,
  which its bare wall clock would name as the first.
- **`resolved_instant()`**: that instant, or an explicit offset's.
  `instant()` stays the explicit offset only, the "caller spelled an
  instant" signal writers key on.

Equality includes the attached instant, so the two passes of a repeated hour
are different values. `with_timezone` drops it on a zone change, `converted`
on a date turned timed, and `without_resolution()` strips it for a decision
that must not rest on the provider's zone rules. Which rules a zone name
stands for is the provider's knowledge (the tz database, a Windows name map,
a resource's own VTIMEZONE), which is why the type does not resolve names.

### Observed bounds and validation

`from_observed` also keeps `Unspecified` and `Invalid` observations, so a
consumer can inspect a tombstone or edit metadata on a damaged meeting
without fabricating a time. Writers validate touched bounds; an untouched
malformed bound must not prevent an unrelated scalar patch. Empty-end policy
stays provider-specific.

`validate_end` owns compatible bound shapes and ordering:

- A date-only end is exclusive and must be later than the start, and a date
  never pairs with a timed bound.
- Timed bounds that both name an instant (explicit or attached) are ordered
  by instant and may be equal.
- Without instants, two floating clocks, or two clocks under the same
  unresolved named zone (an explicit offset counting its own), are ordered
  by wall clock.
- An explicit instant never pairs with a floating clock or with a zoned
  clock nobody resolved.
- Local times in different zones nobody resolved are not ordered here: a
  provider resolves the bounds it writes before calling this.

### All-day state

`CalendarEvent::is_all_day()` and `EventCreate::is_all_day()` derive their
answer from the typed start; neither payload stores a sibling flag.
`EventPatch::is_all_day` is an explicit conversion instruction for stored
bounds, including a patch that supplies no new times, not an alternative
type tag. For valid bounds, `EventTime::converted` produces a date for an
all-day conversion, and midnight in its kept timezone (floating when absent)
for a date converted to timed. For `Unspecified` and `Invalid`
observations, it records the requested all-day mode while keeping the
original spelling, timezone and kind, without fabricating a date. A damaged
all-day meeting can therefore stay an all-day row without a usable start;
its bound still fails write validation. Providers keep their conversion
limits, such as Google's requirement for both bounds.

`ReminderTrigger::Relative` has a parsed `ReminderOffset`, whose `span()`
keeps nominal days separate from exact hours. `Absolute` has a `Timestamp`.
Invalid provider triggers stay explicit `Unparsed` observations, so event
detail can report damaged data without inventing or dropping an alarm.

### Event ranges

`EventRange::new(calendar_id, start, end, viewer_zone)` constructs a first
window with no page cursor or result limit, keeping the supplied bounds.
`viewer_zone` is required, because a range is read on the clock of the
person looking at the calendar, as Outlook reads it: a floating 23:30
meeting is on their 23:30 and a June 2 birthday on their June 2. A zone
defaulting to UTC would select floating rows and date or floating bounds
against UTC for every non-UTC viewer. `ViewerZone` (in
`bifrost_types::calendar`) is a tz-database zone with its IANA name, since
protocols name it on the wire; `ViewerZone::utc()` is the explicit UTC
viewer.

`EventRange::window()` is the one planning rule every provider derives its
wire bounds and row guard from, after attaching the instants its own zone
rules give the range's zoned bounds. The resulting `RangeWindow` holds:

- the timed interval `[start, end)` as instants: an offset is itself, a
  zoned bound its resolved instant, a floating bound the viewer's wall
  clock, a date the viewer's start of that day
- the viewer's dates the window covers: the requested dates for a pair of
  dates, otherwise the hull of the dates the viewer's clock reads inside it

A zoned bound nobody resolved, a missing or malformed bound and an end not
after its start are refused (`RangeWindowError`). A pair of dates may have
an empty timed interval when the viewer's zone skipped the date (Samoa's
2011-12-30), which is still a day request.

`RangeWindow::label_cover()` gives viewer-clock wall clocks that cover the
window, for a provider comparing rows by their labels (a JMAP query in the
viewer's `timeZone`):

- The lower label is lowered past any fall-back transition within two days
  after the start (a row ending in the repeated hour reads below the start)
  and past a spring-forward gap just before it (a floating label in the gap
  names a later instant), then by one second for a strict `after`.
- The upper label is raised to the old clock's limit at any transition
  within two days before the end, the end itself included.
- A pair of dates also covers its own midnights.

Two days exceeds the difference between any two tz-database offsets.

### Row guard

`RangeWindow::admits` is the shared defensive guard run after provider
selection. It decides each row by the first rule that applies:

1. A recurring series (a nonempty RRULE or RDATE, or `incomplete`) is kept.
2. A non-recurring all-day row is matched by its date labels against the
   window's dates, since a label means the same day in any zone; one whose
   labels are missing or name no span (deletion evidence) is kept.
3. A timed row is kept unless its start and end both name an instant
   (`resolved_instant`: explicit offsets and provider-resolved zoned
   clocks) in order. Floating rows, unresolved zoned rows, unknown or
   malformed ends and an end before its start are therefore kept.
4. A timed row with two ordered instants is excluded by a window with no
   instant (a skipped date), and otherwise compared by instant: ends are
   exclusive, and a zero-length event at the window start is included while
   one at its end is excluded.

A floating row's end may come from civil arithmetic across a transition,
and UNTIL limits occurrence starts, not their ends. Calendar users expect
matching meetings to stay visible rather than disappear under an incomplete
local comparison. This is a conservative guard, not occurrence expansion or
request validation, so a CalDAV listing fallback can include candidates
whose overlap cannot be established locally.

## Recurrence syntax and observations

`calendar::recurrence` owns `RecurrenceRule`, `RecurrenceUntil`,
`RecurrenceDay`, `RecurrenceEnd`, `RecurrenceEndKind` and
`RecurrenceRuleError`, also exported at the crate root. The private parsed
rule validates RFC 5545 parts, numeric bounds, duplicates, COUNT and UNTIL
exclusion and frequency-dependent BY constraints. UNTIL keeps DATE,
floating DATE-TIME and UTC DATE-TIME separate; BYDAY has a weekday and
optional ordinal. RFC 7529 scale, skip and leap-month syntax and opaque X-
parts are kept, leaving scale support to providers. The parser keeps the
original text and part order.

DTSTART-dependent constraints, such as matching UNTIL's value shape and
timezone to the event start, stay at the event adapter. The one DTSTART
question the type answers is pattern membership:
`RecurrenceRule::admits_start(wall, date_only)` says whether the start (its
wall clock on the series clock) is an occurrence of the rule's pattern, or
`None` where it cannot judge (`BYSETPOS`, `BYWEEKNO`, `RSCALE`, `SKIP`,
extensions, time parts on a date-only start, `BYSECOND=60`).

RFC 5545 section 3.8.5.3 leaves an unsynchronized pair undefined, RFC 8984
adds the start as an extra occurrence, and Graph keeps only the pattern. So
the JMAP, Google and CalDAV writers refuse, as `Request(Malformed)`:

- on the rule, a written rule (create, `Set`, `Rule`) proven not to generate
  the start
- on `start`, a start moved under a kept rule onto a date it does not
  select, unless the stored start was already off the pattern

Graph answers the same two questions with its own predicate over its
compiled pattern (`pattern_may_admit`), with the same refusals.

`EventRecurrence::rrule` keeps observed text, including malformed server
text, because replacing the observation with an always-valid value would
make a malformed rule erase a meeting or block an unrelated scalar edit.
`parsed_rule()` is the interpretation boundary. Graph and JMAP project the
parsed rule into their supported provider vocabulary; CalDAV validates it
before writing RECUR text. Malformed caller rules are request faults; valid
rules a provider cannot express are `Unsupported`. `RangeWindow::admits`
keeps recurring masters without expanding them.

The module also owns the strict RFC 5545 duration split (`RfcDuration`:
nominal days, exact time, a canonical `Display`) and `zoned_end`, which
counts days from the resolved start. Zone lookup and content-line
tokenizing stay with the provider.

### Recurrence patches

`EventPatch::recurrence` is an `Option<RecurrenceEdit>`:

- **absent**: leaves the recurrence alone.
- **`RecurrenceEdit::Clear`**: makes the event a one-off.
- **`RecurrenceEdit::Set`**: writes a schedule.
- **`RecurrenceEdit::Rule`** and **`RecurrenceEdit::End`**: see
  [rule-only and end-only edits](#rule-only-and-end-only-edits).

Clearing is its own operation, never an empty value, because an empty value
is what a read delivers for a one-off, for an occurrence (only
`recurrence_id`), and for a series whose rule the provider could not read
(no rule, `incomplete`, as Graph and its EWS lane deliver an unknown pattern
kind). A consumer copying the event it read into a patch while editing the
title must not turn a meeting series into a one-off; an Outlook user editing
a meeting's title expects its schedule untouched, neither cleared nor
refused. So a `Set` with no rule, no RDATE and no EXDATE is no edit,
whatever `incomplete` and `recurrence_id` say. An editor should leave
`recurrence` out when the user did not touch the schedule.

Every provider applies `EventPatch::without_recurrence_echo` at its update
entry, so its presence checks (is anything changing, which snapshot to
read, whether a move has content) see the real change. It reads a
whole-schedule write only through `EventPatch::recurrence_write`, which
yields `None` for no edit and an empty recurrence for `Clear`; inside a
provider an empty recurrence therefore means "clear". `recurrence_write`
also yields `None` for `Rule` and `End`, so presence checks use
`changes_recurrence`, and those two edits are read as the next section
states.

A `Set` with a rule or dates is a schedule write, and every provider reads
`incomplete` on it. One marked `incomplete` is refused `Unsupported` before
any I/O on Google, CalDAV and JMAP. Graph reads the stored series first and
refuses it unless it matches that series as an echo or an end-only range
edit. Its rule and date lists
are what a read could carry, not what the series holds, so replaying it onto
that series after a repair, or onto another series, would drop what the
read lost. Providers keep their snapshot refusals as well (the body or
object written over may itself hold what the model cannot carry), and
`Clear` stays subject to the refusals a provider makes where removing the
rule would lose data it holds. A provider that replaces a whole recurrence
from its projection refuses to do so over a read that dropped anything.

### Rule-only and end-only edits

`RecurrenceEdit::Rule(RecurrenceRule)` replaces the series' rule (its end
included) with one the user built and keeps every stored RDATE and EXDATE
as stored.
`RecurrenceEdit::End(RecurrenceEnd)` changes only how the stored rule
terminates, keeping its pattern, anchor and dates. Neither restates dates,
so neither can drop what a read lost, and both work on a series read
`incomplete`: an Outlook user who changes when a series repeats, or when it
stops, expects cancelled meetings to stay cancelled and added ones to stay
added, shown here or not.

They are two operations rather than one inferred from a rule's text because
the intents differ. An end-only edit inferred from a restated rule would
compile the old, possibly lossy, projection over a pattern changed since the
read, and an authored replacement equal but for its end would silently keep
a stored pattern. `RecurrenceEnd` is opaque (`never`, `count`, `until`),
each constructor round-tripping through the RRULE parser, so a `COUNT` past
`i32::MAX` or an out-of-range `UNTIL` cannot be built; `applied_to` is the
shared text-level termination edit. `End` is a rule end: an RDATE after the
cutoff still adds its meeting. `EventPatch::recurrence_write` yields `None`
for both; providers read them through `rule_edit` and `end_edit`, and
`changes_recurrence` is the presence test covering all three writes.

`Rule` is refused `Unsupported` in these cases:

- the stored rule part is beyond the shared model:

  | Provider | Beyond the model |
  |---|---|
  | Google | any recurrence line other than at most one RRULE and recognizable RDATE and EXDATE lines |
  | CalDAV | a second RRULE or an EXRULE |
  | JMAP | several rules, or `excludedRecurrenceRules` that is neither absent, `null` nor empty ([JMAP's exact conditions](../jmap/calendar-contacts.md)) |

- edited occurrences would be orphaned (CalDAV override VEVENTs, JMAP
  patched overrides)
- the same patch has `start` or `is_all_day` while stored dates are kept,
  since those are keys on the stored clock

Graph compiles `Rule` as a replacement, never as an echo or range edit.

`End` needs exactly one stored rule and is refused whenever the patch has
`start` or `is_all_day`. It edits the native rule in place (the RRULE value
with its property header kept, the JMAP rule object's `count` or `until`,
Graph's range over its stored pattern), and refuses an `UNTIL` it cannot
put onto the stored clock exactly. JMAP refuses both edits on a row with a
native `recurrenceId`. A provider that has not wired them refuses both
`Unsupported` before any I/O, never reading them as no edit.

### Recurrence on create

Every provider refuses an `EventCreate` whose recurrence is marked
`incomplete` as `Unsupported` before any I/O, even one with no rule and no
dates. An empty marked value is what a keyless occurrence, a Graph series
whose pattern could not be read, and a JMAP series whose only override key
was dropped all deliver, and create has no stored schedule to keep. An
Outlook user copying a meeting series expects the copy to repeat as the
original does or to be told it cannot, never a copy on a different schedule
or a silent one-off. A caller copying one occurrence as a standalone event
sends a fresh recurrence.

An unmarked recurrence is what the read reports it had, not a whole-series
clone. Edited occurrences (CalDAV override VEVENTs, JMAP patched overrides)
are not in the create payload, and a reader loss the provider does not
report is not caught.

`incomplete` means the shown schedule may not be the series' real one: a
date dropped or aliased, a rule not read exactly (Graph's inexact or
unknown pattern), or a rule line the model has no room for. Google and
CalDAV mark a second RRULE and an EXRULE so; JMAP refuses the whole row on
the same shapes, and Graph holds one
pattern per series.

### Recurrence date keys

`EventRecurrence::rdate`, `exdate` and `recurrence_id` are typed keys
(`OccurrenceKey`: a date or a wall clock; `RecurrenceDate` adds an RDATE
`Period`), in one syntax and on one clock for every provider: an
occurrence's original start as a local date-time on the series clock, or a
bare date for an all-day occurrence. The series clock
(`SeriesClock::of_start`) is the zone the series' start names, else the
start's own numeric offset for a zoneless explicit instant, else floating. A
key's spelling is `EventTime`'s (`2026-06-03`, `2026-06-03T09:00:00`).

A wall clock follows the series as RRULE expansion does, where an instant
would stop matching once the series moved zone; JSCalendar keys its
overrides the same way. On an occurrence row `recurrence_id` is on its
series' clock, not on its own start's.

Each provider converts at its edge through `calendar::recurrence_dates`:

| Line value | Key |
|---|---|
| in the series' own zone | its written wall clock, unresolved, so a zone only a VTIMEZONE defines still reads |
| in UTC or another zone | through its instant, accepted only when the series clock's wall clock names that instant back; the second pass of a fall-back hour has no key |
| floating | series-local |
| date | a date |
| RDATE period | both ends kept; an exact duration, or a nominal one on the series' own or a floating clock, is kept as written; a nominal duration on another resolved clock becomes its end |

The writers convert from the clock the caller's start names to the clock
the provider writes the start in (`SeriesClock::rekey`). CalDAV spells the
result with `TZID=`, a `Z`, or `VALUE=DATE` or `VALUE=PERIOD` as that clock
needs. Only RDATE accepts periods; the shared writer refuses an EXDATE
period because a reader would discard it, leaving the excluded meeting
visible after sync.

A value that cannot be put on the series clock is dropped and
`EventRecurrence::incomplete` is set, as it is when two explicit keys name
one instant (`aliased_keys`: a spring-forward gap time and the time after
the gap). The date lists are then partial and the source is authoritative,
and `RangeWindow::admits` keeps such a series rather than prune it on a
master that may have lost the very RDATE that put it in the window. Nothing
is guessed. A consumer expanding `rrule` must match generated slots against
keys on the same clock.

### Fixed-offset starts

When CalDAV or JMAP writes a zoneless explicit-offset start, it uses UTC if
the rule is absent or `rule_survives_rekey` proves the rule expands alike in
UTC, as defined by `RecurrenceRule::expands_alike_after_shift`. Moving a
Monday `00:30+01:00` start to Sunday `23:30Z` with `BYDAY=MO`, for example,
would generate Monday nights. If the proof fails, the writer keeps the
caller's wall clock and offset in a named fixed zone, so a copied series
keeps its meeting times and weekdays:

- Both use a verified whole-hour `Etc/GMT` name (`Etc/GMT-1` for +01:00).
- CalDAV writes a single-offset VTIMEZONE, and uses a resource-local
  `Bifrost-Fixed-N` name for fractional offsets or conflicting definitions.
- JMAP returns `Unsupported` if the fallback needs an offset with no
  supported fixed zone, including a fractional offset.

Recurrence keys follow the selected start clock. CalDAV converts a supplied
local DATE-TIME `UNTIL` for a timed fixed-zone start to UTC using that
zone; JMAP renders a supplied UTC cutoff as a local time on the selected
clock. Read-back has a generated `Etc/GMT` zone by name.

CalDAV reads a start or end under a zone the tz database does not know,
which the resource defines with one constant offset (its own
`Bifrost-Fixed-N`, or another client's custom fixed zone), back as the
zoneless offset time it means, so a copy built from the read-back fields
keeps its times and weekdays. A tz-database name the resource redefines
with one constant offset the tz database does not keep from the bound
onward (a single-offset `Europe/Oslo` block) reads back the same way. An
offset echo of the same wall time and instant keeps a stored fixed zone.
The provider references describe the rules for moving a start while keeping
stored recurrence.

### Occurrence identity

`recurrence_id` is read-side identity: no create writes it, because a
created event is standalone, so a copied occurrence row becomes its own
event. A CalDAV resource holding only overrides is keyed on the one basis
they all state (one clock, one value type); overrides stating different
bases fail the resource, as an unkeyable one does.

Graph's EWS public-folder lane reads the recurring master for each expanded
instance through `RecurringMasterItemId`. It keys `OriginalStart` on the
master's `StartTimeZone`, using the date there for an all-day master and the
wall clock there for a timed master. If the master is missing, access is
denied, or its zone or all-day mode cannot be read, the lane delivers the
instance without a `recurrence_id` and sets `recurrence.incomplete`.

A stored JMAP split-off's midnight `recurrenceId` is typed by the row's own
`showWithoutTime` (a date when the row is all-day), so a split-off whose
all-day mode differs from its series' gets the other key type than the
series slot. The series mode is not recoverable: JMAP Calendars draft-26
section 1.4.1 lets same-`uid` objects share an account only when each has a
distinct non-null `recurrenceId`, so a stored split-off never has its base
in the account (with the base present, the edit is a patched override, typed
by the base's mode). Sibling split-offs each describe their own mode, and
`recurrenceIdTimeZone` supplies only the clock. Dropping every midnight key
instead would unmatch the common all-day split-off.

## Attendee and organizer addresses

`EventAttendee::address` and `EventOrganizer::address` are a
`CalendarAddress`: the scheduling identity, where invitations and replies for
that calendar user are routed. `Email` is a mailbox without the `mailto:`
scheme; `Uri` is any other scheduling URI (`urn:uuid:`, `sip:`, `tel:`, ...)
in the provider's spelling. An Outlook user expects such an attendee listed
with name and response and removable like any other, never treated as a mail
address, and never re-routed to a contact mailbox the provider stores beside
it, so a provider projects the scheduling address itself and carries no
separate contact email. `email()` is the scheduling mailbox or `None`;
`as_str()` is the text for display and search.

`is_scheduling_uri` is the check every writer applies to a `Uri` before
sending it: an RFC 3986 scheme, a non-empty remainder of unreserved, reserved
and well-formed percent-encoded octets, brackets only as one IP-literal host
after `//` and optional userinfo, at most one `#`, and never `mailto:` (that
is `Email`). It is a syntax screen, not a full RFC 3986 parser. Providers that route to
mailboxes only (Graph, Google) refuse a write carrying a `Uri` attendee as
`Unsupported` before any request: dropping the row would report success for
a different guest list, and inventing a mailbox would invite someone else.

An event copied from a read (an `EventCreate` built from a `CalendarEvent`)
keeps every attendee's routing but not every stored byte, by decision. A
contact email a provider stores beside a non-mailbox URI is not carried: it
is not shown, nothing establishes it as an equivalent destination, and a
copy must keep scheduling the URI. A `mailto:` with RFC 6068 header fields
(`?subject=`) projects as its one mailbox and a copy writes the bare
`mailto:`: the fields are composition hints, not who is invited, and
projecting the whole URI as `Uri` would make mailbox-only providers refuse an
ordinary mailbox attendee. Neither loss is worth a shared field.

## Attendee roles

`AttendeeRole::Informational` is a recipient copied for information only
(JSCalendar `informational`, iCalendar `ROLE=NON-PARTICIPANT` on a person or
group): they receive the meeting but are not asked to attend or reply. An
Outlook user copying a meeting expects such a recipient to stay a copy rather
than start being asked to RSVP, so the role is shared rather than projected
as Optional. JMAP writes it as `informational` with `expectReply: false`;
CalDAV as `CUTYPE=INDIVIDUAL;ROLE=NON-PARTICIPANT;RSVP=FALSE` (keeping a
stored `GROUP`). A bare `NON-PARTICIPANT`, which Outlook, Exchange and
earlier bifrost writes use for rooms, still reads as `Resource`, and
`Resource` now writes `CUTYPE=RESOURCE` beside it. Graph and Google have no
such role and never read one: a create writes it as optional, keeping the
recipient on a copied invitation, and an attendee edit carrying it is refused
as `Unsupported` before any request, since writing optional would report a
change the organizer asked for as saved while the attendee is still asked to
attend.

## Calendar rights

`Calendar::can_create_events`, `can_update_events` and `can_delete_events`
are rights over the calendar's events. A provider's right to delete or
rename the calendar itself (JMAP `mayDelete`) is a different permission and
is never mapped onto them: a writer share that cannot delete the calendar
can still delete meetings in it, which is what an Outlook user who can edit
a team calendar expects.
