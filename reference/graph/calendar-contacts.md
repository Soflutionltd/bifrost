# bifrost-graph calendars and contacts

This page covers the typed REST calendar and contact doors: how events and
their recurrence are read, the recurrence and time rules every event write
follows, event identity, versions and deletes, event search, and the contact
field mapping, photos, moves and deletes. Public calendars and contact books
over EWS are on [public-folders.md](public-folders.md). Shared recurrence
grammar and calendar time types are in
[types/calendar.md "Recurrence syntax and observations"](../types/calendar.md#recurrence-syntax-and-observations)
and [types/calendar.md "Calendar times and range guard"](../types/calendar.md#calendar-times-and-range-guard).

Code layout: `calendar/wire.rs` owns the JSON DTOs, `calendar/time_zone.rs`
the Windows and IANA table and zone lookup, `calendar/recurrence.rs` the
`patternedRecurrence` projection; `calendar.rs` owns operations and error
classification. The recurrence codec takes validity and typed `BYDAY` and
`UNTIL` from `bifrost_types::RecurrenceRule` and decides only Graph
expressibility and DTSTART anchoring. A trailing empty RRULE part is
malformed; a leap-second `UNTIL` is valid syntax but `Unsupported`.

## Reading events

Reads send `Prefer: outlook.timezone="UTC"`. Calendar `color` is a provider
token and is not projected. `responseStatus` maps to `self_response`.

### Recurrence read

Graph's daily, weekly, monthly and yearly patterns map to an RRULE. One set
of readers, shared with the write path's admission check, reads each field
the way Graph holds it: weekday, `index` and `firstDayOfWeek` names in any
case, an absent relative `index` as Graph's default `first` (`BYSETPOS=1`),
an EWS yearly pattern (no `Interval`) as interval one, an EWS range end with a
zone suffix by its leading date. A field that still cannot be read (an
unknown name, a missing or out-of-range day or month, an interval or count
outside 1 to `i32::MAX`, an unparseable or missing end, an unknown range) is
left out, so the rule falls back to what RFC 5545 takes from `DTSTART`, still
parses under the shared grammar, and is marked `incomplete`.

An absolute day 29 to 31 that some month of the pattern lacks reads as
`BYMONTHDAY=28,..,N;BYSETPOS=-1`, since Exchange places it on the month's
last day where `BYMONTHDAY=N` would skip the month. A weekly pattern with an
interval above one has `WKST` from `firstDayOfWeek` (Sunday when absent).

A row is a series, never a one-off, whenever Graph says it recurs, even when
nothing can be written from it. The REST lane selects Graph's `type` beside
`recurrence` for that:

| Row | Delivered as |
|---|---|
| Recurrence present, pattern or pattern kind absent or unknown | no rule, `incomplete` |
| `type` `seriesMaster` with absent or null `recurrence` | no rule, `incomplete`, on its series clock |
| `type` `occurrence` or `exception` without a readable `originalStart` | keyless, `incomplete` |
| EWS: unknown or missing pattern, empty `Recurrence`, `RecurringMaster` without `Recurrence` | no rule, `incomplete` |
| EWS: missing or unknown range | unknown end, never a failed row |

Without a recognised `type` (a page link minted before `type` was selected)
the recurrence object and `originalStart` decide. The writer classifies the
fetched row the same way. An Outlook user expects a meeting Graph returned
oddly still shown as recurring.

### Series and occurrence keys

REST occurrences and exceptions use `seriesMasterId` as `uid`; masters and
singles use their own id. The row's own id still routes reads and writes, and
`recurrence_id` identifies the original slot, so consumers match the series by
UID and a moved meeting replaces its slot. Without a master id the instance
stays visible with no UID and `incomplete`.

`originalStart` becomes `recurrence_id` on the series clock (see
[types/calendar.md "Recurrence date keys"](../types/calendar.md#recurrence-date-keys)).
A timed master is projected in its series zone, not on the UTC clock the
`Prefer` spells it in: `start` and `end` become wall clocks in the range's
`recurrenceTimeZone`, else `originalStartTimeZone`, the first that resolves,
named by IANA id with the instant. On UTC the rule would expand an hour off
across DST and on the wrong weekday near midnight, so an exception would
neither replace nor cancel its slot. A master whose zones all fail stays as
read. A timed occurrence keys on `originalStartTimeZone`, else its start's
clock (UTC under the `Prefer`; on the Search path, which sends no `Prefer`,
the zone Graph sent); an all-day occurrence is the date of its original
start in
`originalStartTimeZone`, since in UTC a midnight east of UTC names the day
before. An instant with no key leaves `recurrence_id` absent with a warning.

Accepted limit: a master whose resolvable `recurrenceTimeZone` differs from
its `originalStartTimeZone` expands on the range zone while its occurrences
key on the creation zone. Which clock Exchange expands such a series on is
unverified, so reading the master per occurrence would buy agreement with a
guess.

### Range reads

A range is read on the viewer's clock (`EventRange::window`, planned in
`graph_range_window`): a floating or date bound is the viewer's wall clock
or start of day, a zoned bound resolves in its zone (Windows names included),
and an unresolvable one is `Request(InvalidArgument)` before any request. The
REST `calendarView` receives the window's instants in UTC, since Graph reads a
zoneless bound as UTC.

The page cursor (`paging::encode_bound_link_cursor`) stores the next link
with the calendar id and both UTC bounds as sent. The link holds the first
request's calendar and interval, so a cursor reused under another week,
viewer zone or calendar is refused with `invalid_page_cursor`, the restart
signal an Outlook user flipping weeks expects. The viewer zone acts only
through the bounds; the page size is not bound, since `$top` is in the link.

Accepted limit: only the timed window is sent, so an all-day row in a
calendar kept far from the viewer's zone can fall outside a query for its own
date. Graph's all-day selection basis is not established, and the REST
projection takes all-day dates from the UTC clock, so the covering query
bifrost-google uses is not available; the viewer's own zone selects exactly.

## Recurrence writes

Outbound recurrence is refused, never degraded, on create and patch: a
dropped rule writes a one-off and a dropped part a different series.

| Input | Classification |
|---|---|
| Not an RRULE: no `FREQ`, unknown frequency, unknown, repeated or `NAME=VALUE`-less part, both `COUNT` and `UNTIL`, non-weekday `WKST`, `COUNT` outside 1 to 2^31-1 | `Request(Malformed)` on `recurrence.rrule` |
| Start not beginning with a date | `Request(Malformed)` on `start` |
| Sub-daily frequency | `Unsupported` |
| `BYMONTHDAY` from month end other than a lone `-1`; several ordinal `BYDAY`; `BYSETPOS` outside 1 to 4 or -1 | `Unsupported` |
| A part Graph would ignore for the pattern (`BYDAY` or `BYSETPOS` on an absolute pattern, `BYMONTH` except yearly) or has no field for | `Unsupported` |
| `RDATE`, `EXDATE` | `Unsupported`: no carrier for extra dates, and an exclusion is a separate deletion one write cannot do |
| Absolute series reaching a month without its day, within its `COUNT` or `UNTIL` | `Unsupported`: RFC 5545 skips the date, Graph moves it to the last day, adding occurrences |

Only months the series visits count, so the 31st every sixth month from July
is written. Month-end forms mean Graph's placement and are written: the clamp
`BYMONTHDAY=28,..,N;BYSETPOS=-1` as day N, a lone `BYMONTHDAY=-1` as the
longest day (31 monthly, the named month's longest yearly; February 29th,
which Exchange places on the 28th in a common year), because a user picking
"last day of the month" expects it saved.

Equivalent shapes are rewritten: `DAILY` with `BYDAY` at interval 1, and
every such weekday of each month or year, become weekly; a lone ordinal
weekday becomes a relative pattern's index; values RFC 5545 takes from
`DTSTART` come from the event start; a timed `UNTIL` becomes an inclusive
date by the cutoff rule; `WKST` becomes `firstDayOfWeek` on weekly patterns.
The range `startDate` is the series' local start date.

### Startless edits of a recurring event

A `RecurrenceEdit::Set` with no `start` on an event that already recurs is
decided by its rule text against the rule a consumer reads for the stored
series:

| Rule text | Treatment |
|---|---|
| Equal to the shown rule | echo: the PATCH leaves `recurrence` out, so Graph keeps the series, range start and interval phase included |
| The shown rule with only its range changed (`UNTIL` moved or added, `COUNT` changed or added, a shown end dropped), over an inexact projection | range edit: the stored pattern, range start and zone are sent back with the range rewritten whole |
| Anything else | replacement anchored on the fetched event start |

Equality is structural: parts in any order, `BYDAY` as a set, numbers by
value, `INTERVAL=1` and `WKST=MO` as defaults, no repeated part, and a lone
`BYMONTHDAY=-1` matching any stored absolute day that lands on the last day
of every month it visits. Graph stores the end as a date, so a timed `UNTIL`
matches when the cutoff rule, judged on the series' clock and stored pattern,
lands on the stored end date; it is not an echo where that clock or the
cutoff cannot be determined. An echo of an inexact projection is still an
echo: a client resending what it was shown is not changing the schedule, and
a replacement would overwrite the stored series with the lossy one. An
explicit `INTERVAL=1` counts as a change where the stored interval was
unreadable, and `WKST=MO` likewise on a weekly series not known to run every
week whose week start is not known to be Monday. The echo is recognised
before compiling, both before the fetch (where only a malformed rule is
refused) and after it, since Graph may hold a shape this writer would refuse.
An echo is not checked against the start, so a series Graph holds off its
pattern stays as held. Over an exact projection a range change is an
ordinary replacement. Users editing a series' title expect its schedule
neither rewritten nor refused.

A range edit writes an `endDate` range on the new inclusive end, a `numbered`
range of the new count, or `noEnd`, leaving unused terminal fields out. A
`COUNT` is counted from the kept range start, the origin the shown `COUNT`
was read from. An explicit bound replaces an unreadable stored one. Users
changing when a series ends expect its days kept. A range edit is refused:

- before the stored range start or the event start, or where the stored
  pattern proves the range empty: `Request(Malformed)`;
- where the stored range start is unreadable, an end moved earlier, an end
  is added to a series with no readable `endDate` (Graph returns a
  placeholder `endDate` on other range kinds), there is no datable event
  start, or a timed cutoff cannot be placed: `Unsupported`.

A replacement anchors on the fetched event start, dated in the series zone
under the fetched all-day mode, never on the stored range start, which Graph
may hold earlier; anchoring there would add meetings, push the first out of a
`COUNT`, and take defaults and interval phase from the wrong date. A start
that cannot be dated, including on a series reporting no zone, makes the
replacement `Unsupported`. A master with no stored range or recurrence object
dates its start in `originalStartTimeZone` and writes that zone as
`recurrenceTimeZone`; that needs a reported `isAllDay` and a resolvable zone.
On an event that does not recur yet, a startless rule is `Unsupported`: its
UTC start can sit on a different day than the local one Graph wants.

### All-day civil dates

An all-day series is never dated from its UTC-read start, which need not be
the civil date Graph holds (a UTC+12 calendar's Tuesday reads as Monday). Its
first date is the start read again on its own clock (`read_all_day_clock`:
the event under `Prefer: outlook.timezone` naming its
`originalStartTimeZone`), and its clock is midnight. The read is made only
when the plan consumes the date: a replacement (even one differing only in
its end), a start move judged against the stored start, or an `UNTIL` that
does not move a stored end later and does not already empty the range. An
echo, a clear, and an end edit keeping pattern and range start send no second
read. Planning stops with `PatchPlanError::NeedsCivilStart` and reruns on the
same snapshot once read.

No date results from a failed read, an unresolvable zone, or a range whose
explicit `recurrenceTimeZone` is not the event's own; the write needing it is
then `Unsupported`, asking for a restated start. A read under another change
key is `ConcurrencyConflict`; a failed read keeps its own error. Exchange is
assumed to keep all-day dates in the creation zone.

### Moving the start

A patch moving `start` on a recurring event without restating the rule
resends the event's own recurrence with the range start moved along. A patch
`start` equal to the start the read shows for the fetched row (`EventTime`
equality: value, zone and instant), in the stored mode, is a copied read and
moves nothing: the range is not re-dated, a restated rule is matched as a
startless one, and a replacement anchors on the stored start. Re-dating would
discard a range Graph holds earlier than the first meeting.

On an event that already recurs, a patch `start` is dated in the series zone
(the range's `recurrenceTimeZone`, else `originalStartTimeZone`), not its
own: a start read back under the UTC `Prefer` is spelled in UTC, and Monday
00:30 in Oslo is Sunday in UTC. An all-day start keeps its civil date; a timed
one becomes an instant dated in the series zone. That zone is written as
`recurrenceTimeZone` (an explicit one as Graph spelled it; one inferred from
`originalStartTimeZone` only when it resolves, so a
`tzone://Microsoft/Custom` marker never becomes a range zone). A rule
restated without a `start` sends back only a range zone Graph already holds.
A series reporting neither zone anchors on the start's own date with no range
zone. The patch is `Unsupported` where the date cannot be determined: an
unresolvable series zone (unless the start is a wall clock in that zone), an
unresolvable start zone, or a wall clock a DST fold or gap places on two
dates. A create, and a patch on an event that does not recur yet, anchor on
the start's own date and send no range zone.

### The UNTIL cutoff

Graph's `endDate` admits its whole day. A timed `UNTIL` (UTC, or floating and
read as a wall clock in the series zone) ends the range on its date in the
series zone when that date's occurrence starts at or before the cutoff, else
on the day before: a daily 10:00 meeting cut at 09:00 does not gain its last
day. The series' time of day is the start's clock in the series zone
(midnight all-day; a startless rule reads the fetched start). A UTC cutoff is
compared as an instant against every DST reading of the occurrence. A cutoff
date the pattern cannot select stands. A DATE `UNTIL` admits its whole day.
The write is `Unsupported` where the answer is not determinable: an
unreadable start clock, a DST fold on both sides of the cutoff, a DST gap
skipping the clock, a UTC cutoff in an unresolvable zone, or a UTC cutoff a
DST rollback across midnight leaves inside a repeated day.

### Ranges and the start

A range is never written ending before it starts and never repaired by
moving a bound, since either repair writes a series nobody asked for:

| Case | Classification |
|---|---|
| Created or restated end, by the cutoff rule, before the range start (a cutoff before the first occurrence's time on the start date included) | `Request(Malformed)` on `recurrence.rrule` |
| Written rule whose event start is a date the pattern cannot select (`FREQ=WEEKLY;BYDAY=MO` from a Tuesday) | `Request(Malformed)` on `recurrence.rrule` |
| Start-only move onto a date the kept pattern cannot select, from a stored start that was on the pattern | `Request(Malformed)` on `start` |
| Same, stored start not datable | `Unsupported` (restate the recurrence) |
| New rule whose ordered range holds no date the pattern can select | `Unsupported` |
| Start-only move emptying a stored `endDate` range, or past its stored end | `Request(Malformed)` on `start` |

An end before the start is refused first. The off-pattern start check matches
every provider (`RecurrenceRule::admits_start`): Graph's first occurrence is
the first pattern date on or after `startDate`, so the meeting on the start
would be dropped, and moving the start onto the pattern writes a start nobody
asked for. The event start is the request's `start`, or for a startless
replacement the fetched start it anchors on. A start-only move is judged
against the stored event start (the first meeting, or its civil date
all-day), not `range.startDate`. An empty range is refused because Outlook
refuses a recurrence with no occurrence, and RFC 5545 counts the start as an
instance Graph cannot hold. Both checks ignore the interval and
`firstDayOfWeek`, which only remove dates (for emptiness, a range empty only
by interval phase is written, since Graph leaves that phase open). An end on
the start date is valid when that date can occur; a stored end or pattern
this crate cannot read is sent back unchecked.

### Recurrence edit variants

| Edit | Behaviour |
|---|---|
| `Set` with a rule | as above |
| `Set` with no rule and no dates (how an unreadable pattern is delivered) | a copied read; the series is left alone, so a title edit never makes a one-off |
| `Set` marked `incomplete` | honoured as the echo or range edit it is; one that would replace is `Unsupported`, since it would write the lossy rule over whatever series the patch lands on |
| `Rule` | compiled through the replacement path even when equal to the projection, anchored like a replacement `Set` |
| `End` | needs a stored pattern and range, refuses any `start` or `is_all_day` (even a copy), and writes the stored pattern, range start and zone with only the range kind and terminal fields replaced, a timed cutoff under the cutoff rule |
| `Clear` | `"recurrence": null` |

`Rule` and `End` use the schedule update's `If-Match` guard. Any rule or
`Clear` on a row the fetch classifies as an occurrence or exception is
`Unsupported` before the write: the schedule belongs to the master, and a user
editing one meeting expects only that meeting touched. A create has no stored
series to echo, so `create` refuses a recurrence marked `incomplete` before
any request, even with no rule (see
[types/calendar.md "Recurrence on create"](../types/calendar.md#recurrence-on-create)).

## Event times on write

Outbound zones map through a conservative IANA to Windows table, refused
before the payload by what the refusal is about: an IANA-shaped id (with a
slash) missing from the table is `Unsupported`, since it may be a real zone;
a slash-free multi-word value passes as a Windows id; anything else (`"foo"`,
`""`) is `Request(Malformed)` on `start.timezone` or `end.timezone`.

The read shows an empty `start` for "Graph did not say" (a delta tombstone, a
null `dateTime`), and a read-modify-write consumer echoes it back; a missing
`end` projects as `None`. `reject_unusable_write_times` runs first in
`create` and `update`: an empty or whitespace `start` is `Request(Malformed)`
on `start`; an empty `end` on a create is `Unsupported` (no end is invented);
an empty `end` on a patch is dropped before it can feed the all-day inference,
leaving the stored end alone.

Malformed bounds and incompatible or reversed pairs are refused through
shared validation, each bound resolved in its zone (floating in UTC) so the
pair orders by instant. A timed bound whose instant its wall clock does not
resolve to in the zone it goes out in (the Windows name read through its
canonical IANA row), such as the second pass of a fall-back hour, is
`Unsupported`: a Graph `dateTime` names that wall clock's earlier hour.

### Copied bounds

On an update the refusal above runs after the fetch, because a bound that
copies the read (equal to the read's value, instant included, in the stored
mode) is left off the wire (`drop_unwritable_echoes`) when the outgoing
`If-Match` names that fetch. Every copied timed bound is dropped, not only
one in a fall-back hour: a one-off is shown on the UTC clock, and writing a
full copy back would send `timeZone: UTC` and rezone the event. A user
renaming a meeting expects its time and zone kept. An edited bound beside a
copy goes alone. The dropped start still informs recurrence: an echoed rule
stays an echo, a master replacement with no stored anchor dates from it, and
a one-off gaining a rule from it is dated in `originalStartTimeZone` (written
as `recurrenceTimeZone`, `Unsupported` when unresolvable), so a 09:00 New York
meeting made weekly stays at 09:00 New York. Under a version naming the
fetch, a body left empty sends no PATCH.

### All-day mode

A patch's requested mode is its explicit `is_all_day`, else the kind of its
supplied start, else of its non-empty end. A patch with both bounds sends the
mode as `isAllDay`. A patch with fewer is `Unsupported` when its mode differs
from the stored `isAllDay` (absent read as timed): Graph needs an all-day
event's bounds at midnight in one zone and a timed one's clocks stated, and
filling the other bound from a UTC-projected read would choose a zone, span
and anchor nobody chose. A partial patch in the stored mode sends no
`isAllDay`, so a conversion made since the fetch is not undone by a flag
alone; a startless recurrence replacement is therefore always in the stored
mode.

A patch with exactly one all-day bound in the stored mode, under an
`If-Match` naming the fetch and with no recurrence change, is completed with
the other bound as read (`complete_one_all_day_bound`) and then follows the
copy rules, so a user dragging only the last day of a multi-day event keeps
its first. A lone bound on a zone other than the event's own, or any other
one-bound all-day patch, stays `Unsupported` (send both bounds). When every
supplied all-day bound copies the read in the same mode, the bounds stay off
the wire. Adding a rule to a one-off from its read copy anchors on its stored
civil start.

A pair mixing a copied all-day bound with an edit reads the event again with
`read_all_day_clock`. The copied bound keeps its civil date at midnight in
that zone; an all-day edit uses the named date at midnight there; a timed edit
keeps its time and zone and decides the mode when `is_all_day` is omitted.
Ordering and recurrence planning use these bounds. The mixed pair is
`Unsupported` before the PATCH with no usable zone, a zone that cannot be
written under its own name, a second read naming a different event or mode,
mismatched zones, or a copied bound without a proven civil midnight; a
different change key is `ConcurrencyConflict` and a missing usable key
`Protocol(MissingField)`.

A timed patch with one bound is ordered against the other as fetched, by the
instant the sent value names on the wire; an inversion is
`Request(Malformed)`. That check, like dropping copied bounds, runs only when
the outgoing `If-Match` names the fetch (no caller version and a usable
fetched change key, or a caller version equal to it), so a stale caller
version is reported as a conflict; and only when both instants are
established, leaving DST folds and unmapped zones to Graph. Graph and EWS
reads keep provider zone names, while writers consume the shared parsed clock.

## Event identity, versions and deletes

Event ids embed the calendar (`{calendar}::{event}`); Search API hits use the
`$mailbox` sentinel routed through `/me/events/{id}`. An `EventId` without
the separator was never minted here, so `split_event_id` refuses it as
`Request(Malformed)` on `event`. A server-derived organizer, a
non-`Confirmed` status, an attendee whose `CalendarAddress` is a non-mailbox
`Uri` (Graph invites SMTP mailboxes only; dropping the row or inventing a
mailbox would change the guest list, so it is refused before any request) and
an RSVP value Graph has no action for are `Unsupported`; RSVP uses `accept`, `decline` and `tentativelyAccept`.
Updates send sparse PATCH, scalar clears as null; an empty attendee list is
sent as `[]` and clears attendees.

Contact and calendar patches accept `expected_version`. A read-minted Graph
ETag of the matching object type goes out verbatim as `If-Match`, and a 412
is `ConcurrencyConflict`; wrong-protocol and wrong-type versions are
`Unsupported` before I/O. Admission precedes the contact validator read and
the event recurrence read; a declaration omitting the specific update door
refuses a caller version before I/O.

Calendar update still reads the event for recurrence serialization but never
substitutes that read's change key for a caller token; its read failure is
attributed to `EventUpdate`. Without a version, the fetched change key, when
usable (non-empty, only bytes an entity tag admits), goes out as
`W/"<changeKey>"`; it guards only the interval since that read. Without a
usable key, a patch touching the schedule (a start, a non-empty end, a
recurrence write) is `Protocol(MissingField)`, `Unsent`, before the PATCH:
its body is decided by the fetch, and unguarded a delegate's change would be
overwritten or taken as already done. A metadata-only patch reads nothing
from the fetch and goes out unconditionally.

`contact_delete_if_version` and `event_delete_if_version` send the caller
ETag without fetching. The versionless doors delete by identity, the read
only lending a guard:

| Read result | Delete |
|---|---|
| No change key or `@odata.etag` (absent or empty) | plain DELETE: a user deleting a meeting expects it gone, and a refusal over a validator never sent would leave no way to delete it |
| Present but not a usable entity tag | `Protocol(MissingField)`, `Unsent` |
| Usable | sent as `If-Match` |
| 404 on the read or the DELETE | `NotFound(Event)` or `NotFound(Contact)`, scoped to the subject |

A subject vanishing between the legs answers like one gone before the call,
per the shared absent-subject policy: the consumer removes it from view when
`permits_absence_inference` holds, while `Ok(())` would claim this call
deleted it. Mailbox-level 404s Graph identifies keep their classification.

## Event search

Event search uses the Graph Search API for unscoped, non-blank,
default-mailbox queries, else a local filter. `include_cancelled` (default
false) is applied client-side on both lanes from the selected `isCancelled`.
The Search API cursor advances by the raw wire hit count, so dropped hits are
not re-read, and `estimated_total` is `None` so the filter cannot over-count.
Both cursors bind the calendar id or its absence, the query verbatim and
`include_cancelled`; other criteria, a malformed cursor or another account's
are `invalid_page_cursor` before I/O, and a Search API position is served
only where a first page would take the Search API. A user who edits the
search or switches calendar expects the list to restart. A Search API page
with no raw hits that still reports `moreResultsAvailable` cannot advance, so
it fails as `Protocol(ContractViolation)` rather than ending as exhausted;
pages already returned stay valid.

## Contacts

### Field mapping

Contact writes are validated whole before any I/O by one mapper shared by
create and update (`map_graph_fields`):

| Card field | Graph slot | Capacity |
|---|---|---|
| Phone, unlabelled or `work` / `business` | `businessPhones` | list |
| Phone `home` | `homePhones` | list |
| Phone `mobile` | `mobilePhone` | one |
| Address `home` | `homeAddress` | one |
| Address `work` / `business` | `businessAddress` | one |
| Address unlabelled or `other` | `otherAddress` | one |
| Organization | `companyName` + `jobTitle` | one |

Anything else (a second value for a single slot, a second organization, a
`fax`, `pager` or custom label, a primary flag, a `formatted` address) is
`Unsupported` with `UnsupportedReason::DataRepresentation` and
`AccountError::field_violations` naming every offending position at once;
only values accepted for a slot count toward its capacity. A user whose
second mobile vanished on save is worse off than one told Exchange holds one.
A card read from Graph writes back cleanly: the reader emits only accepted
labels, one value per slot and no primary flag; a cached card carrying a
primary flag is refused until re-read.

A job title with no company projects one organization with an empty name;
writing it back leaves the company unset and keeps the title. `photo_url` has
no carrier, so setting or clearing it is a `PhotoUrl` / `Unwritable`
violation. `contact_create_preflight` runs the create's preparation
(`prepare_create`: the public refusal, then `map_graph_fields`) and sends
nothing, so a copy flow sees the same refusal. Updates emit `null` or `[]`
for emptied buckets.

`ContactEmail.kind` maps to and from Graph `emailAddress.name`, which is a
display name, not a type: Graph contacts have no per-address type. The round
trip is lossless, but a consumer must not read `kind` as work or home, and a
`kind` it writes shows as the address display name in Outlook.

### Photos

Only REST `contact_get` reads the photo: after the card it GETs
`.../contacts/{id}/photo/$value`.

| Answer | `ContactPhotoState` |
|---|---|
| 404 (no photo, or the contact deleted between the GETs) | `Absent` |
| 200, non-empty body, declared type absent or `image/` | `Present` (bytes not decoded) |
| Any other failure or non-image success | `Unavailable` |

The card still opens with `Unavailable`: a user expects the card during a
photo outage, and `Absent` would tell an upload verifier the photo is gone
when it is unknown. The failure is logged with kind, message key and
retryability, without contact ids, URLs or response text. Lists, searches
and public cards report `NotRead`; etag reads ahead of an update or delete
skip the photo.

A `ContactPatch::photo` upload PUTs the bytes as `image/jpeg`, the only type
Graph documents. Non-JPEG bytes (by start-of-image signature), more than
4 MB, a removal (Graph documents deletion for users and groups, not
contacts), or a photo with `expected_version` (the PUT has no documented
`If-Match`) are `Photo` violations before I/O. The photo leg runs last on the
final id: move, fields, photo. A photo-only edit is the PUT alone.

### Updates and moves

A patch with `address_book_id` moves the contact (`move_contact`). Graph has
no contact move action, so the move is a PATCH of `parentFolderId` alone:

1. Read the source (failures attributed to `ContactUpdate`). If its parent is
   the destination, no move is sent and field edits go under the caller's
   version or the read's etag; with neither the edit is refused unsent. With
   nothing to write and no version it is done; with a version the PATCH is
   still sent so the version reaches a native precondition.
2. Resolve the synthetic `contacts` destination to the real default folder
   through a top-level folder's `parentFolderId`, else a default-book
   contact's; with neither, `Unsupported` before any write.
3. PATCH under the caller's version or the read's etag, `ReplayPolicy::Never`,
   since a move can change the id. The answer must name the destination as
   parent: the source parent back for the same id is
   `Protocol(ContractViolation)` (it did not move); anything else is
   `Protocol(PartialResponse)` with unreadable-success evidence, recorded as
   an uncertain `Moved` leg (`Blocking`), so a user never sees a false
   "moved".
4. Field edits follow as a second PATCH on the answered id under the answered
   etag.

Server-answered etags pass caller-version validation first, so a wildcard or
list never becomes `If-Match`. `ContactUpdated` carries the answered id after
a move, else the input id. A move-only answer that verifies the destination
without a usable id is an unidentified success
(`WarningKind::UpdatedWithoutIdentity` with a `Protocol(MissingField)` leaf):
the move landed and must not be repeated, and the old id is not reported as
the new one.

Partial-commit records on failure:

| Failure | Record |
|---|---|
| Field PATCH after a move, or its answer lacking a usable id or etag | committed `Moved` (`Blocking`); the edit leg `Blocking`, since it may have consumed its etag |
| Photo upload | every committed leg: `Moved` (`Blocking`), fields (`Blocking` after a move, `Repeatable` without one); the photo leg `Repeatable` |

### Contact search

Contact search uses an exact email `$filter` for email-shaped queries, else a
local filter.
