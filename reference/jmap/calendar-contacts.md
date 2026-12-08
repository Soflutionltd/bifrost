# Contacts and calendars

This page covers the JMAP Contacts (RFC 9610) and Calendars (draft-26) doors:
shared address books and calendars, caller versions, the JSContact card
projection, and the JSCalendar event mapping with its time, duration,
recurrence, edited-occurrence, attendee and RSVP rules. Their page cursors are
on [paging.md](paging.md#contact-and-calendar-cursors).

`contacts.rs` maps AddressBook and ContactCard methods onto the shared contact
primitives. `calendar_ops.rs` maps Calendar and CalendarEvent onto list,
range, get, create, update, delete, RSVP and search, and its pure projection,
recurrence and time conversions live in `calendar_mapping.rs`. Shared
recurrence validation and range overlap stay in `bifrost-types`, and duration
syntax in `calendar_event/value.rs`. A family the session does not serve, or
the crate was built without, answers every door
`Unsupported(CapabilityUnavailable)` before I/O.

## Shared address books and calendars

A colleague sharing address books or calendars appears in the session as an
`isPersonal: false` account advertising `urn:ietf:params:jmap:contacts` or
`urn:ietf:params:jmap:calendars`, with or without Mail. At open,
`shared_contacts_accounts` / `shared_calendars_accounts` read those accounts
(excluding the family primary, and dropping one whose family block is
malformed) into `Registry::shared_contacts` / `Registry::shared_calendars`.
These accounts get no cursor scope, owner membership or push, because JMAP
contacts and calendars have no sync scopes. There is no open-time probe; a
grant made after open surfaces on reopen. Personal accounts serving the family
other than its primary are kept routable (`PimShares::insert_other`) but join
no listing.

`sync/pim_route.rs` routes every contact and calendar door, with ids in the
owner-qualified namespace (see
[account.md](account.md#owner-qualified-ids)). Each rule follows what an
enterprise Outlook user expects:

- **Listings.** `address_books_list` / `calendars_list` return the user's own
  collections, then each colleague's in accountId order. A shared collection
  never reports `is_default`, since the default names where an unscoped create
  goes, always the user's own account. A share whose listing is answered
  `accountNotFound` or `forbidden` was revoked and is omitted, as Outlook
  drops a calendar whose share was withdrawn; any other share failure fails
  the listing, because a missing collection reads as deleted. A collection
  without a usable id is such a failure (`MissingResponseField`).
- **Address book rights.** Contact create, update and delete flags come from
  `myRights.mayWrite` (RFC 9610 section 2), so an editor of a shared address
  book can delete contacts there; `mayDelete` governs deleting the book.
- **Collection-scoped doors** (`contacts_list`, `contact_create`,
  `contact_search`, `events_in_range`, `event_create`, `event_search`) route
  by the named collection's owner, the family primary when none is named.
  There is no implicit union. A book-scoped `contact_search` sends an
  `inAddressBook` condition.
- **Object doors** route by the id's owner. An id with no usable route is a
  local scoped `NotFound`, never sent to any account.
- **Per-item refusals** on update, delete or RSVP are scoped to the
  consumer-facing id. A delete of a vanished contact or event stays
  `NotFound`: the absent-target policy
  (`AccountOperation::skips_absent_target`) absorbs absence for mail edits
  only.
- **Moves** whose destination collection has a different declared owner than
  the object are `Request(Malformed)` before I/O; a destination naming no
  account is a local `NotFound`.
- Operations work natively inside and qualify once at the caller-facing
  boundary: object and collection ids, memberships, `failed_ids`, created ids
  and error scopes. Provenance stays native.
- `contact_autocomplete` and `event_autocomplete` stay on the primary alone,
  since autocomplete names no collection, and a share-only family refuses
  `CapabilityUnavailable`.

## Caller versions

`ContactCard.version` and `CalendarEvent.version` expose the `/get` state on
single reads and on every hydrated list, range and search item; query state
is pagination metadata only. Contact and event update patches, conditional
deletes and conditional RSVP accept a nonempty read-minted
`ServerVersion::StateAt` and send it as `ifInState`. The value has the native
account id and object type, since RFC 8620 section 5.3 state belongs to an
account and type, not an object's ETag.

- A mismatching state rejects the entire set without changes, and propagates
  as `ConcurrencyConflict` without a refresh or retry. Reads needed to build
  a patch never replace the caller's state.
- Wrong-owner, wrong-type, other-kind and empty states are `Unsupported`
  before I/O: an enterprise user must not retry an edit forever with a token
  that can never match. A version minted on a colleague's account is accepted
  only by a door the id routes to the same account.
- Absent versions keep ordinary mutation behaviour.

## Contacts

A single-contact read correlates the requested id before projection: an
explicit `notFound` is scoped `NotFound(Contact)`, and a response omitting
the id from both `list` and `notFound` is retryable
`Protocol(PartialResponse)`; unrelated objects cannot satisfy the read.
`contacts::get_cards` reconciles page reads the same way, routing both classes
into `Page::failed_ids` so the consumer keeps the row instead of reading
absence as deletion. `contact_update` treats an unanswered pre-read id the
same way.

Create payloads stamp `@type: Card` and the `@type` on nested RFC objects
(Name, EmailAddress, Phone, Organization, Title, Address, AddressComponent,
Note). Photo media is written with `kind: "photo"` (a resource role, not a URI
marker) so self-written photos read back, and reads filter on that kind. Reads
project media as `photo_url` and never fetch bytes, so `photo` is
`ContactPhotoState::NotRead`.

### Card projection

The projection follows RFC 9553's object shape: postal fields are
`AddressComponent` entries under `Address.components`, and job titles are
`Title` objects linked to an `Organization` by `organizationId`. The two
halves of a card fail differently:

- **Postal addresses refuse.** The accepted component kinds are exactly the
  projected ones: the street-line kinds and `locality`, `region`, `postcode`
  and `country`. Any other kind, RFC 9553 kinds the shared address has no
  field for (`district`, `subdistrict`, `separator`) included, fails the whole
  card `Unsupported`, because an address's parts only mean something
  together.
- **Everything else skips.** An email, phone, note, media entry or name part
  whose required string is missing or whose value is not an object is
  discarded and the rest returned, so a `ContactCard` may have fewer entries
  than the server holds with no signal. These are unordered collections where
  one junk entry says nothing about the others, and failing the contact would
  cost its name and addresses too.

RFC 9553 `pref` is a 1 to 100 ranking where the lower number is preferred.
Email, phone and address projections mark as primary the entry with the lowest
rank present, ties by position, and none when no entry has one; an absent
`pref` is least preferred. A value outside 1 to 100 reads as absent, so
`pref: 0` cannot beat every legal rank.

Writes accept at most one primary per collection. Explicit email and phone
labels use JSContact's `label` when the value is neither a standard context
nor a supported phone feature. Custom postal labels have no Address carrier.
A formatted address uses `full`, including when no structured components were
sent. Create and update refuse the whole payload before I/O with
`field_violations` for unsupported postal labels, competing primaries, or a
raw-photo set or clear, so an Outlook user copying a contact can resolve
exactly what the destination cannot keep. `contact_create_preflight` answers
that refusal without the write: the create's own `route_container`, then
`prepare_create`, with no request.

### Moving a contact

A contact `update` with `address_book_id` moves the card by replacing its
whole `addressBookIds` map with `{target: true}` in the same `ContactCard/set`
as the field edits, with no prior read. A JMAP card can be in several books
while `ContactCard` reports one (the smallest id), and an enterprise user who
moves a contact expects it in the target book only; clearing just the reported
book would leave the others. The server applies the replacement atomically; a
caller version is sent as `ifInState`, and with none the replacement removes
memberships added concurrently, which is what a move means. A destination
equal to the reported book on a multi-book card drops the other books, so
callers leave `address_book_id` unset for an edit that is not a move. A
vanished card surfaces through `notUpdated` as `NotFound(Contact)`.

## Calendar reads

A raw single-event read (including the update and RSVP pre-reads)
correlates the requested id like a contact read, with `NotFound(Event)`.

### Range queries

`events_in_range` resolves each window bound in its named zone once (when the
tz database knows it), plans the window on the viewer's clock
(`EventRange::window`, see [Event ranges](../types/calendar.md#event-ranges)), and sends
`CalendarEvent/query` with `timeZone` set to the viewer's zone and an
`AND(inCalendar, after, before)` filter whose LocalDateTimes are
`RangeWindow::label_cover()`: the viewer-clock labels of the window, widened
across any transition that could put an overlapping row's label outside it,
and one second below the start, since `after` compares event ends strictly
and a zero-length event at the start ends exactly there. Draft-26 section 5.4
reads floating events and the filter on that zone, so a floating 23:30 is
selected on the viewer's 23:30. The page cursor binds the filter, the zone and
the planned window, since two viewers can send the same labels.

`RangeWindow::admits` runs on the same window after hydration and prunes what
the widening let in: zoned rows by their projected instants, all-day rows by
date labels against the viewer's dates. It keeps recurring masters and
floating local times, since a floating end is civil arithmetic that can
disagree with the server's zone-aware duration across a transition. Queries
keep master ids rather than expanded occurrence ids. Callers can build an
unlimited first window with `EventRange::new(calendar_id, start, end,
viewer_zone)`, plan it with `window()`, and call `RangeWindow::admits`.

Range bounds become the query's `after` / `before` on the viewer's zone: an
offset date-time is its instant's viewer wall clock, a bare date the viewer's
midnight, a floating date-time the viewer's wall clock, a resolvable zoned
date-time its instant's viewer wall clock. A zoned date-time nobody resolves,
an empty or unparseable bound, or an end not after its start is
`Request(Malformed)` naming `start` or `end` before any request, as the Google
and CalDAV range reads refuse theirs.

### Page walks

The range and search walks reconcile their submitted ids like
`contacts.rs::reconcile_cards`. Every id the `CalendarEvent/get` answer
covered in neither `list` nor `notFound`, and every returned event
`series_from_jmap` refuses (an edited occurrence that does not project,
multiple or excluded rules, an unknown participant role or status), goes to
`Page::failed_ids`, and the rest of the page returns: one unrepresentable
event costs its own row, not the walk. The single-event `get` returns the
conversion error itself. An enterprise Outlook user expects the calendar to
stay visible with bad events reported.

- `search`'s calendar filter is a server-side `inCalendar` condition, so an
  event in several calendars matches a search of any of them.
- Neither walk reports `estimated_total`: the server counts series, and a
  series projects to one item per edited occurrence besides its master. The
  server total still drives the cursor.
- A walk scoped to one calendar projects that calendar as the event's
  `calendar_id` and `provenance.calendar_native`, after rechecking the
  hydrated membership: an event whose valid `calendarIds` no longer has the
  calendar has left the view and is dropped, and one with no valid membership
  set (absent, empty, or a `false` member) goes to `failed_ids`. Unscoped
  reads take the lexically first member.
- `EventSearchRequest::include_cancelled` (default `false`) is a client-side
  post-filter, since draft-26 has no status condition. A page whose every hit
  was cancelled is legitimately empty with more pages behind it. An absent
  `status` reads as `Confirmed` (the draft-26 default), leaving `Unknown` for
  unrecognized values.

### Projection

Shared `EventTime` values have parsed date, local-time and instant kinds, and
the returned event and create payload derive `is_all_day()` from the typed
start. A provider omitting `start` leaves the shared time `Unspecified` while
keeping `showWithoutTime`, so an all-day event still appears all-day without
an invented date.

- An inbound timed `start` and its derived end are LocalDateTimes and project
  as that wall clock, never anchored to UTC: with the event `timeZone` it is
  `EventTimeKind::Zoned` (with the instant it names when the tz database knows
  the zone), without one `Floating`, so a floating 09:00 shows at 09:00
  wherever the user is, as Outlook shows it.
- A server event with no `start` projects an empty start and
  `CalendarEvent.end` `None`. An absent `duration` is RFC 8984's `PT0S`, so an
  event with a start always has an end.
- All-day ends follow the exclusive `EventTime` contract: inbound end is
  `start + duration` days (a single all-day event is start D, end D+1,
  `P1D`), uniform with CalDAV, Google and Graph. JSCalendar has no DATE type,
  so an all-day start is written as midnight (`2026-06-02T00:00:00`) with
  `showWithoutTime`, and an inbound all-day time is truncated to the date.
- `alerts` project onto the read-only `CalendarEvent.reminders`
  (OffsetTrigger to a relative offset with `relativeTo`, AbsoluteTrigger to an
  absolute `when`, `action` kept); malformed triggers are kept as `Unparsed`.
- `privacy` maps to visibility (`secret` to `Confidential`), `status` to
  `EventStatus`. Organizer projection follows the [attendee mapping](#attendees).
  `freeBusyStatus` standardizes `free` and `busy`, so shared
  Tentative and OutOfOffice serialize as busy.
- Calendar `myRights` map to the event flags from the event-write grants
  alone: `can_create_events`, `can_update_events` and `can_delete_events` are
  all true when `mayWriteAll` or `mayWriteOwn` is. `mayDelete` is the right
  to delete the calendar itself; a writer share can delete its events, as an
  Outlook user editing a team calendar expects, and an own-only grant reports
  delete like create and update, the server refusing events the user does
  not own.

## Times and durations

`calendar_event/value.rs` owns validated `LocalDateTime`, `UtcDateTime` and
unsigned `Duration` values. Start and duration setters and query bounds take
them, and recurrence override get bounds take UTCDateTime. Durations accept
ordered weeks, days and time units, weeks followed by days or time included
(RFC 8984 section 1.4.6), with fractional seconds to nanosecond precision.
Outbound durations require minutes between hours and seconds and a nonzero
final fractional digit; reads accept the legacy forms with omitted minutes or
trailing fractional zeros so Outlook users still see those events. The
adapter parses shared times before building these values. An invalid or
unrepresentable duration (a non-ASCII unit included), an invalid nonempty
start, or an overflowing end fails single-event hydration with
`Protocol(ParseFailed)`; list and range reads report the event in
`failed_ids`.

### Reading a duration

Each week counts as seven days, timed and all-day alike. A timed duration
follows RFC 8984 section 1.4.6: its whole days are added to the start wall
clock, then its time part as exact elapsed time from the instant that wall
clock resolves to in the event `timeZone` (compatible disambiguation: a fold
takes the earlier instant, a gap moves forward by its length), read back in
that zone. The days count from the written wall clock, as a JMAP server
computes the end: Oslo `2026-03-29T02:30` (inside the gap) plus `P1D` ends at
`02:30` on March 30. bifrost-types `zoned_end` counts from the resolved start
(`03:30`) under RFC 5545; the two rules differ only for a start written in a
gap. A floating start, or a zone the tz database lacks, uses civil arithmetic.

A timed wall clock in a known zone projects with its instant attached
(`EventTime::resolved_instant`): the start its compatible resolution, the end
the exact instant the duration reaches, so Oslo `02:45` plus `PT30M` reads as
`02:15` on the second pass and measures back to thirty minutes.

### Writing start and end

JSCalendar derives the end from `start` + `duration`, so a time patch must
carry both `start` and `end`; a one-bound patch is `Unsupported` rather than
dropping the change or keeping a stale duration. Time patches emit the
matching `showWithoutTime`, so a date cannot leave a timed event at midnight.

| Input | Outcome |
|---|---|
| Empty or whitespace `start`, create or patch | `Request(Malformed)` naming `start` before any request: `start` is mandatory |
| Empty `end` on a patch | No duration change: `start` and `timeZone` apply, the stored `duration` stays |
| Empty `end` on a create | `Unsupported`: a zero-length event the caller never asked for, matching Google |
| `start` or `end` not a date, zoneless date-time or RFC 3339 date-time | `Request(Malformed)` naming the field (`parse_time`) |
| Offset date-time on an all-day event | `Request(Malformed)` |
| `end` before `start`, no common time basis, or a date paired with a timed bound | Refused naming `end` |
| Offset start in the second pass of a fall-back hour, or a zoned start carrying it | `Unsupported`: JSCalendar resolves that wall clock to the earlier hour |

The `start` writer `jmap_time_from_shared` has no raw fallback, so no caller
can put unparsed text on the wire, and it writes `start` and `timeZone`
together. An offset date-time is written as its instant's wall clock in the
zone sent beside it, so the server resolves the instant the caller gave; with
no zone annotation it uses `Etc/UTC`, or the fixed zone below; an unknown zone
name keeps the value's own wall clock. A start that names a zone is on that
zone's clock however its instant is spelled (`10:00+01:00` annotated
`Etc/UTC` is the write `09:00+00:00` annotated `Etc/UTC` makes).

The duration writer inverts the reader: the most whole days whose
start-wall-clock anchor in the start zone does not pass the end, then the
exact remainder (`P1D`, `P1DT10800S`, `PT39600S`). It measures from the
start's written wall clock in the start's wire zone to the end's instant
(attached, explicit, or its wall clock resolved in its own zone, an end naming
no zone read in the start's zone).

- Two explicit instants are exact seconds.
- Two floating clocks, or two clocks in the same unknown zone, use civil
  arithmetic.
- Two bounds a provider resolved in a zone the tz database lacks are exact
  seconds.
- Any other pair (floating start with zoned end, floating end beside an
  explicit start naming no zone, a known zone against an unknown one) is
  refused naming `end`, since its duration would be invented.

`event_duration` has no fallback duration, so nothing writes `PT0S` for a time
it could not read. A generated start zone supplies no clock for an unanchored
end. An update whose `start` and `end` say the same thing as the stored
event's projection (same mode, wall clocks, zones and resolved instants, read
by the pre-read whose state pins the write) writes no time field:
re-deriving would re-encode a stored `PT24H` as `P1D` and move later
occurrences across DST. A genuine edit takes the most-whole-days inverse;
whether the caller meant nominal days or exact hours is not in the shared
model.

`update` reads the current event (`CalendarEvent/get`, before hydration, so
an event whose recurrence is unrepresentable does not block the patch) when
it needs context: a recurrence-only patch with `UNTIL`, or a time patch that
does not restate the conversion instruction. Supplied typed bounds decide the
resulting mode unless `EventPatch::is_all_day` requests a conversion; a
metadata or recurrence-only patch keeps the stored mode. Changing mode on a
series or an edited occurrence needs both a start and a nonblank end, because
an Outlook user expects the selected dates or times to define the new span.

### Offset starts and fixed zones

A zoneless offset start uses `Etc/UTC` when there is no rule or
`rule_survives_rekey` proves the rule expands alike in UTC. When a written
start needs its own offset to keep the rule, JMAP uses a verified whole-hour
`Etc/GMT` zone with the IANA sign convention (`Etc/GMT-1` for +01:00), and
read-back has the generated zone; this keeps the wall clock and weekdays of a
copied series. If UTC equivalence cannot be proven and the offset has no
supported fixed zone, fractional offsets included, the write is
`Unsupported`. A supplied UTC cutoff is rendered on the selected clock.

An offset echo of the same wall time and instant keeps a stored fixed zone
when the recurrence is kept, cleared or replaced. A UTC series keeps its clock
when the default offset encoding gives the stored pair, and a recurrence
restated with that start uses the stored UTC clock for its rule and keys.
RDATE or EXDATE keys sent with a zoneless start whose offset is not UTC are
rekeyed onto the written clock.

### Moving a series

An update whose encoded patch moves the series' written `start` or
`timeZone` off the stored pair (an omitted member keeps its stored value; any
start shape, a date-only move included) is `Unsupported` while it keeps
recurrence data written on the old clock: `recurrenceOverrides` or
`excludedDates` keys or a rule `until` when the recurrence is not restated,
and `excludedRecurrenceRules` even when it is; a zoneless offset move over an
undecodable kept rule is refused too (`refuse_rekeyed_overrides`). Moving a
`09:00 Europe/Paris` series to `10:00` leaves a `09:00` exclusion naming no
meeting, so the cancelled meeting would come back, and shifting every key by
the delta is a guess, since keys are not all occurrence-aligned. An Outlook
user moving a series expects its exceptions to stay on their meetings, which
only the caller can say, so the caller restates the recurrence with the move.
A write landing on the stored pair passes however its start is spelled.

A mode change leaving the encoded start and zone equal to the stored values
still refuses a kept rule that becomes unreadable in the new mode (such as a
non-midnight `until` on an all-day event) unless the recurrence is restated. A
move with no recurrence edit whose new start the kept rule does not select (a
`byDay` Monday series moved to Tuesday) is `Request(Malformed)` naming
`start`, as on every provider, unless the stored start was already off the
pattern.

## Recurrence

RRULE validity comes from `bifrost_types::RecurrenceRule`: duplicate parts,
positive COUNT and INTERVAL, typed BYDAY and UNTIL, frequency constraints. A
malformed outbound rule is `Request(Malformed)` naming `recurrence.rrule`;
valid parts outside the JSCalendar mapping are `Unsupported`. Inbound rules
are checked against the same grammar after conversion. Raw recurrence text is
an observation, parsed when interpreted or written, so unrelated edits do not
depend on its validity.

- Common RRULE fields map to JSCalendar rules; simple RDATE and EXDATE map
  through `recurrenceOverrides`.
- RFC 5545 `UNTIL` is converted: basic syntax becomes an extended
  LocalDateTime, a zoned event's UTC UNTIL is resolved into the event zone,
  and inbound restores DATE for all-day, floating DATE-TIME for floating, or
  UTC DATE-TIME for zoned events. The inclusive bound is unchanged. A DATE
  cutoff is inclusive through the last nanosecond of that day on the series
  clock and projects back as a DATE. Fractional JSCalendar UNTIL is refused,
  since RFC 5545 has none, except that end-of-day label. Cutoff conversion
  refuses unknown zones and wall times in folds or gaps. A `Set` rule's UTC
  `UNTIL` in the second pass of a fall-back hour is `Unsupported`; a
  first-pass one is written as its label.
- Unsupported outbound parts are refused before Set construction, and the
  payload builders refuse a failed conversion again on their own, so a rule
  that does not convert is an error, never a cleared recurrence, whether or
  not `validate_shared_recurrence` ran.
- Multiple rules, excluded rules and unrecognized inbound components are
  `Unsupported`, never discarded.
- A written rule (on create, `Set` or `Rule`) whose pattern does not generate
  the start the server will hold is `Request(Malformed)` naming
  `recurrence.rrule` (`RecurrenceRule::admits_start`; an unjudgeable pattern
  passes). RFC 8984 would add the start as an extra occurrence, but an Outlook
  user asking for every Tuesday from a Monday start expects no Monday
  meeting. A stored series of that shape still reads.

The mapper accepts the draft-26 `recurrenceRule` object and the legacy
one-element `recurrenceRules` array. Edits use the stored spelling, so the
pattern the user sees is the one the write changes; creates and edits with
neither spelling stored use the singular. Both spellings with a rule makes
hydration and recurrence edits `Unsupported`. The Calendars capability has no
dialect flag. Only an absent, null or empty legacy `excludedRecurrenceRules`
means no exclusions; anything else makes hydration unsupported and blocks
moves to a different series clock, even with a replacement recurrence, as an
Outlook user expects cancelled occurrences to stay excluded.

### Override keys

An override key is a LocalDateTime on the series `timeZone` clock, the shared
key's clock (see [Recurrence date keys](../types/calendar.md#recurrence-date-keys)).
On read it becomes the typed key (a midnight key of a `showWithoutTime` series
is the bare date), `excludedDates` keys join `exdate` once each, and a key that is no
LocalDateTime is dropped and marks the recurrence `incomplete`, as do two keys
naming one instant. A non-null, non-object `excludedDates` marks it
`incomplete` too, and updates refuse to overwrite that container or move the
series clock while keeping it: an Outlook user can still see the series and
tell its cancelled-meeting list may be incomplete.

On write (`recurrence_overrides_from_shared`), keys use the written start's
clock. A date key is written as midnight, a key both added and excluded is
refused, a repeated key is written once, and an RDATE period is `Unsupported`
(an override with a `duration` reads back as an edited occurrence, not a
period). A recurrence replacement also writes `excludedDates: null`, since the
read folded those into `exdate`. A stored split-off's midnight
`recurrenceId` is typed by the row's own `showWithoutTime`: draft-26 section
1.4.1 lets same-`uid` objects share an account only with distinct non-null
`recurrenceId`s, so no base is there to consult, and an instance that changed
all-day mode gets a different key type from its series slot (an accepted limit
in [Occurrence identity](../types/calendar.md#occurrence-identity)). Patched
overrides use the base's mode.

### Recurrence edits

A patch's recurrence is read through `EventPatch::recurrence_write` (see
[Recurrence patches](../types/calendar.md#recurrence-patches)):

| Edit | Write |
|---|---|
| `Clear` | The rule property and `recurrenceOverrides` as `null` |
| `Set` with no rule and no dates (a copied read) | No edit, dropped before the read |
| `Set` with a schedule, marked `incomplete` | `Unsupported` before I/O: replayed after repair or onto another series it would delete the rest |
| `Rule` | Reads the event, guards with its state, writes only the rule property, compiled against the resulting series clock |
| `End` | Requires one stored rule and replaces its `count` and `until`, keeping every other native member |

`create` refuses a recurrence marked `incomplete` the same way, even one with
no rule and no dates (see
[Recurrence on create](../types/calendar.md#recurrence-on-create)).
`Rule` and `End` keep individually added and cancelled meetings even when
their stored keys are unreadable. Both refuse multiple rules, excluded rules
and malformed recurrence containers. A `Rule` edit with `start` or
`is_all_day` refuses when stored dates exist; an `End` edit refuses those
fields even when they echo the stored values.

Every recurrence edit on a fetched split-off row (a stored non-null
`recurrenceId`, readable or not) is `Unsupported(OperationUnavailable)` scoped
to the row, after the read and before any write: the row is one occurrence of
a series not in the account, an Outlook user cannot change one occurrence's
pattern, and `Clear` would report a one-off while the row stays an instance.
Other edits, delete and RSVP of such a row stay available.

## Edited occurrences

`recurrenceOverrides` entries are PatchObjects. The reader and writer share
the ignored pointer prefixes of JSCalendarbis-10 section 4.3.4 and draft-26,
plus RFC 8984 exclusions for legacy properties, including
`participants/*/calendarAddress` and descendants, matched on decoded tokens,
so the occurrence Outlook users see matches the server's. Classification uses
the effective members: `excluded: true` alone is an EXDATE, no effective
member an RDATE, anything else a patched occurrence. `excluded: true` beside
an edit is malformed and refused. `recurrenceOverrides` absent or `null` is
no overrides; any other non-object refuses the event.

A patched occurrence projects as an event of its own (`series_from_jmap`):
the master minus its series-only properties, `start` seeded from the key (a
title-only edit keeps the occurrence's own start), the PatchObject applied
atomically, a missing `start` refused, then the ordinary projection. Pointer
tokens decode `~1` then `~0`; a malformed escape, a missing or non-object
parent, a pointer into an array, or a pointer inside another in the same
patch refuses.

- Its id is `{native}#{key}`, the shape bifrost-caldav mints for an override
  VEVENT (a JMAP `Id` holds no `#`, so the first `#` splits it). `native_id`
  and provenance stay the master's, and `recurrence.recurrence_id` is the
  typed key on the series' clock and mode; it has no rule, RDATE or EXDATE.
- The master keeps its rule, RDATEs and EXDATEs; patched keys are not folded
  into its EXDATE.
- A series projects all-or-nothing: a master returned without its exception
  expands a meeting into the slot the exception moved it from.
- The range lane admits a series when its master or any occurrence is
  admitted and emits every occurrence with it. Search applies its cancelled
  filter per row and never writes a synthetic EXDATE into the master.
- `get` of a bare id returns the master; `get` of `{native}#{key}` returns
  that occurrence alone, even beside a malformed sibling, and a key the series
  no longer holds as a patched occurrence is `NotFound` with
  `AbsenceEvidence::Local`.

### Writing one occurrence

Update, delete and RSVP of an occurrence id write that occurrence alone
(`update_occurrence`, `delete_occurrence`, `rsvp_occurrence`). Each reads the
master, requires the key to still be a patched occurrence (else the local
`NotFound`), compares a caller version with the read, and replaces the one
entry `recurrenceOverrides/{key}` whole under `ifInState`; refusals name the
occurrence id. Writing the entry whole keeps pointers out of a pointer-keyed
map, and the edit is folded into the stored PatchObject locally
(`compose_override`): an edit at or above a stored pointer replaces it, one
inside a stored pointer's value is applied to that value, anything else is
added, so a `null` stays and removes the inherited value. The writer discards
ignored stored pointers and refuses edits at ignored pointers.

- **Update** encodes the shared patch against the occurrence's effective
  object. It refuses before I/O a recurrence change, and after the read a
  calendar move, a visibility change (RFC 8984 has the server ignore
  `privacy` in an override) and a changed attendee list (the whole-map
  encoder would pin a participant map on the occurrence and stop later series
  answers reaching it). Each of those equal to the occurrence's own is an
  echo and dropped, as are a location equal to the projected one and an
  unrequested `showWithoutTime` equal to the effective one. An attendee echo
  compares addresses by the RSVP identity rules and requires the same order,
  names, roles and statuses. Saving an occurrence with equivalent address
  spellings keeps its attendees following the series, as an Outlook user
  expects. An edit with nothing left writes nothing.
- **Delete** writes `{"excluded": true}`: RFC 8984 section 4.3.5 removes an
  excluded override whether the rule generates its key or the override added
  it. Like a series delete it sends no scheduling message.
- **RSVP** chooses the participant from the occurrence's effective
  participants and writes its status into the entry even when it equals the
  inherited one, since the user answered this occurrence and a later series
  answer must not change it.

A series edit fails `Unsupported` when the series holds a patched occurrence
or unclassifiable override data and the patch changes the effective `start`,
`timeZone`, `showWithoutTime`, either rule property, `recurrenceOverrides`,
`locations` or `participants`, which can rebase keys or invalidate pointers.
An Outlook user editing the series expects a moved meeting to stay moved. A
duration-only edit or unchanged echo passes. These guards do not judge an
occurrence write.

## Event updates

Calendar updates read the stored event or occurrence master and pin the
write with `ifInState`; a differing caller version conflicts before the
write. With `isOrigin` false or absent, draft-26 sections 5.4 and 5.9 allow
personal edits such as availability, and a patch with an organizer-only field
is event-scoped `Unsupported`: Outlook attendees adjust their own availability
and answer through RSVP. Create payloads stamp `@type: Event` and the nested
`@type`s (Participant, Location, RecurrenceRule, NDay).

## Attendees

New attendees and an explicit organizer with a `CalendarAddress::Email` write
it as `email` and as a percent-encoded `mailto:` `calendarAddress` (RFC 6068
section 2), as an Outlook user expects scheduling messages to reach the
mailbox they gave. A `CalendarAddress::Uri` is written as `calendarAddress`
alone, never as `email`, and must pass `is_scheduling_uri`, else the write is
`Unsupported`. Create writes an explicit organizer's scheduling URI as
`organizerCalendarAddress` and writes an `owner` participant with that address.
When you omit the organizer, the server selects the address if there are
participants (JMAP Calendars draft-26 section 5.9).

When one attendee has the organizer's scheduling address, create writes one
participant with the owner role and the attendee's roles and reply fields,
the organizer's address and any explicit organizer name taking precedence;
matching uses RSVP's address comparison. Several attendee entries for the
organizer are refused, since they can supply conflicting participation
details.

Attendee reads take the scheduling identity from
`calendarAddress`, which JSCalendar makes the identity while `email` is only
contact information: a single-mailbox `mailto:` projects
`CalendarAddress::Email`, any other well-formed URI projects
`CalendarAddress::Uri` even when the participant also has an `email`, so an
invitation copied from the projection keeps reaching the calendar user the
server schedules. An unusable `calendarAddress` projects nothing rather than
falling back to `email`. Only a participant with no `calendarAddress`
projects its nonempty `email`. A URI participant whose roles or participation
status the shared model cannot carry stays outside the projection (kept by
attendee edits) instead of failing the read, as it did before URI identities
were modelled; a mailbox participant with them is still `Unsupported`. A
non-string `calendarAddress` is unusable, not absent: that participant is
never matched by its `email`.

Organizer reads use a usable `organizerCalendarAddress` and take a display
name from a participant matching that identity, when available. This shows
the organizer who receives scheduling replies even when another participant
owns the event. Without a usable event-level address, legacy events use an
enabled `owner` with a usable participant address.

An attendee patch reads the stored map before replacing `participants`. It
matches by scheduling identity: a stored `calendarAddress` equivalent under
RSVP's comparison (or carrying the same `mailto:` mailbox), and the stored
`email` only for a participant with no `calendarAddress`. Ambiguous matches
are refused. A match keeps its participant id, `calendarAddress`, `email`
and fields outside the shared model, so editing the list does not break later
replies. Omitted projected attendees, URI attendees included, are removed;
the organizer and participants with no projected address stay, and each new
attendee gets an unused key. A matched attendee keeps an unknown role or participation status
when the stored field also projects as unknown; create, new attendees and a
changed role or status need known values. New attendees write
`expectReply: true`, except Informational ones, which write `false`; a role
edit into or out of Informational rewrites `expectReply` to match, and any
other edit keeps the stored value. `ROLE` / `CUTYPE` map through JSCalendar
roles. The standard `required` role maps to Required, as does legacy
`attendee`. The projection follows JSCalendarbis-10 section 4.4.5 precedence
for `chair`, `required`, `optional` and `informational`. A participant whose
strongest role is `informational` projects as `AttendeeRole::Informational`,
so a copy of the event keeps them an information-only recipient.

## RSVP

RSVP patches the matching participant's `participationStatus` by escaped
path. The participant is the one whose `calendarAddress` equals one of the
account's `ParticipantIdentity` addresses, compared with RFC 3986 section
6.2.2 normalization as draft-26 asks. Comparison folds scheme and authority
host case, normalizes percent escapes and removes path dot segments. For
`mailto`, comparison folds each recipient domain's case and keeps local
parts and header queries case-sensitive after percent normalization.
Draft-26 scopes `mayRSVP` to exactly those identities. The same
lookup runs on the user's own calendar and on a colleague's, where RSVP
answers for the calendar owner, as an Outlook delegate answers on a manager's
calendar. No match, several, or no identity is `Unsupported` before the
write; the sole attendee may be someone else, so that row alone never
authorizes a change.

Every RSVP write is guarded by the state of the read its participant was
chosen from, so a concurrent edit cannot redirect the answer, and a differing
caller version is `ConcurrencyConflict` before the write. The answer is sent
to the organizer (`sendSchedulingMessages: true`) unless the event is the
organizer's own copy (`isOrigin`, where a status change would send a meeting
update to attendees) or the new status is `NeedsAction` (draft-26 section
5.9.2 sends no REPLY for it). Without the relevant capability, flags are false
and calls return `Unsupported`.
