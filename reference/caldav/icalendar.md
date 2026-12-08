# CalDAV iCalendar projection and writers

This page covers `crates/caldav/src/ical.rs` and its submodules: how a CalDAV
resource projects into `bifrost-types` calendar events, how ids name a
VEVENT inside a resource, the per-resource zone context, and the create,
patch and reply writers. The account doors that call them are on
[account.md](account.md); the shared content-line encoder is on
[dav-core/multistatus.md](../dav-core/multistatus.md#content-lines).

## Reading a resource

Parsing uses `caldata`'s streaming `ContentLineParser`: RFC 5545 unfolding
that strips exactly one fold WSP, and quoted-parameter splitting that
tolerates `:`, `;` and `,` inside quoted values. Values are stored raw; TEXT
fields (summary, description, location) are unescaped at read time in one
left-to-right scan. A bare CR inside a value is one logical line to caldata
and stays in the value. Parameter values are decoded once by caldata (RFC
6868); caldata exposes no parameter iterator, so the parameter list is read
back from its emitter (`param_list`).

Tokenizing rather than using caldata's typed builder means strict singleton
enforcement never fails ingest: a duplicate DTSTART is resolved by a
precedence picker (VALUE=DATE, then TZID, then UTC, then floating). A
genuinely malformed body (unterminated quoted parameter, missing name or
value, invalid UTF-8) is an error:

- **Listing and search lanes**: the resource goes to `Page::failed_ids`.
- **Single-resource paths** (`event_get`, `event_update`, `event_rsvp`
  through `fetch_event_from_url`): `parse_error`, `Protocol(ParseFailed)`
  with an acknowledged attempt and the event's scope, deriving
  `ProviderContractViolation`, because the body is the server's answer to a
  GET.

A resource with no VEVENT (a VTODO or VJOURNAL sharing the collection) is
`NotFound(Event)` for `event_get` and `event_update`, with an acknowledged
attempt, `AbsenceEvidence::Local` and the event scope, and no events on the
listing lanes, never a fabricated empty event. The evidence is local because
the server returned a resource and the client reads it as the event missing.

A nested component the projection does not model (a vendor X-component, a
nested VTODO) is skipped whole, alarms inside included, so its DTSTART cannot
outrank the event's own. VALARMs project into `CalendarEvent.reminders`
(relative DURATION or absolute DATE-TIME triggers, parsed into shared timing
types; malformed triggers stay `Unparsed`). A bare absolute `TRIGGER` reads
as UTC, since RFC 5545 defines absolute triggers in UTC.

A missing `STATUS` projects as `Confirmed`, following universal practice (RFC
5545 defines no default); `Unknown` means only an unrecognized value. Calendar
id and provenance come from the resource URL, never the account default.

### Times

The projection builds shared parsed `EventTime` values:

- **TZID local time**: a bare wall-clock value (no false `Z`) with the zone
  in `timezone`. Under a TZID the resource's zone context resolves, the
  instant it names is attached (`EventTime::resolved_instant`, compatible
  resolution).
- **Floating** (no TZID, no offset): `EventTimeKind::Floating`, never
  anchored to UTC; a floating 09:00 shows at 09:00 wherever the user is, as
  Outlook shows it.
- **Windows zone names** (`W. Europe Standard Time`): labelled with their
  IANA name through caldata's proprietary-TZID table. The label is for the
  consumer; inside the crate the TZID stays as the wire spells it.
- **Non-ASCII DATE or DATE-TIME values**: preserved verbatim, never sliced at
  fixed byte offsets.

All-day ends follow the exclusive `EventTime` contract: a DTEND DATE is
neither decremented on read nor incremented on write. For an inconsistent
timed DTSTART beside a DATE DTEND the start decides the mode, so a damaged
end cannot turn a timed appointment into an all-day row; both bounds stay
inspectable.

`DTSTART` plus `DURATION` projects an end when `DTEND` is absent, splitting
the duration as RFC 5545 section 3.3.6 does. Under a known TZID the start is
resolved (fold earlier, gap forward), the DAY and WEEK parts are added on the
zone's wall clock from that resolved start, and the time part is added as
elapsed time, so `P1DT1H` from 01:30 the day before spring-forward ends at
03:30. bifrost-jmap adds days to the written wall clock, so the two differ
only for a start written inside a gap. A floating start, or a zone nothing
defines, adds both parts on the wall clock; an instant start adds both as
elapsed time. Under a definition the crate cannot evaluate the end is `None`:
a wall-clock sum names the wrong pass across a fall-back, and echoing it as an
explicit end would move the meeting. The grammar is the strict RFC one
(`recurrence_dates::RfcDuration::parse`): a negative or malformed duration,
or a time part on a DATE start, projects no end. A DURATION end attaches the
exact instant it lands on, so one in the second pass of a fall-back stays
there.

No `DTEND` and no resolvable `DURATION` projects `end` as `None`. No `DTSTART`
projects an empty start.

### One zone context per resource

Every TZID of a resource resolves through one context (`ical/vtimezone.rs`,
`Zones`): the projected bounds, a DURATION end, RDATE, EXDATE and
RECURRENCE-ID conversion, the patch encoder, its second-pass DURATION and the
written-bounds check. The order:

1. The body's own VTIMEZONE of that exact TZID spelling when it has
   observances, since that is the definition the server reads the resource by
   (RFC 5545 section 3.6.5).
2. The tz database, through the Windows alias table, when the body has a bare
   VTIMEZONE or none.
3. Nothing, for a component in a form the evaluator does not read
   (unevaluable).

So a resource redefining `Europe/Oslo` as a fixed `+0100` projects its July
09:00 at 08:00Z, and an Outlook customized zone (`TZID:Office`) resolves. An
evaluated definition compiles into a jiff `TimeZone` (synthesized TZif), so
the shared bifrost-types helpers apply; jiff's compatible resolution is RFC
5545 section 3.3.5's reading (a repeated wall clock takes its earlier pass,
one in a gap reads in the offset before it).

The evaluator reads discrete onsets and the yearly `BYMONTH`, `BYDAY`,
`BYMONTHDAY` and `BYSETPOS` rules clients write. Its rules:

- An open-ended rule is expanded through jiff's last year, so nothing in
  jiff's range reads a held-over offset.
- A ruled observance whose `DTSTART` is not an instance of its own rule, the
  form Exchange writes (`DTSTART:16010101T030000` beside
  `BYMONTH=10;BYDAY=-1SU`), contributes its rule alone: RFC 5545 section
  3.8.5.3 leaves that set undefined, and keeping the onset puts two onsets on
  one instant.
- After the earliest onset, `TZOFFSETFROM` only places an onset; the offset
  in force is the previous onset's `TZOFFSETTO`.
- Two onsets on one instant naming different offsets, or two transitions
  whose skipped or repeated spans overlap, make the definition unevaluable
  (jiff would read such a wall clock by an offset not in force).

Compiled definitions are cached process-wide, bounded, since a collection's
resources repeat a few identical components. Under an unevaluable definition
nothing is attached on read, and a bound written under it is refused
`Unsupported` (`DataRepresentation`, `ZONE_DEFINITION`).

A clock's identity inside the crate is the TZID as the wire spells it: a
series clock is named by its `DTSTART` TZID, and an EXDATE under
`Europe/Berlin` beside a master on a `W. Europe Standard Time` definition is
converted through instants. The bound handed out carries the canonical label
when that label represents its clock.

A bound under a zone the tz database does not know, which the resource
defines with one constant offset (`Bifrost-Fixed-N`, or another client's
custom fixed zone), reads back as the zoneless offset time it means
(`resource_local_offset`). Such a label means nothing outside its resource,
and an Outlook user copying the meeting expects it at the same times. A
tz-database name the resource redefines with one constant offset reads back
the same way, unless the tz database keeps that offset from the bound onward:
`Etc/GMT-1` redefined as `+0200`, or a single-offset `Europe/Oslo` block,
reads as `+02:00` or `+01:00`, because a consumer expanding the rule by the
name would put summer occurrences an hour off. "From the bound onward" keeps
the label on a constant definition the tz database agrees with for everything
the bound reaches, such as the finite table this crate writes for
`Asia/Kolkata`.

A changing-offset VTIMEZONE under a tz-database name that disagrees with the
tz database projects an opaque CalDAV copy label containing the resource's
observances. Keep that label on the bounds when copying through `event_create`:
the writer restores the original TZID and emits the validated observances,
encoding DTSTART, DTEND and recurrence dates by that definition, so copied
meetings keep the source times in weeks where the daylight rules differ.
CalDAV's own finite tables that agree with the tz database over their coverage
keep the ordinary IANA label.

## Event ids and VEVENT selection

`event_from_ical` projects the one VEVENT an id addresses, through
`select_block_index`; `events_from_ical` projects every VEVENT (master plus
each override or CANCEL), carrying RECURRENCE-ID and STATUS, for the listing
lanes. Both mint ids through `event_id_for`, so a direct read gives the id
the listing gave, and the patch writer and reply use the same selection.

A bare resource id is the master: the first VEVENT without a top-level
`RECURRENCE-ID`, wherever it sits. A resource with only overrides has no
master: a lone override is the event of the bare id, and several are
`AmbiguousResource`, a local `Request(Malformed)` naming the qualified ids,
because the first would be a VEVENT the id does not name.

An override's id is `EventId("{uri}#{key}")`, the only id a consumer holds
for one. The key is the shared recurrence key (`2026-06-09T14:00:00`,
`2026-06-09`), not the raw `RECURRENCE-ID`: `block_keys` reads each
`RECURRENCE-ID` with its `TZID` and `VALUE` onto the master's `DTSTART` clock,
so `;TZID=Europe/Oslo:20260609T140000` and the same instant in UTC are one
key. With no master, the basis is the one every identifier states (RFC 5545
puts them all on the master's clock); overrides stating different bases leave
the series clock unknown. An identifier that will not convert (an
unresolvable zone, the second pass of a fall-back, malformed, conflicting
`TZID` or `VALUE` values), or two overrides on one key, fail the resource as
`UnrepresentableInstance`: on `failed_ids` in a listing, `Protocol(ParseFailed)`
on a direct read. Projecting the master without the override would regenerate
the slot it moved.

`split_event_id` splits at the first `#`; the wire address is the resource
alone, and the instance half, parsed as a key, selects the VEVENT whose key
`block_keys` gives. No resource URL holds a raw `#` (a conforming server
percent-encodes it as `%23`, which the split leaves in the resource half, and
`resolve_href` normalizes a raw one), and a key never holds one. An instance
half that is no key names no VEVENT.

What each door does with a qualified id:

| Door | Qualified id |
|---|---|
| `event_get` | the named VEVENT under the asked id; a missing instance is `NotFound` with `AbsenceEvidence::Local`, so no consumer settles an absence on it |
| `event_update` | splices only that VEVENT and PUTs the resource, every other VEVENT byte for byte; a recurrence replacement is refused, and a `calendar_id` move is refused before I/O because MOVE relocates the whole series |
| `event_delete`, `event_rsvp` | refused before I/O as `Request(Malformed)` by `reject_recurrence_instance_id` |

The refusal exists because a URL fragment is never sent, so the request would
act on the whole resource: deleting one occurrence would delete every
occurrence. Per-occurrence delete (an `EXDATE` on the master, or
`STATUS:CANCELLED` on the override, which differ in what attendees see) is
not scheduled. CalDAV is the only calendar crate with the problem, since
Graph, JMAP and Google all expose a per-occurrence id the provider writes.

## Writing values

### Value encoding

Every emitted value gets one of three treatments, refusing what it cannot
write rather than stripping it (the shared rules are on
[dav-core/multistatus.md](../dav-core/multistatus.md#content-lines)):

- **TEXT** (SUMMARY, DESCRIPTION, LOCATION, UID, VTIMEZONE TZID):
  `escape_text` behind `text_value`; CR alone or before LF becomes the `\n`
  break.
- **Parameters** (CN, TZID): `escape_param` behind `param_value`, RFC 6868
  caret encoding.
- **No escape form** (RECUR, DATE-TIME on `DTSTART`, `DTEND`, `RDATE`,
  `EXDATE`, `RECURRENCE-ID`, and CAL-ADDRESS): `plain_value`, refusing an
  empty value and any ASCII control.

A refusal is a `WriteError` (`create_to_ical` returns it; `PatchError::Write`
and `ReplyError::Write` carry it) mapped by `write_error` to a local
`Request(Malformed)`: a create sends nothing, an update has read but not
written. `create_to_ical` builds the VEVENT before the VTIMEZONE blocks, so a
refused zone is named by its parameter field ("start timezone"). An empty
TZID (`TZID=` projects as `Some("")`) is no zone and writes no parameter.

Projection and fixed-zone label reservation both use decoded parameter
values, so literal caret sequences in a TZID match the resource's own
VTIMEZONE. The one legacy tolerance is `normalize_exchange_cn_param`: an
unquoted `CN=Doe\, John` with a genuine `\,` or `\;` escape, which caldata
would split at the comma, is resolved and re-encoded before tokenization. A
display name that really contains `\,` is read as Exchange's escaping; the two
are indistinguishable on the wire.

The RECUR writer validates `EventRecurrence::parsed_rule()` against the shared
RFC 5545 grammar and refuses malformed text as a request fault. Valid rules
beyond Graph's or JMAP's vocabulary write unchanged. The read projection keeps
the server's raw RRULE text, so malformed provider data does not erase a
meeting.

### Zones on create

`event_create` writes STATUS, TRANSP, CLASS (when present), ORGANIZER and a
VTIMEZONE for every TZID-bearing bound. Each VTIMEZONE (`vtimezone_component`,
the same builder the range query's `CALDAV:timezone` uses) carries the zone's
real transitions from jiff's bundled tzdb, so a server trusting it reads every
occurrence on its date's offset (an Oslo weekly 09:00 stays 09:00 across DST).
Coverage runs from two days before the earliest date the event writes (start,
end, RDATE and EXDATE values, period ends; the margin catches a transition at
that date) to two days after the latest of those and the rule's `UNTIL`, and
at least ten years past the start, since a patch keeps the component a later
edit relies on. A rule with `COUNT` or no end reaches a hundred years past the
start. Past the coverage a trusting server reads the last offset: the accepted
residue, since jiff gives transitions, not a recurring rule.

Blocks are discrete onsets grouped by offset pair and the tzdb DST flag,
offsets carry seconds when they have them, and the component keeps the TZID
`DTSTART` spells (a Windows name resolves through the alias table). An unknown
zone gets a bare VTIMEZONE with no observance: asserting an offset would
invent one.

A TZID bound whose value is an explicit instant (`Z` or a numeric offset)
renders as that instant's wall clock in the named zone, through the written
definition. An instant in the second pass of a fall-back hour is refused
`Unsupported` (`DataRepresentation`) as a start; as an end it is written as an
exact `DURATION` (below). An unknown zone keeps the value's own wall clock, as
the JMAP writer does: a compatibility choice, not instant-preserving.

The UID is the bare UUID; `.ics` belongs only to the resource path. A
`recurrence_id` on create is ignored: a fresh UID names no series, so the
event is created standalone. `RECURRENCE-ID` is never written by this writer.

### Bounds

The written-bounds check (`check_written_bounds`, create and patch alike)
orders bounds on the body as written, the way the server reads it: through the
body's own VTIMEZONE of that spelling when it has observances, through the tz
database when it has none or a bare one and the zone is known, and `Z` and
legacy numeric offsets as their instants. Two instants, two dates, or two wall
clocks under one label (floating, or one undefined TZID) compare; any other
mix is refused as unordered. So Oslo 02:45 to 03:15 on the spring-forward day
is refused (the definition reads 02:45 as 03:45) and the reverse saves, while
under a definition without that gap the first is a valid half hour. Under a
definition the evaluator cannot read, a write of a bound is refused
`Unsupported` (`DataRepresentation`); a write of no bound is not checked.

A bound written from an explicit instant under a TZID must read back as that
instant through the body's definition, and a second-pass `DURATION` must land
on the asked instant; otherwise the write is refused the same way. A zoned
bound with an attached instant must name it under the resource's definition:
the later pass of a fold is the repeated-hour case, and any other disagreement
is refused `ZONE_DEFINITION`.

The end rules:

- **Second-pass end**: an end whose instant is the later pass of a repeated
  hour has no DTEND under its TZID, so the writer emits an exact positive
  `DURATION` from the instant the written DTSTART resolves to. With a start
  whose instant is unknown (floating, unknown zone) it is refused.
- **End equal to start**: a timed `DTEND` equal to `DTSTART` is invalid (RFC
  5545 section 3.8.2.2), so it is written as no `DTEND` and no `DURATION`, the
  zero-length form of section 3.6.1, and reads back with no end. A VEVENT with
  a reminder relative to its end refuses that write (section 3.6.6).
- **Empty end on create**: writes no DTEND (zero-length for a DATE-TIME
  start, one day for a DATE start), which RFC 5545 allows.
- **Empty start**: refused as malformed on create and patch; there is no
  honest reading of an event with no position.

## Patching a resource

`patch_to_ical` splices the stored body, never rebuilds it. An event with no
stored source body is refused: a rebuild would drop alarms, zones, overrides
and every unmodelled property and PUT the result as a successful edit.

### The splice

The patch writer reads the stored body with the projection's own parse.
`parse_vevents` records a `BlockSpan` per VEVENT: the caldata `LineReader`
line numbers of its `END:VEVENT`, each top-level property and its first
nested component, where new properties go. So a folded `END:VEVENT` or name, a
blank line in a fold, a lowercase `RECURRENCE-ID`, a trimmed name and a
`RECURRENCE-ID` inside a nested component read exactly as the projection read
them.

`splice_lines` groups logical lines with the same reader (a head plus every
physical line to the next head), emits untouched lines verbatim and folds only
replacements, so unmodelled values round-trip byte for byte. `physical_lines`
splits as `LineReader` does (on `\n`, dropping one `\r` before it; a bare
`\r` is no break). The pairing is verified: every logical line rebuilt from
physical lines must equal what the reader produced and the landing line must
exist, else the patch is refused rather than spliced at a guessed line.
Replacement matching is case-insensitive and limited to depth-zero VEVENT
properties, so VALARM properties survive; new properties go before the first
nested component.

The patch rewrites each property it carries: summary, description, location,
start and end, status, TRANSP, CLASS, recurrence and attendees. Untouched
properties (organizer included) and non-VEVENT components such as VTIMEZONE
stay. A `visibility` resolving to `Default` strips CLASS, as create writes
none. Override VEVENTs survive scalar patches.

ORGANIZER and ATTENDEE values project as the shared `CalendarAddress`.
A single-mailbox `mailto:` becomes `Email` after percent-decoding the
recipient, excluding URI header fields. Writers percent-encode mailbox
characters reserved by RFC 6068 section 2. This preserves the destination
when an Outlook user copies an invitation or answers an organizer whose
mailbox contains a literal URI delimiter.

Other addresses that pass `is_scheduling_uri` become `Uri` and retain their
spelling. An ATTENDEE with an unprojectable address, including a
`mailto:` recipient list, keeps its source line through attendee patches.

An attendee patch matches stored rows by scheduling address, using stored
order for repeated addresses. Kept rows stay in place, and the patch updates
only the changed `CN`, `ROLE` and `PARTSTAT` fields. A role change into
Informational or Resource also rewrites the `CUTYPE` and `RSVP` that say
which `NON-PARTICIPANT` it is: Informational keeps a stored `INDIVIDUAL` or
`GROUP` (otherwise writes `INDIVIDUAL`) and writes `RSVP=FALSE`, Resource
writes `CUTYPE=RESOURCE`, and a change out of Informational writes
`RSVP=TRUE`. On read, `ROLE=NON-PARTICIPANT` is Informational only with a
person or group `CUTYPE`; bare or with any other `CUTYPE` it stays Resource,
the spelling Outlook, Exchange and earlier writes use for rooms. An RSVP changes only the
answering row's `PARTSTAT` in the stored event. Keeping parameters such as
`SCHEDULE-AGENT=NONE` preserves the guest's scheduling settings when an
Outlook user edits the guest list or answers an invitation. The patch removes
omitted projected rows and appends new rows before any nested components.

`PatchError` classifies what stopped a patch:

| Error | Kind | Cause |
|---|---|---|
| `RecurrenceOverride` | `Unsupported` | recurrence replacement on a resource with override VEVENTs: it would orphan them (master target) or rewrite an override's own `RECURRENCE-ID` |
| `UnrepresentableRecurrence` | `Unsupported` | see "Recurrence edits" below |
| `NoSpliceableVevent` | `Internal(InvariantViolated)` | no target VEVENT, or lines the splice cannot pair with the reader's |
| `MissingSourceBody` | `Internal(InvariantViolated)` | no stored body |
| `Write` | `Request(Malformed)` | a value refusal |

The last two internal errors carry no attempt, because an event projected from
its own body always has both.

### Echoes and empty values

A consumer's read-modify-write echoes the projection back, and an echo
changes nothing:

- **Empty end**: leaves the stored DTEND and DURATION untouched; it may stand
  for a DURATION the projection could not resolve. A patch cannot clear an
  end.
- **Echoed end over an unchanged start**: keeps the stored `DURATION` rather
  than materializing a `DTEND`, so a nominal day keeps following DST. An
  explicit end change removes DURATION before emitting DTEND. A kept DURATION
  with no DTEND is only shape-checked (an hour DURATION under a DATE start is
  no valid end).
- **Echoed start** (`start_is_echo`): keeps the stored `DTSTART` line
  verbatim. An echo is a zoneless instant restated as the same instant, a
  zoned one with the same TZID, wall clock and instant, a start under a
  constant-offset zone restated by the zoneless spelling of the same wall
  clock and instant, or an unchanged floating time or date. Echoes are judged
  against the stored line, so a same-instant UTC restatement is written.
- **`is_all_day`** naming the event's current mode rewrites neither bound; a
  flip over an event with no DTSTART leaves it alone.

### Zone labels on patch

A patch binds each bound to the clock its own stored line spells: a start to
`DTSTART`'s TZID, an end to `DTEND`'s (to `DTSTART`'s for a DURATION), when
the patch's label is that line's canonical name. The projection hands out
exactly that label, and an Outlook user editing a meeting's time does not
mean to change its zone, so the bound is written under the stored spelling.
The consequence is that a patch cannot switch such a bound to the tz
database's rules under the same label. Any other label is written as given.

When the body has no VTIMEZONE of a written name, the patch adds one at
calendar level before the first component (`define_written_zones`, RFC 5545
section 3.2.19). Only names on `DTSTART`, `DTEND`, `RDATE` and `EXDATE` lines
the patch wrote count, so an attendee-only edit or an RSVP never touches the
zone context. A known name gets a `vtimezone_component` covering every date
any VEVENT of the resource spells under it (override `RECURRENCE-ID`s,
recurrence lists, period and `DURATION` ends; once a start is on the zone,
every date-valued line) from two days before the earliest to a hundred years
past the latest and any `UNTIL`. That is checked: the resource is projected
with and without the component, and any change to an id, bound or recurrence
value is refused `ZONE_DEFINITION`. An unknown name gets the bare component
create writes, a compatibility choice; refusing it would let an event be
created in a zone no bound could later move into. A VTIMEZONE already in the
body for the name is kept as is.

## Recurrence

### RDATE and EXDATE values

`ical/recurrence_dates.rs` keeps the caldata parameters and TZID lookup over
the value rules in bifrost-types `calendar::recurrence_dates`, which
bifrost-google shares. `EventRecurrence.rdate` and `exdate` are typed keys on
the series clock (see
[types/calendar.md "Recurrence date keys"](../types/calendar.md#recurrence-date-keys)).
The reader puts each value there:

- **TZID spelled as the `DTSTART` zone**: keeps its wall clock without
  resolving, so it reads even under an unevaluable definition.
- **UTC or another TZID**: through its instant and the series zone's wall
  clock, accepted only when that wall clock names the instant back.
- **Floating**: series-local. **`VALUE=DATE`**: a date.
- **`VALUE=PERIOD`** (RDATE): both ends; a nominal duration on another clock
  becomes its end.
- **Comma-packed line**: one value per member.

A value the reader cannot place (a TZID nothing resolves, a value type the
property does not allow, a malformed or empty member, the second pass of a
fall-back, an unordered period) is dropped with a warning and marks the
recurrence `incomplete`, never guessed: read as floating it would name a
different occurrence. Two keys naming one instant mark it `incomplete` too,
and so does a line whose `TZID` or `VALUE` has two different values
(`TZID=A;TZID=B`, `TZID=A,B`), read under the first, as Google rules; the
same value restated is not a conflict (`VALUE` case-insensitive, `TZID`
exact). The reader also marks it `incomplete` when the VEVENT has a second
`RRULE` or any `EXRULE`, since the one rule shown is not the series schedule.

The writer emits one line per value on the clock `DTSTART` is written in
(`TZID=` it, `Z` for UTC, bare for floating, `;VALUE=DATE:`,
`;VALUE=PERIOD:`), rekeyed from the start's clock when they differ, and
refuses as `WriteError` a key it cannot convert and a backwards period. A
recurrence patch that keeps a legacy `DTSTART:...+0100` writes the rule on
+01:00 and its RDATE and EXDATE as the UTC instants they name, since RFC 5545
has no zoneless non-UTC spelling and an instant-matching reader gets the same
occurrences back.

### Recurrence edits

Whole-schedule edits use `EventPatch::recurrence_write` (see
[types/calendar.md "Recurrence patches"](../types/calendar.md#recurrence-patches)).
`RecurrenceEdit::Clear` removes the projected lines; `Set` with no rule and no
dates is a no-op. `Rule` replaces or adds one RRULE with its termination;
`End` changes only the stored RRULE's COUNT or UNTIL, keeping its header and
other parts. Both keep raw RDATE and EXDATE lines, parameters and unreadable
values included, because an Outlook user editing the pattern expects
additions and cancellations to survive. `End` requires an existing RRULE and
refuses any start or all-day field; `Rule` accepts them only when the resource
has no stored recurrence dates. A new cutoff must match the written DTSTART
clock and value type: a floating cutoff on a fixed TZID converts to UTC, and
other named clocks need a UTC cutoff.

`UnrepresentableRecurrence` (`Unsupported`, `DataRepresentation`) refuses a
replacement that would lose data. A replacement is built from the projection,
so it is refused when the target:

- has dates that did not all read;
- has date lines with any parameter beyond one single-valued `TZID` and one
  single-valued `VALUE` (the rewrite would strip it, and RFC 5545 tells a
  reader to ignore an unknown parameter, not a writer to delete it);
- has more than one `RRULE`, or any `EXRULE` (`holds_unmodelled_rule`). An
  `EXRULE` is not among the spliced lines, so `Set` would inherit it and
  `Clear` would leave it on a one-off meeting.

A user who only changed the repeat rule must not see a cancelled meeting come
back. The check runs on the body the writer fetched, and both write paths
replace only that body. `Rule` and `End` refuse a second RRULE, any EXRULE or
any override VEVENT the same way.

The input is checked too, before I/O: a recurrence marked `incomplete` (copied
from a partial read) is refused (`refuse_partial_recurrence`) on patch and on
create, even with no rule and no dates. Replayed onto a repaired or different
series, the copy would delete the dates the read lost; Google and JMAP refuse
the same write. No echo is inferred from equal projections, since two
resources can project the same partial recurrence over different hidden
dates.

### Moving a series start

Kept lines, overrides and a rule `UNTIL` were written for the master's
`DTSTART`. So a start or all-day edit that moves it at all is refused as
`UnrepresentableRecurrence` while the resource keeps an override or an
`EXRULE`, or keeps RDATE or EXDATE lines or an `RRULE` with `UNTIL` the patch
does not replace (`master_unmoved`, `keeps_recurrence_values`,
`keeps_rule_until`). A `09:00Z` exclusion names 11:00 once the series is on
Oslo time and nothing once it moves to `10:00Z`, so the cancelled meeting
comes back; an override could land on another key; an inclusive `09:00Z`
cutoff drops a moved last meeting.

Shifting kept values by the move's delta would be a guess: an Outlook user
moving a series expects exceptions to stay on the meetings they were made on,
which only the caller can say, so the caller restates the recurrence with the
move (JMAP rules the same). A series with override VEVENTs cannot be moved by
a patch at all. A start landing where it stood (same wall clock, clock, mode
and resolved instant, however spelled) passes. The rule is coarse on purpose:
a weekly series advanced exactly a week, or a bare-`Z` start restated under
`Etc/UTC`, is refused too, since proving a kept value still works needs an
expansion the writer does not do.

A written rule (create, `Set` or `Rule`) proven not to generate the written
`DTSTART` (`RecurrenceRule::admits_start`, judged on the written wall clock:
`2026-06-01T00:30Z` under `TZID=America/New_York` is a Sunday) is refused
`Request(Malformed)`, as every provider refuses it: RFC 5545 leaves it
undefined, and an Outlook user asking for every Tuesday from a Monday start
does not expect a Monday meeting. `End` is not judged. A start moved under a
kept `RRULE` onto a date it does not select is refused naming `start`, unless
the stored start was already off the pattern.

### Fixed-offset starts

A written zoneless offset start uses UTC when its rule is absent or
`rule_survives_rekey` proves the rule expands alike in UTC. Otherwise the
writer keeps the caller's fixed-offset clock, so saving a copied series keeps
its times and weekdays: a verified `Etc/GMT` name when the resource can use it
at that offset, else a resource-local `Bifrost-Fixed-N` name allocated around
existing definitions and TZID references, with one STANDARD observance of
equal offsets. Recurrence keys use that zone, and read-back follows
"One zone context per resource" above.

A local DATE-TIME `UNTIL` beside a timed start with a fixed TZID converts to
UTC on that clock, also when the save keeps the stored start; a DATE or a
local leap-second cutoff is refused for that start. A kept cutoff still
requires restating the recurrence to move the start. An explicit `DTEND` keeps
its own clock and instant.

## Replies

`event_rsvp` rewrites the matching attendee's participation status through
the same splice. The iTIP `METHOD:REPLY` it posts carries `PRODID`, `UID`, any
nonzero `SEQUENCE`, `DTSTAMP`, `ORGANIZER` and the answering `ATTENDEE`, and
no `DTSTART`, `DTEND` or `DURATION`: RFC 5546 section 3.2.3 makes them optional
and any included must match the request, so the reply needs no VTIMEZONE.
The reply and local patch use the same attendee row. Mailbox matching keeps
local-part case and folds domain case. URI matching folds scheme case and
compares the remaining spelling. The reply writer accepts a mailbox or URI
for both the attendee and organizer. The outbox uses the same address
encoding and refuses a raw comma in `Recipient` because that header is a
list. Fragments are outside the routing headers' absolute-URI grammar.
