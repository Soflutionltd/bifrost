# Bugs - design hunt, November 2026

Defects the design-hunt hunters turned up on the way. They were not what the
hunt asked for; they are the findings a resolution loop can land first. Each
entry is the hunters' account, unverified; the fix pass verifies and may find
an entry wrong.

1. An entry is removed entirely when completely resolved. No historical record
   stays here.
2. Stable IDs never change and are never reused; removal leaves a gap.
3. An entry adjudicated against, verified incorrect, or whose outcome is that no
   action is taken owes comments at the code sites it names - and, where the
   claim touches a documented contract, the relevant `reference/` or `docs/`
   page - before the entry is removed, so the finding is not hunted again.
4. Once all findings are resolved, the file gets deleted.
5. Finding IDs are never written into the code or other documents. They are
   stable only until this document is drained; the next hunt writes new ones,
   and they are never deduplicated through git history. Carry the context
   inline instead.

Each entry names the hunt scope(s) that reported it. The raw reports are in the
commit that precedes this file's.

## BUG-176 - Open rulings and design residue from the wave 10 to 16 lateral findings

**Reported by:** wave 10 to 16 fixers (lateral). The rest of the bundle landed
or was refused; one design item remains.

- Sync `PendingCoverage::supersede` (standalone public form) cannot update a
  receipt a consumer already saved, and `AckToken` receipts hold the cumulative
  claim. Narrowed: `CoverageClaim::absorb` now collapses adjacent identical
  `Complete` proofs, so a clean single-domain walk is one proof per token and
  linear retained evidence. Residue: degraded evidence, and clean pages over
  distinct domains, still accumulate per page. A hard bound needs a durable
  evidence owner (a store row tokens reference) and a new acknowledgement
  contract. A cheaper in-process alternative, unbuilt: share report prefixes
  between receipts (persistent list) so memory is linear while each token
  still encodes standalone; serialized size stays cumulative.

## BUG-190 - A Graph subscription row this process does not know still 409s every subscribe for its resource

**Reported by:** the Graph calendar and contact scope discovery work (spar
review); narrowed by the shared-row fix.

A row the `WebhookStore` cannot see (a crashed previous process, a create in
this process whose response was lost, or a second factory) makes Graph answer
409 to every create for that resource until it expires, and the subscribe
fails whole-request. The product question is settled (recorded at
`run_subscribe` in `crates/graph/src/account/push/webhook.rs`): under the
single-writer contract, delete the verified orphan and create once more;
adopting is out because Graph cannot take a rotated clientState. The build is
blocked on a live Graph probe: what an Outlook 409 body carries (Microsoft
documents the message naming the existing subscription, in no structured
field), and how `resource` reads back on `GET /subscriptions` for `/me`
against `/users/{id}` and encoded folder ids. Matching on notification URL is
wrong (Graph's duplicate key is resource plus changeType). The build
constraints are listed at `run_subscribe`. No test scripts a create 409 yet;
the useful one (an unresolved duplicate fails the whole request, rolls back
this request's created rows, keeps earlier leases) belongs with the build.

## BUG-211 - The create-then-upload photo two-step has no identity when a create answers without one

**Reported by:** the Graph contact photo upload work (spar lateral).

The consumer-side rule is settled on `ContactCreate`'s doc: an id-less
create is saved with its photo pending, never replayed, and the photo
uploads only once identity is established independently or the user picks
the card. Residue: no automatic identity recovery. For Graph, a candidate is
a per-attempt marker written as a `singleValueExtendedProperties` value in
the create body and queried back by filter; it needs a live probe of the
create and filter round trip. Recovered before `contact_create` returns, the
id rides the existing `Created`; recovered later, it needs a bifrost-types
door.

## BUG-215 - Graph refuses a primary email it may be able to store

**Reported by:** the contact field-violation work (cold review, lateral).

Graph's write mapper refuses any `is_primary` email as `PrimaryUnsupported`,
because `emailAddresses` order is not a documented primacy carrier. Microsoft
documents `primaryEmailAddress` / `secondaryEmailAddress` /
`tertiaryEmailAddress` on the v1.0 contact, apparently writable. How they
interact with `emailAddresses` on create, replacement and clear is unverified
here, and the reader would have to project the same property for a round
trip. If they hold, the refusal could become a write. Needs a live probe
before build.

## BUG-875 - DedupeByClientId is projected where no client id is carried

**Reported by:** BUG-252 spar (lateral).

`reference/error-model.md` projects `DedupeByClientId` from any unresolved
Blocking `Created` or `Submitted` effect (`crates/types/src/error/partial.rs`),
but until `StepTargets::correlation` existed no record carried a client id,
and today only the JMAP draft replacement sets one. The guidance tells a
consumer to dedupe by a value most records do not hold. The projection should
distinguish duplicate risk (still gated) from whether the effect carries a
usable lookup, and stay effect-specific: a Message-ID that locates a created
Email does not establish that a later submission of it was accepted. A JMAP
per-operation keyword (written with the create, found by `hasKeyword`) is a
correlation that survives server header repair, at the cost of persistent
mailbox metadata; not built.

## BUG-405 - Graph REST ErrorItemNotFound on a shared mailbox may mask denial

**Reported by:** the EWS masked-absence fix (lateral, codex spar). Blocked on
a live probe.

A Graph REST 404 (`GraphSignal::NotFound` through `classify_by_status`) is
`AbsenceEvidence::Unqualified`, so the sync destroy read-back, the Graph
absent-subject skip and the `$batch` 404 skip in `mutation_item_outcome`
settle a message as gone on it. EWS documents `ErrorItemNotFound` for denied
access as well, and is `Ambiguous`; whether Graph REST does the same on a
delegated or shared mailbox (`/users/{id}/messages/{id}`) is undocumented and
unprobed. Microsoft does document a shared-calendar `ErrorItemNotFound` caused
by connection-specific ids, which is a routing hazard rather than denial. If a
probe shows REST masks denial, the REST 404 for a non-primary mailbox should
be `Ambiguous` at the Graph classifier.

## BUG-262 - Graph reschedule writes the deferred stamp without queue evidence

`reschedule_send` in `crates/graph/src/account/pim/send.rs` PATCHes
`PidTagDeferredSendTime` by the supplied handle and returns the handle on
success. Graph's PATCH acknowledgment confirms a property write, while the
contract needs evidence that a pending submission was rescheduled. The
current handle comes from the pre-submit draft id, and the PATCH carries
no queued-state guard. The documented Graph message update returns the
updated message, and message send returns an empty 202. Reading back the
stamp would still only establish the message property. The remaining work
needs a provider-backed queue identity and schedule change with confirmation,
or an owner ruling on withdrawing the existing reschedule capability. No
live Exchange probe was run.

- [Graph message update](https://learn.microsoft.com/en-us/graph/api/message-update)
- [Graph message send](https://learn.microsoft.com/en-us/graph/api/message-send)

## BUG-274 - Graph raw send cannot resume an import whose id was lost

An acknowledged MIME import without a usable id now records an unidentified,
blocking Created step. An ambiguous import failure records an uncertain Created
primary. The remaining gap is a handle that can identify that particular draft
for `draft_send`. Graph's MIME create body carries the original octets in
base64 and has no documented per-import correlation field. Message-ID can be
absent or shared by repeated imports. A recovery design needs provider-backed
correlation while preserving the caller's MIME bytes and existing Graph access.

## BUG-328 - The pause snapshot tracks acknowledgement writes only

**Reported by:** the cross-issuer token ordering fix (lateral, from a spar
review; read from source, not reproduced).

Decided (product yardstick): `pause` reports a subset of the rows the store
still holds, so only acknowledgement writes add to the snapshot and every
non-ack path that deletes or replaces rows removes the lanes it touches
before its store await (`SyncControl::forget_lanes_durable`,
`forget_all_durable`). Instrumented: scope and account resets, the
orchestrator's discard, the backfill read's purge settle, consumer
`persist_backfill`, lineage begin. Residue, all in files another agent owned
at the time: the acknowledgement path's calls of `discard_backfill` and
`settle_purge` (`engine/writer/acknowledge.rs`; both are free functions
without a control handle), the change-lane `settle_purge` on change reads,
sibling-partition compaction by an acknowledged write (`apply_transition`
drops siblings while `announce_durable` replaces only the written lane),
`persist_established` and reattach provisional insert, commit and rollback
deletes (`engine/writer/mod.rs`, `provisional.rs`), and the deletion deletes
made when the ledger cannot load. Each still lets `pause` list a row the store
no longer holds.

## BUG-396 - One observation can be debt-ingested more than once per attachment

**Reported by:** the spar of the folded-acknowledgement debt fix (lateral;
traced from source, not reproduced). Narrowed by the per-report stamp change:
folded and carried reports keep their own walk generation, and folded
admission works on the merged receipt.

A folded report's debt is admitted by its own acknowledgement
(`ClaimLookup::Folded`, `DebtLedger::admit_folded_debt` in
`crates/sync/src/cursor/ledger.rs`), by the acknowledgement of any later
prefix that folded it, and by the survivor's acknowledgement
(`persist_ack_request` in `crates/sync/src/engine/writer/acknowledge.rs`). An
entry a repair discharged between two of those is reopened by the same
observation: a redundant repair, or `OperatorBlocked` if its lineage budget is
spent. Folded admission reopens a discharged entry at any stamp, so an older
prefix's acknowledgement reopens one too. Since entries hold a list of
sightings, a re-admission of an OPEN sighting coalesces into it but still
stamps a fresh revision (deliberately: neither a generation nor a target names
a sighting), so a repair in flight against it is refused and planned again.
And folded admission no longer has its older-open gate, so an older prefix's
duplicate now refreshes that revision where it was ignored before. Cost, never
loss. Closing it needs an observation identity (the origin publication)
carried through absorb, carry-forward across streams, invalidation, and the
token codec, with writer-owned admission state reclaimed only when no copy can
be presented again; pruning by the persisted watermark was shown unsound
(codex spar 01a23dc7), and `(domain, generation)` is not an identity, since a
later attachment can reissue a generation the durable ledger never saw and one
walk stamp labels several reports (codex spar 01a23fe6).

Receiver departure can also cause a second ingestion through the carry-forward
slot. In `crates/sync/src/cursor/coverage.rs`, `disturb_establishments` retires
change publications in voided establishment windows, and `sweep_undelivered`
retires backfill publications that no remaining numbered receiver can
acknowledge. Both use `carry_and_forget` to preserve debt. An acknowledgement
submitted before departure can still replay the retired claim from its receipt
if it passes the writer's checks. The establishment path allows this through
`AckRequest::admitted_whole`.

A later same-scope publication or reset can ingest the carried copy again.
If a repair discharged the entry in between, it can reopen with its
`OperatorBlocked` policy intact. If the entry is still open, the duplicate
can refresh its revision and invalidate an in-flight repair result. The
`carried` slot merges claims, so one publication's share cannot be subtracted
without dropping others'. The same observation identity closes it.

## BUG-687 - Graph `$search` escaping is unprobed

**Reported by:** codex spar of T-rawq (source-traced; pre-existing).

`mailbox_search_url` (`crates/graph/src/account/pim/search.rs`) wraps the whole
KQL in double quotes for `$search` without escaping the quotes the generated
phrases add (`subject:"q3"` sits bare inside the wrapper), while a quote inside
a value is sent as backslash-quote and a backslash inside a value is now
doubled. Microsoft documents the backslash escape for directory objects only;
for mail it names the inner language as KQL. Nobody has checked against a live
mailbox what the wrapper consumes. A probe should send a trailing backslash, a
value holding backslash-quote, a raw phrase with quotes, and a multi-phrase
query, and compare the matches, not only whether the request is accepted. Raw
KQL holding a backslash is refused meanwhile, so a UNC path cannot be searched
raw on Graph.

## BUG-688 - A Gmail rule listed with a blank criterion cannot be recreated

**Reported by:** codex spar of T-rawq (source-traced; pre-existing shape).

`condition_from_criteria` (`crates/google/src/account/filters.rs`) maps every
present criterion to a leaf, `Some("")` and `Some(" ")` included, and
`criteria_from_condition` now refuses a blank operand, so such a listed rule is
refused on recreation. Reading a blank as absent was rejected: Gmail does not
document that an explicitly present blank equals an omitted field, and for
`negatedQuery: " "` the two readings differ (match nothing versus no
restriction), which would misreport a rule that deletes or forwards. Whether
Gmail ever returns such a criterion, and what it matches, needs a live probe;
the probe's answer decides between canonicalizing on read and keeping it as a
native-field-only value.

## BUG-642 - A Graph reply threads for its recipients but not in the sender's own conversation

**Reported by:** codex spar of T-gdraft, lateral.

Live question only; nothing hermetic is left. Structured Graph replies carry
threading as `String 0x1042` / `String 0x1039`
(`crates/graph/src/account/pim/drafts.rs`), and Graph thread queries
(`crates/graph/src/account/pim/threads.rs`) key on `conversationId`. MS-OXOMSG
derives the conversation id from the PidTagConversationIndex GUID when index
tracking applies, with a conversation-topic fallback, so whether the sent copy
lands in the parent's conversation is unknown. Check against Exchange Online:
does a structured reply's sent copy get the parent's `conversationId`, and if
not, does Graph accept and preserve a stamped conversation index through draft
create and send. `createReply` stays ruled out.

## BUG-643 - Graph inventory reads no reply threading for a draft

**Reported by:** codex spar of T-gdraft, lateral; narrowed by T-gthread.

`message_hydrate` and `thread_hydrate` now read a draft's threading from its
extended properties (one by-id GET per property, single-id filtered
`$expand`). Left: (1) the inventory lane (`inventory_entry_from_value` in
`crates/graph/src/account/inventory.rs`, used by the delta walk and the
`$batch` metadata reads in `get.rs`) still reads headers only, so a draft's
`InventoryEntry` shows no threading and disagrees with its hydration. Delta
documents `$expand`, but whether the filtered expansion is accepted, whether a
property-only write produces a delta row, and that resumed cursors keep their
old query shape are live questions. (2) Live confirmation that Graph accepts
the hydration follow-up's query shape (a refusal fails every draft reopen),
and that Graph omits the expansion only when nothing matched rather than
ever dropping it silently, since an omission reads as a clear.

## BUG-645 - A Graph series start moved via a UTC round-trip may rezone the series to UTC

**Reported by:** codex spar of T-grec (bz bifrost#11), lateral. Suspected, not
confirmed against Graph.

Graph event reads use `Prefer: outlook.timezone="UTC"`, so a consumer that edits
a recurring event's start and sends it back sends `start.timeZone: "UTC"`
(`crates/graph/src/account/calendar.rs`, `graph_time`). The range start and its
`recurrenceTimeZone` are now dated and written in the series zone, but if
Exchange expands occurrences at the wall clock of `start.timeZone`, a weekly
Oslo 00:30 meeting would sit at 23:30 UTC and drift by an hour across DST.
Rewriting the emitted start into the series zone would fix it, but changes the
start zone the consumer sent: a product decision. Needs a live check of an
occurrence after a DST boundary before a design.

## BUG-696 - A Graph range empty only by its interval phase is written

**Reported by:** codex spar of T-grecend, lateral; narrowed by T-guntil.
Needs live Graph.

`range_provably_empty` (`crates/graph/src/calendar/recurrence.rs`) refuses a
range in which no date matches the pattern with the interval and
`firstDayOfWeek` ignored. A range whose only candidate falls in a week, month
or year the interval skips (Tuesday start, every-other-week Monday-only, end
the next Monday) is still written. Graph's documentation leaves the interval
phase for an off-pattern start open: its own every-other-month first-Thursday
example from August 29 puts the first occurrence in September, which the
Exchange start-month phase model does not. A live write of such a series, read
back with its occurrences, decides which phase Graph counts from, and then
whether a phase-aware walk can refuse these too.

## BUG-763 - A Graph all-day write with both bounds is not checked for one zone

**Reported by:** T-gbound spar (codex), lateral. Read from source, not run.

Graph wants an all-day event's start and end at midnight in the same zone.
`graph_time` (`crates/graph/src/account/calendar.rs`) writes each all-day
bound in its own zone (an unzoned one as UTC), and neither create nor a
two-bound patch compares the two emitted zones: `validate_end` on two dates
checks only their order. A start in `Europe/Oslo` with an unzoned end goes out
as two different zones. Whether Graph refuses it or shifts a bound is
unverified; the client could refuse it before I/O, or write the date pair in
one zone.

## BUG-760 - The Graph REST read takes a stored all-day bound's date from its UTC projection

**Reported by:** T-gallday spar (codex), lateral. Unverified against a live
server: hermetic tests cannot settle it.

`event_time` and `RecurrenceAnchor::of_stored_start`
(`crates/graph/src/calendar/recurrence.rs`) read an all-day bound fetched under
`Prefer: outlook.timezone="UTC"` by taking its date directly. If Graph projects
a Tokyo all-day Monday as Sunday 15:00 UTC, the row and a startless
replacement's anchor are a day early; the EWS reader already handles all-day
reads differently (see `reference/graph/public-folders.md` "Projection and
occurrence keys"). A live fetch of a non-UTC all-day
event under that `Prefer` decides whether the REST read needs the same
treatment. Until it is settled a patch carrying one all-day bound is refused
`Unsupported` (`graph_event_from_patch`); with the stored civil date and zone
established, such a patch could be written in the untouched bound's zone and
ordered against it.

## BUG-736 - An outstanding backfill discard request can outlive every owner in its attachment

**Reported by:** T-sync5 spar (codex), lateral; narrowed by T-sync6 and by
the BUG-736 landing (spar codex 01a254d4).

Landed: a replay's freshly committed completion marker now settles the
scope's current request (`PendingCoverage::settle_backfill_discard_by_proof`,
called from `persist_ack_with_gap`), so the main path - failed pre-retry
delete, from-scratch retry, marker acknowledged - no longer leaves the request
standing. Residue, with no owner inside the attachment:

- A retry whose marker never commits (withheld for `OpenDebt`, never
  acknowledged, store write refused) leaves the request until detach; permits
  answer `Superseded` and `begin_walk` restarts from scratch meanwhile.
  Reopening the incarnation from `BackfillScan::select` was sparred and not
  built: the reopen decided at select can be overtaken by the marker's
  acknowledgement (which settles the request), and the ordinary pre-retry
  discard uses an unrecorded `backfill_discard_for_walk`, which the writer
  accepts on the fence alone, so it deletes the completion the proof just
  committed. A fix needs the retry bound to the recorded request (cancelled
  if the proof settled it, re-judged if a newer loss replaced it), backoff
  charged when a retry starts, and still has an ack-starvation loop on a
  delete-refusing store with a slow consumer. A bare orchestrator delete
  sweep was refused for the same reason: it fences the pending marker.
- Subscriber-gated and parked walks: both `wait_for_real_subscriber` gates
  precede scope selection, so a parked walk whose watermark moved is never
  re-judged while only a checkpoint-helper consumer remains, and that
  consumer's permits answer `Superseded` indefinitely.
- Cross-attachment: if detach's delete fails, the row past the hole survives
  into the next attachment. A bare durable purge mark was refused (every
  backfill read settles it first, and `run_backfill_orchestrator` records a
  failed attempt on a read error without walking, which is the refused
  hold-the-walk across detach). The shape is durable scratch-replay intent:
  reads expose the lane generation for a scratch walk and ignore position and
  marker, cleared in the same store write as a qualifying completion. If it
  is taken from the copy's failure path, recheck and claim the request under
  the coverage guard after the failed await, so a stale request a scope
  deletion or reset owns is left to it.

Verified not a defect: a delayed duplicate request under the same reset fence.
Recorded copies are refused unless an equal map entry stands (070d1b67), and
every orchestrator walk discard is awaited inline before the next selection.
Separately, a loss recorded while a consumer persist's store write is in
flight is not seen by that persist's watermark check.

## BUG-657 - JMAP cannot change the attendee list of a single edited occurrence

**Reported by:** T-joverride (bz bifrost#18), residue of the landed occurrence writes.

Update, delete and RSVP of a JMAP occurrence id `{native}#{key}` now write its
`recurrenceOverrides` entry (`update_occurrence` and siblings in
`crates/jmap/src/sync/calendar_ops.rs`). A changed attendee list on one
occurrence is still refused `Unsupported`: the attendee encoder
(`reconcile_participants`) replaces the whole participant map, and stored on
one occurrence that map would stop every later series RSVP from reaching it. Writing per-participant pointers
against the effective map, keeping participant ids, would lift the refusal.
Also: the `ScriptedQueryTransport` double acknowledges `/set` only for id
`one`, so the occurrence write tests inspect the request and discard the
result; they cannot catch a write that is encoded right but always reports
failure.

## BUG-1095 - CalDAV mailto attendees are not decoded or encoded as RFC 6068 URIs

**Reported by:** codex review of the shared CalendarAddress change, pre-existing.

`crates/caldav/src/ical.rs` `mailto` strips the scheme and keeps the rest
verbatim, and `push_cal_address` writes `mailto:` plus the raw mailbox. So
`mailto:ops%3Fwest@example.test` projects as `Email("ops%3Fwest@...")` (a
copy to JMAP encodes the `%` again and invites a different mailbox), a
mailbox holding `?` is written as a URI query, and a comma-separated
recipient list projects as one mailbox. JMAP's `mailto_email` /
`mailto_calendar_address` already do this right; CalDAV should share one
decode and encode rule.

## BUG-1096 - CalDAV attendee edits and RSVP drop ATTENDEE parameters on retained rows

**Reported by:** codex spar and review of the shared CalendarAddress change, pre-existing.

The patch splice removes every projectable ATTENDEE line and rewrites each
from the shared model with only the address, `CN`, `ROLE` and `PARTSTAT`.
A retained attendee loses `RSVP`, `CUTYPE`, `SENT-BY`, `DELEGATED-*`,
`SCHEDULE-AGENT` and `X-` parameters when another attendee is edited or the
user RSVPs; dropping `SCHEDULE-AGENT=NONE` turns server scheduling back on
for that attendee. Matched rows should keep their raw line and change only
the edited fields; RSVP should edit only the answering row's `PARTSTAT`.

## BUG-1097 - CalDAV RSVP cannot answer as or to a non-mailto calendar user

**Reported by:** codex review of the shared CalendarAddress change, pre-existing limit.

Discovery (`crates/caldav/src/client.rs`) keeps only the first `mailto:` of
`calendar-user-address-set`, the reply finds the answering attendee by
mailbox only, and an organizer whose address is a URI is now refused
`Unsupported` before posting. RFC 6638 allows principal URIs as calendar
user addresses, so an invitation using one is visible but cannot be
answered. Needs the principal's full address set, a unique match on any of
them, and outbox `Originator` / `Recipient` built from the real addresses.

## BUG-1098 - JMAP participant comparison and role vocabulary gaps

**Reported by:** codex review of the shared CalendarAddress change.

`same_calendar_address` applies only scheme case and percent normalisation
to non-mailto URIs, so `https://CAL.example.test/users/./ada` and
`https://cal.example.test/users/ada` differ: an edit naming the second
spelling deletes and recreates the participant, create can split owner and
attendee, RSVP can miss the account's row (RFC 3986 s6.2.2 host case and
dot-segment removal). Separately, `attendee_role` refuses the JSCalendar
`required` and `informational` roles: a mailbox participant carrying one
fails the whole read, and a URI participant carrying one is left out of the
projection.

## BUG-1099 - JMAP create writes no organizerCalendarAddress

**Reported by:** codex spar of the shared CalendarAddress change, pre-existing.

A created event names its organizer only as an `owner` participant. The
JSCalendar draft JMAP Calendars draft-26 cites requires the event-level
`organizerCalendarAddress` when participants have scheduling addresses, and
it is the property that identifies the scheduling organizer; reads ignore it
too (it is only listed among ignored override properties).

## BUG-869 - Deleting a JMAP event or occurrence sends no scheduling message

**Reported by:** codex spar of BUG-657, product gap.

`delete_if_version` destroys a series and `delete_occurrence` excludes one
occurrence, both without `sendSchedulingMessages`. An organizer deleting a
meeting in Outlook expects attendees to get a cancellation, and an attendee
deleting one expects the organizer to be told they will not attend (or
nothing, by choice). Draft-26 s5.9.2 describes the organizer CANCEL for both
an excluded rule-generated slot and a removed added slot. Needs a decision on
which side sends what, applied to both delete paths.

## BUG-743 - A genuine JMAP or CalDAV time edit cannot say whether its length is nominal days or exact hours

**Reported by:** codex spar of T-calzone, proposal (not a defect in the change).

The shared model carries an event's extent as two bounds only. An echo of a
read now keeps the stored duration (JMAP writes no time field, CalDAV keeps
DURATION), but a genuine edit, or a create from a projected event, derives the
duration from the two bounds: JMAP writes the most whole days that fit, so a
24-hour recurring meeting the caller meant as `PT24H` is written `P1D` and its
later occurrences follow DST instead of elapsed time. Fixing it means carrying
extent intent on `CalendarEvent` / `EventPatch` / `EventCreate` (for example a
`Duration { days, exact }` beside or instead of `end`), projected by every
provider. A shared-model product decision; nobody has ruled on it.


## BUG-805 - Verify EWS FindItem threading for long public-folder References

**Reported by:** codex link of BUG-684, lateral. Suspected, unverified
against Exchange.

Microsoft's FindItem documentation limits streamable properties to the first
512 bytes (255 characters for Unicode). Public-folder inventory projects
`PidTagInternetReferences` from the FindItem response. If Exchange applies
the limit to this extended string property, the inventory chain can lose
recent ancestors or end in a partial Message-ID while GetItem carries the
full value. Verify whether this applies to the extended property and, if so,
decide how to recover complete threading without point-reading every listed
post.

[FindItem operation](https://learn.microsoft.com/en-us/exchange/client-developer/web-service-reference/finditem-operation)


## BUG-815 - SMTP wire preflight does not verify each entity's transfer encoding

The raw SMTP preflight checks transport framing and exposed headers, but
the BODY parameter applies to the transaction as a whole. For example,
`Content-Transfer-Encoding: 7bit\r\n\r\ncaf\xe9` is eligible for
BODY=8BITMIME even though the MIME entity explicitly promises ASCII. A
binary sibling also allows the transaction to carry NUL in a part
explicitly declared 7bit. Per-entity encoding validation needs to account
for a multipart container's declared encoding and its children's
encodings. Source-traced while adding SMTP wire preflight.

## BUG-825 - A claims challenge on an anonymous Graph request is offered as the account's sign-in

**Reported by:** the claims-challenge delivery fix (spar review, lateral).

`execute_aux` in `crates/graph/src/client.rs` sends `AuxTarget::Anonymous`
requests (pre-authenticated upload-session URLs) with no account bearer, but
their failures enter the same Graph error funnel. A 401, or a 403 carrying a
Bearer `insufficient_claims` challenge, from such an endpoint therefore
classifies as the account's `ReauthorizationRequired` and its claims ride
`RemediationAction::Reauthorize`, although the endpoint never saw the token a
sign-in would replace. The 401-as-reauthorization half predates the claims
payload. A fix needs credential provenance on the error context (did this
request carry the account's token?) so only an authenticated request's
challenge drives account recovery; what an unauthenticated upload's refusal
should be instead (likely a restart of the upload session) is part of it.

## BUG-826 - No in-request claims-aware token refresh

**Reported by:** the claims-challenge delivery fix (spar, lateral; a proposal,
not a defect).

On a 401 claims challenge bifrost-net calls the ordinary
`TokenSource::refresh_if_unchanged`, so a source that could satisfy the claims
silently (MSAL silent acquisition with `claims`, which covers many Continuous
Access Evaluation events) never learns them in-request; the request ends in
`AuthLost` carrying the challenge and the consumer recovers out of band. A
`refresh_with_claims(used, &ClaimsChallenge)` hook, defaulting to the ordinary
refresh and threaded through `OAuthRefresher`'s single flight, would turn
those into a transparent retry. It needs a ruling on flight keying (waiters
with different claims) and does not cover 403 or `$batch` challenges, which
have no refresh path.

## BUG-995 - JMAP cannot select the legacy recurrence dialect without a stored spelling

A create or an edit whose stored row omits both rule properties uses the
draft-26 `recurrenceRule` object. Legacy servers that only implement the
`recurrenceRules` array share the same Calendars capability URI. Supply a
reliable dialect signal for these writes so a legacy server cannot reject
or ignore the intended recurrence. A write must not probe by submitting
both properties or by retrying an ambiguously acknowledged create.

## BUG-1070 - CalDAV RSVP treats a pending outbox POST as a committed reply

**Reported by:** DAV DELETE completion audit (lateral, source-traced).

`CalDavClient::post_schedule_reply` uses `DavDispatch::send_status_request`,
which accepts a top-level 202. `CalDavAccount::event_rsvp` then updates the
event and treats the organizer reply as committed in its partial-commit
record if the update fails. Distinguish acknowledgement of the POST from
a confirmed scheduling reply before editing the event or recording the
submission as committed.

## BUG-1071 - Redirected DAV DELETE loses earlier removal candidates

**Reported by:** DAV DELETE completion audit (lateral, source-traced).

`DavDispatch::dispatch_once` tracks possible write targets across redirects
for MOVE and selected PUTs, but excludes DELETE. The attempt ledger can
treat a redirect as possibly committed. A later DELETE response confirms
only the final URL, and an inconclusive result names only that URL. Track
distinct earlier DELETE targets where removal remains possible, and
reconcile them even when the final hop confirms completion.
