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

## BUG-855 - IMAP attachment-name matching misses across a final sigma

**Reported by:** the JMAP client-verified attachment-name search (spar lateral).

IMAP's local `Attachment(Name)` evaluator (`crates/imap/src/account/search/`)
compares lowercased strings. `str::to_lowercase` applies the final-sigma rule,
so a filename "ΟΣ.pdf" folds to "ος.pdf" while the term "Σ.pdf" folds to
"σ.pdf": the literal substring misses, and `Not(Name)` shows that message as
a false hit. The JMAP verifier folds per character (`char::to_lowercase`) for
this reason; IMAP should use the same context-free fold on both operands.
Not verified by running code on the IMAP side.

## BUG-209 - A Graph card cannot open while its photo is unreadable

**Reported by:** the Graph contact photo upload work (spar lateral).

The REST Graph `contact_get` reads `photo/$value` and projects the photo (a
404 projects none). Residue: a non-404 photo failure fails the whole card read,
because `ContactCard` cannot say "card read, photo unknown" and projecting
`None` would mislead an upload verifier. An Outlook user expects the card to
open during a photo outage. Needs a bifrost-types ruling: an on-demand
photo-read door on `Account` (with the sync passthrough and IMAP's composed
CardDAV forward), or a photo-state slot on the card, after which Graph's
`read_photo` stops failing the read.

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

## BUG-212 - A copy flow cannot preview what a destination will refuse without attempting the write

**Reported by:** the contact field-violation work (spar lateral).

`AccountError::field_violations` names everything a contact write cannot store,
and the refusal runs before any I/O, so it doubles as a preflight for a caller
ready to commit any valid payload. A copy preview that must show the user what
will be dropped BEFORE creating anything has no safe call: on a storable
payload the write succeeds. A dry-run door backed by the same mapper (Graph's
`map_graph_fields`) would close it; whether it is a trait method or a
per-provider validator needs a ruling.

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

## BUG-920 - JMAP draft update validates uploaded handles after staging cleanup

**Reported by:** the inline-resource removal work (lateral, codex spar).

`draft_update` (`crates/jmap/src/sync/pim/draft_update.rs`) now plans the
rebuilt body before `settle_stagings` and any upload, but the caller's
`attachments_uploaded` handles are decoded and route-checked only inside
`body::attachment_parts`, after the staging cleanup and after the inline
uploads. A malformed handle, or one whose source account left the session,
refuses the edit with the cleanup and uploads already done. Decoding and the
session route check are local and could join the preflight; the `Blob/copy`
itself must stay a write. Separately, a cleanup that advances the Email state
forces a re-read and the inline bytes are uploaded again on the next attempt.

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

## BUG-399 - An unplaceable thread-search hit strands the rest of the walk

**Reported by:** the Graph thread-search fix (latent; traced from source, not
reproduced; a proposal for `bifrost-types`, needs a ruling).

JMAP (an email without `threadId`) and Graph (a hit without a usable
`conversationId`, which Graph's CSDL leaves nullable) both fail a thread
search page as `Protocol(ContractViolation)` for a hit they cannot place in a
thread, because no `Page` lane can name it. That withholds the page's good
threads AND its continuation; the error is terminal, so a server that keeps
returning the hit blocks every later page and shared mailbox of the walk.
The fix would be an explicit unplaceable-hit lane on the thread-search result
in `crates/types` (the owner-qualified message id plus reason, with valid
threads and the continuation kept), consumed by both crates, so a UI can show
the hit as a lone message. Neither provider has been observed sending such a
hit.


## BUG-860 - A pooled IMAP session's view is checked once, at dial

**Reported by:** codex cold review of the message-view change (source-traced;
pre-existing).

`Pool::dial` compares a new member's `Utf8View` with the account's after
initialization, and never again. The driver keeps adopting live CAPABILITY
responses, and `SessionCapabilities::utf8_mode` derives rev2 mode from them,
so a rev2 session without `UTF8=ACCEPT` whose later CAPABILITY changes what
is active could leave UTF-8 mode while every account lane still admits and
mints ids under the pinned `Rev2` view (`envelope::WireView`). Whether any
server does this is unprobed; a fix re-checks the view where a checkout is
handed out, or freezes the wire mode once the account view is pinned.

## BUG-861 - A UID partition window carries no message view

**Reported by:** codex spar and cold review of the message-view change
(source-traced).

`bifrost_types::UidWindow` and the IMAP `InventoryPartitioning::UidRange` plan
carry UIDVALIDITY and a bound but no view, so the partition stream checks only
UIDVALIDITY and stickiness. Engine-owned windows are safe: a reopen in another
view relists under a new generation, the new lineage purges backfill rows, and
a completion stamped with another generation fails. A caller that keeps a raw
window across a view change can still run it to completion under the new view
with bounds observed in the old one. A fix needs a view (or an opaque
generation) in the shared window type, which is a `crates/types` change.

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
reads differently (reference/graph.md). A live fetch of a non-UTC all-day
event under that `Prefer` decides whether the REST read needs the same
treatment. Until it is settled a patch carrying one all-day bound is refused
`Unsupported` (`graph_event_from_patch`); with the stored civil date and zone
established, such a patch could be written in the untouched bound's zone and
ordered against it.

## BUG-820 - Account clear pass 2 takes discard requests recorded after its own fence raise

**Reported by:** BUG-666 spar (codex), lateral. Read from source, not run.

`reset_account_for_schema_recovery` (`crates/sync/src/engine/writer/reset.rs`)
raises the pass-2 fence with `invalidate_account`, then awaits
`reconcile_checkpoint_write`, and only then calls `take_backfill_discards`, so
it can take a request recorded after the pass-2 raise - current, and about a
walk the clear did not outdate. After a committed clear it is dropped without a
purge; after a failed one it becomes a purge mark (conservative). The comment
"A request recorded after pass 2 is current and stays outstanding" is not what
the code guarantees. Shape: take the requests in the same coverage cut as each
fence raise (as a scope deletion now does with `invalidate_scope_deleting`).

## BUG-821 - A refused-publication loss recorded after detach's copy is never sent

**Reported by:** BUG-666 spar (codex), lateral. Read from source, not run.

Teardown makes the receiver-departure sweep inert, but
`PendingCoverage::note_undelivered_publication`
(`crates/sync/src/cursor/coverage.rs`) has no teardown check, and timed-out
workers are aborted without joining. A worker can record a scope's first loss
after `detach` took its one-shot `outstanding_backfill_discards` snapshot, so
that scope is absent from the worklist, the request dies with the attachment,
and the rows past the hole survive into the next one. Pre-existing (the old
drain had the same one-shot cut). Covering it needs a cutoff that synchronizes
with every loss producer, or a re-snapshot after the workers are gone.

## BUG-736 - An outstanding backfill discard request can outlive every owner in its attachment

**Reported by:** T-sync5 spar (codex), lateral; narrowed by T-sync6.

A current discard request is settled only by a successful unbounded discard.
The orchestrator's pre-retry discard now distinguishes a delete that happened
from a stale request (`DiscardReply` / `DiscardOutcome` in
`crates/sync/src/engine/backfill.rs`) and does not walk on a stale one. A
FAILED delete still lets the retry walk from scratch, deliberately: holding
the walk was built and refused, since a store that keeps refusing deletes
would withhold the scope's inventory for the whole attachment. So that retry
can publish its marker on an unchanged watermark and settle with the request
still outstanding, and nothing schedules another discard. The orchestrator
also waits for a real subscriber and checks for a coverage barrier before its
discard, so a consumer driving backfill only through the checkpoint helper, or
an operator-blocked barrier, defers it indefinitely; receiver departure and
lag record requests after the publishing walk ended. Until detach drains the
request, consumer backfill permits on the scope answer `Error::Superseded`
and `begin_walk` restarts from scratch; if detach's delete also fails, the row
past the hole survives into the next attachment, which no longer has the
in-memory restart note.

Proposed shape, from the T-sync6 spar: an owner keyed to the outstanding
request rather than to whether the scan plans another walk, behind a shared
per-scope backfill admission gate that covers pages AND completion markers
(`emit_backfill_complete` carries only the fence and watermark), so an
independent delete cannot retire a parked walk's registered pages and then let
its marker certify completion. Two milestones: a replay OFFERED settles the
scan; a replay durably PROVED (a from-scratch walk bound to the exact request,
its page prefix applied, its `complete:v2` committed, which already compacts
the scope's rows) retires only that request, keeping a newer loss. Such an
owner could also let permit issue repair the loss in its own turn. Neither
`backfill_discard_is_current` nor the stale reply catches a delayed duplicate
request under the same reset fence after an earlier discard settled it.
Separately, a loss recorded while a consumer persist's store write is in
flight is not seen by that persist's watermark check.

## BUG-850 - A MOVE whose outcome is unknown does not say where to check

**Reported by:** codex spar of BUG-731, lateral.

`DavDispatch::move_resource` (`crates/dav-core/src/dispatch.rs`) answers a
MOVE dropped mid-flight, and a 207 it cannot read, with
`Reconcile(CheckTarget)`, but the error carries no structured target: the
`Destination` the answered hop actually sent (rebased across redirects, see
`Evidenced::sent_destination`) is dropped. Absence at the source alone cannot
tell a landed move from a delete elsewhere, so a consumer reconciling has to
reconstruct the destination itself, wrongly after a redirect.

## BUG-905 - DAV collection markers can use the suffix after child markup

**Reported by:** DAV status and href fix, lateral. Verified from source.

The shared XML readers still reset the text accumulator at child elements
inside ordinary property values. For example,
`<D:sync-token>stale<D:x/>fresh</D:sync-token>` under a successful propstat
feeds `fresh` to CalDAV through `parse_collection_property_in_namespace`.
The collection-property test pins the same suffix behavior for `getctag`.
An invented marker can suppress changes or establish the wrong sync frontier.
Audit other text-only properties before changing their decoding.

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

## BUG-917 - Non-mailto JMAP attendees have no shared representation

JMAP keeps participants with non-mailto scheduling URIs and no email in
the stored participant map, but omits them from the shared attendee list.
`EventAttendee.email` cannot represent a native scheduling URI. Add a
shared identity representation so an Outlook user can see and edit these
attendees without treating their scheduling URI as an email address.

## BUG-930 - JMAP event create can write two participants for one organizer

`participants_from_event_create` writes an explicit organizer and every
attendee as separate participants. A caller creating a meeting with the
organizer also listed as a chair can send two participants with the same
`calendarAddress`. RSVP selection then refuses that identity as ambiguous.
Reconcile matching organizer and attendee entries at create while keeping
the organizer role and the attendee's participation information.

## BUG-931 - JMAP attendee edits refuse an unchanged missing status

The read path projects an absent `participationStatus` as `Unknown`.
`validate_shared_attendees` refuses that value on every series attendee
patch, even when the stored participant matched and its status would stay
untouched. Editing one invitee can therefore fail because a different
invitee has no stored status. Allow matched unknown values to survive
unchanged while refusing unsupported values on new participants.

## BUG-866 - JMAP update allows organizer-only edits on a received invitation

**Reported by:** codex spar of BUG-657, latent defect.

JMAP Calendars draft-26 s5.9 says a client must not edit non-per-user
properties (title, time, attendees, ...) of an event whose `isOrigin` is
false; only per-user ones (`freeBusyStatus`, alerts, keywords, ...) and the
user's own participation. `update` in `crates/jmap/src/sync/calendar_ops.rs`
sends any edit, series or occurrence, without looking at `isOrigin`. An
Outlook attendee cannot retitle the organizer's meeting either; the edit
should be refused before the write, per field.

## BUG-867 - JMAP override reader applies pointers JSCalendarbis tells servers to ignore

**Reported by:** codex spar of BUG-657, latent defect.

`IGNORED_OVERRIDE_PROPERTIES` in `crates/jmap/src/sync/calendar_mapping.rs`
is RFC 8984's list, matched on the first token only. Draft-26 builds on
JSCalendarbis-10, whose s4.3.4 ignored paths include deeper ones such as
`participants/*/calendarAddress`. The reader applies such a pointer, so a
projected occurrence can show a value the server does not. The occurrence
RSVP refuses that case; the reader itself still needs one dialect, applied on
both the read and the write side.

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

## BUG-830 - IMAP draft submission attributes an omitted FETCH body to the caller

**Reported by:** review of the shared IMAP hydration body selector (read from
source).

In `crates/imap/src/account/compose/mod.rs`, draft submission folds the FETCH
rows for the requested UID and decodes the whole body. If the tagged OK
includes a UID-bearing row without the requested body bytes, the code stops
before SMTP but uses `pim_malformed`, reporting `Request(Malformed)` with
`ClientBug` recovery. A live draft with an omitted payload should report the
provider omission as `Protocol(MissingField)` under `DraftSend` and retain
evidence that submission was unsent. The no-row case needs its own absence
classification.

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

## BUG-890 - A stalled 412 diagnostic body hides a state conflict

**Reported by:** the stalled auth refusal fix (lateral).

In `crates/net/src/request.rs`, `read_capped_response_body` still returns an
acknowledged timeout when the total deadline expires while draining an
unselected 412. The 412 remains in attempt history, but the terminal timeout
drives classification. Consumers of the shared HTTP classification lose the
concurrency conflict that would tell them to refresh stale state before
retrying the write.
