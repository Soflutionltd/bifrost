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

## BUG-1170 - A subsumed backfill page retains its whole receipt where it needs only identity and delivery facts

**Reported by:** BUG-176 spar (lateral, a proposal rather than a defect).

`SubsumedPage` in `crates/sync/src/cursor/coverage.rs` holds a full `AckToken`
(an `Arc<PublicationReceipt>` with its coverage claim), but the departure sweep
and capacity accounting read only its identity, `delivered_at` and readers, and
a folded acknowledgement reads evidence from the token the consumer presents.
Since claims share storage (`ReportList`), retention is already linear; slimming
the record to identity plus the small authority fields would also let old proof
branches be reclaimed once no consumer token or pending claim names them. The
same applies to the folded watermarks that hold whole tokens only to compare
them. Check every reader of `page.id` (retire, ack lookup in reverse, eviction
carry-forward of `claims.pending`) before narrowing.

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

## BUG-1160 - An acknowledged unnamed JMAP replacement lacks keyword lookup evidence

When the server acknowledges a draft replacement without a usable Email id,
`draft_update` returns an unidentified `DraftUpdated` and retains the
original. If the server also repaired the Message-ID, searching for
`written_message_id` can miss the replacement. Both JMAP replacement
writers already attach a recovery keyword, but only uncertain create errors
expose it. Expose the keyword on the acknowledged unnamed outcome so the
consumer can look up the saved copy without replaying the edit or treating
a match as authority to delete the original.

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

## BUG-1190 - Consumer-routed deletion leaves both lanes exposed before the writer reset

**Reported by:** the provider lifecycle deletion fix (lateral, source-traced).

An unmarked `ReopenRequest::ScopeDeleted` reaches `handle_deletion` without
an ingress retirement. The listener moves the scope epoch and fence and
removes the cursor before it queues `reset_scope_for_deletion`. A pause
during that queue wait can report either lane, and a value-form
`record_checkpoint` ahead of the reset can still announce either one. The
reset withdraws them only when the writer handles it. This path needs its own
cut with both-lane retirement admission while preserving the consumer route's
purge and listener ordering semantics.

## BUG-1191 - Topology absence can expose condemned checkpoints before registration

**Reported by:** the provider lifecycle deletion fix (lateral, source-traced).

On full reattach, `cutover_topology` raises the epoch and fence for absent
scopes in the callback before `retire_in_cut` takes lane admission. A writer
can announce either lane in that interval. The targeted topology cut calls
`retire_in_cut` first and holds lane admission, but
`post_ingress_if_open` runs the cut before it withdraws the rows. A pause
reads its snapshot without that lock and can still report the condemned rows
during either cut. Preserve the targeted cut's refusal semantics when
arranging the withdrawal before any irreversible topology effect.

## BUG-396 - A copy of a proof-closed sighting still reopens it

**Reported by:** the spar of the folded-acknowledgement debt fix (lateral;
traced from source, not reproduced). Narrowed by the sighting-identity change:
every claim report carries a `ReportOrigin`, each obligation a
`(origin, ordinal)` identity, and a copy of a sighting an entry holds open or
a bound repair closed is no admission (see "Sighting identity" in
`reference/sync/coverage.md`).

Residue: a proof sweep records no identity, so a later copy of a sighting a
proof closed (a carried copy outliving a receipt whose acknowledgement proved
it, an older prefix's folded acknowledgement after the survivor's) reopens
it: a redundant repair per surviving copy, or `OperatorBlocked` in a spent
lineage. Cost, never loss. Recording proof closure is unsafe as it stands:
the survivor ingests its claim in order, and a proof ahead of a degraded
report a folded prefix already admitted must leave that report owed. Closing
it needs a proof-ordering contract that says when a proof was entitled to
settle a sighting at its position in the claim. Also cost-only: an
observation's alias list is capped, so a report with more than the cap of
same-evidence obligations for one key loses its earliest identities.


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
the BUG-736 landings (spar codex 01a254d4, 01a255aa).

Landed: a replay's committed completion marker settles the scope's current
request (`settle_backfill_discard_by_proof`); the orchestrator's subscriber
gate settles current requests while no stream subscriber exists
(`wait_for_subscriber_servicing_discards`); every orchestrator delete is bound
to the exact request-map entry it observed, which carries a loss revision
(`LossStamp`, `backfill_loss_authority`), and a walk with no request standing
resumes instead of deleting. Residue:

- While a stream subscriber stays, a retry whose marker never commits
  (withheld for `OpenDebt`, never acknowledged, store write refused) leaves
  the request standing and helper permits answer `Superseded` until the
  subscriber leaves or detach. The retry's own deletes are now bound to the
  request, so a reopen at `select` bound the same way is no longer refused for
  deleting a committed proof; it still needs backoff charged when a retry
  starts and has the ack-starvation loop on a delete-refusing store with a
  slow consumer.
- Fusion-owned scopes are excluded from the gate's service (the set is fixed
  at attach), so a helper-only consumer on one stays refused while the
  request stands. Whether the service may delete under a fusion walk in
  flight was not established.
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

## BUG-1195 - A lineage begin the store refused lets a helper permit resume past a lost page

**Reported by:** BUG-736 cold review (codex), lateral; pre-existing.

`open_lineage_begin` raises the scope fence before `begin_scope_lineage`'s
store write. If the store refuses, the old backfill rows survive and the
scope's discard request is left stale (recorded under the old fence), with
nothing converting it into a purge mark. The orchestrator now treats any
standing request as condemning the rows (`backfill_loss_authority`), but
`issue_backfill_permit` refuses only on a CURRENT request
(`backfill_loss_outstanding`) and the subscriber gate's discard service sends
only current requests, so a checkpoint-helper consumer can read the row past
the hole and persist from it. Fix direction: on a refused or ambiguous begin,
carry the stale request into a durable backfill purge mark the way a
row-preserving reset does (`carry_backfill_loss`), or have permit issue refuse
on any standing request and let the gate service delete stale ones under the
current fence.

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

## BUG-1135 - CalDAV RSVP can submit twice on an auto-scheduling server

**Reported by:** CalDAV RSVP outbox audit (lateral, source-traced).

`event_rsvp` explicitly submits an iTIP REPLY, then issues a PUT changing
the attendee's PARTSTAT. On an RFC 6638 auto-scheduling server, that PUT can
itself send a REPLY when the organizer's SCHEDULE-AGENT defaults to SERVER
(section 3.2.2.3). The organizer can receive two answers to one action.
Choose the submission path using the server scheduling mode and the
event's scheduling agent.

## BUG-1136 - CalDAV RSVP compares alternate principal URI spellings literally

**Reported by:** CalDAV RSVP identity audit (lateral, source-traced).

`same_cal_address` folds the scheme but compares the rest of a non-mailto
URI literally. A discovered `https://DAV.example.test/principals/ada`
does not match an invitation for `https://dav.example.test/principals/ada`.
The same mismatch can make an organizer's successful outbox result
inconclusive. Compare URI spellings under RFC 3986 section 6.2.2 while
keeping the event's original address for routing.

## BUG-1145 - A JMAP participant with no participationStatus cannot be copied

**Reported by:** informational attendee role work (lateral, source-traced).

`rsvp_status` projects an absent JMAP `participationStatus` as
`RsvpStatus::Unknown`, and `validate_shared_attendees` refuses Unknown on
create. JSCalendar defaults the property to `needs-action`, so copying a
read event whose participant omits it (common for information-only
recipients) fails. Decide whether the read should apply the spec default or
whether a copy should reset every response to unanswered.

## BUG-1146 - JMAP reads and writes resource as a role, not a participant kind

**Reported by:** informational attendee role work (spar finding).

`attendee_role` and `roles_from_attendee` treat `resource` as a JSCalendar
role, which JSCalendar does not define; rooms and equipment are
`kind: "resource"` or `kind: "location"`, which the projection ignores. A
standard resource participant from another client therefore projects by
its roles only. The shared model also folds kind and role into one
`AttendeeRole`, so an optional room cannot be expressed on any provider.

## BUG-1147 - A JMAP owner row that is also informational projects as Chair

**Reported by:** informational attendee role work (spar finding).

`attendee_role` checks `owner` before `informational`, and
`reconcile_participants` skips role writes for owner rows, so an owner who
is also an information-only recipient reads as Chair and a role edit on that
row is silently not written.

## BUG-1148 - Exchange import may read an information-only CalDAV line as a resource

**Reported by:** informational attendee role work (spar finding, unverified live).

CalDAV now writes an information-only recipient as
`CUTYPE=INDIVIDUAL;ROLE=NON-PARTICIPANT;RSVP=FALSE`. MS-OXCICAL's ATTENDEE
import table maps `NON-PARTICIPANT` to a resource recipient regardless of
`CUTYPE`, so an Exchange-backed CalDAV server or an Outlook import may book
the person as a resource. Check against a live Exchange-backed server.
