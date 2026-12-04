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

## BUG-191 - A Graph claims challenge's `claims` value never reaches sign-in

**Reported by:** the Graph claims-challenge classification fix (spar review).

Graph now classifies a Bearer `WWW-Authenticate` challenge with
`error="insufficient_claims"` as `Authentication(ReauthorizationRequired)`
(`is_claims_challenge` in `crates/graph/src/account/graph_error.rs`). That is
the right kind, but recovery is incomplete: Microsoft requires the challenge's
`claims` value to be passed into the authorization request, and for an
authentication-context (`acrs`) step-up an ordinary sign-in can succeed without
the required claim, so the resource challenges again - a reauth loop. Nothing
carries the value: `AccountError` has no consumer-readable slot for it,
`TokenSource` has no refresh-with-claims, and on a 401 bifrost-net spends its
forced refresh without claims and builds `AuthLost` without reading the
header (the 401 header survives only as response evidence). A fix needs a
contract across bifrost-types (structured payload and its export tier),
bifrost-net (do not silent-refresh a claims 401; keep the claims), the token
source, and ratatoskr's MSAL call. Covers both the 401 and 403 paths.
Not probe-blocked: buildable hermetically, left unbuilt for size. The nearest
precedent is `access_needed` in `crates/types/src/error/recovery.rs`, which
fills `RemediationAction` from a chain cause; claims differ in being an owned,
tenant-policy-revealing string, so the new cause needs a wire-ledger encoding
and an export-tier ruling (internal only is the likely answer), and
`Reauthorize` gains a payload (its one match outside types is in
`crates/jmap/src/sync/error.rs`).

## BUG-200 - JMAP attachment-name search on servers without the Cyrus extension

**Reported by:** the attachment-search contract fix (spar, lateral).

`SearchFilter::Attachment(Name)` now sends Cyrus' `attachmentName` when the
session advertises `https://cyrusimap.org/ns/jmap/mail`. Every other JMAP
server (Stalwart has no such condition) still refuses it `Unsupported`, so an
Outlook user there cannot search attachments by name. The remaining candidate
is client verification against `bodyStructure` names, which needs its own
paging contract: the search cursor is a bare server position pinned to
`queryState` and `total` is the server's, so local filtering cannot reuse
either. A local evaluator can stay exact under `Or` and `Not` only by
enumerating a safe superset (`hasAttachment` is not a proven one; a message
with no attachment satisfies `Not(Name)`), and thread collapse must follow
matching.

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

## BUG-718 - Graph contact delete of an already-gone contact fails at its etag read

**Reported by:** the Graph contact photo read work (lateral).

An unversioned Graph `contact_delete` reads the card first for its etag
(`read_card` in `crates/graph/src/account/contacts.rs`). A contact deleted
elsewhere answers that read 404, which now classifies as
`NotFound(Contact)` under `ContactDelete` (before, unscoped under
`ContactGet`). Either way the delete fails, while an Outlook user deleting
a contact that is already gone expects it gone, not an error; the Graph
message delete path already treats 404 as gone. Needs a ruling on whether
contact delete absorbs a 404 at either leg.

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

## BUG-252 - JMAP draft replacement residuals

**Reported by:** the JMAP draft replacement work (spar).

Two limits of the JMAP `draft_update` replacement flow
(`crates/jmap/src/sync/pim/draft_update.rs`, `draft_edit.rs`). Each needs a
public addition to `crates/types`; neither can be closed honestly inside
bifrost-jmap. The product answer is settled by the yardstick (an Outlook user
who deletes an inline image expects it not sent; one whose save went
unanswered expects no duplicate draft), so what remains is building the API.

- A named inline resource (a Content-ID or Content-Location, no attachment
  disposition) cannot be removed. A full attachment list always keeps it,
  because no reading of the HTML proves it unused, so an image the user
  deleted from the body stays as a hidden part. `DraftPatch` cannot tell
  "keep this named part" from "remove it", and reinterpreting the list would
  silently drop resources callers rely on keeping. Needs an explicit removal
  keyed to stored part identity, with a defined answer for an ambiguous
  selector.
- An uncertain replacement create records a Blocking `Created` with unknown
  targets. The Message-ID minted for the replacement (`mint_message_id`) is
  not in the evidence, so a consumer cannot find a replacement that may have
  landed except by hand. No partial-commit record has a typed slot for a
  client correlation value, and `ErrorScope::Message` names a server
  ObjectId, so it cannot carry one. Needs that slot on the uncertain create
  leg. (JMAP could also query by the Message-ID itself to recover a positive
  match, but an empty answer cannot authorize replay while the write may
  still land, so the slot is still needed.)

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

## BUG-429 - IMAP PIM hydration publishes a body-less row as a complete message

**Reported by:** cold review of the UID-less FETCH probe (codex; read from
source, not reproduced).

`fetch_to_message_in` in `crates/imap/src/account/message.rs` builds a
`Message` from whatever the merged FETCH row carries: a row with the UID but
no requested body section (for example a lone unsolicited `FETCH (UID 3 FLAGS
(\Seen))` while the body arrived in a row without a UID) hydrates as a
successful message with no body or attachments. The batch lane refuses the
same shape (`hydrate_planned` fails with Protocol MissingField). The PIM
lane's tolerance of missing FLAGS is a recorded choice; whether a missing
requested body should fail `message_hydrate` / `thread_hydrate` the same way
needs its own ruling.

## BUG-456 - IMAP multi-folder search aborts on one folder's provider malfunction

**Reported by:** the attachment-search NOT change (lateral, codex spar; read
from source, not reproduced).

The search pager's `skip_or_fail` in `crates/imap/src/account/search.rs`
records a skip only for PermissionDenied, a vanished mailbox or a revoked
scope; every other error aborts the whole `search_messages` request. A
`ProviderFailure::Missing` from one folder (a FETCH answering a UID without
BODYSTRUCTURE, or a negated attachment-search leaf answered with an
unmodelled ESEARCH option) therefore hides the healthy folders' results too.
Needs a ruling: whether a per-folder provider malfunction should be a
visible recorded skip, as a revoked folder is, rather than a request abort.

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

The same observation is also ingested twice through the carry-forward slot:
`disturb_establishments`, `release_undelivered` and `abandon_checkpoints`
(`crates/sync/src/cursor/coverage.rs`) retire an id with `carry_and_forget`,
keeping its debt, while `claim_locked` still answers that id's later
acknowledgement from its receipt. An acknowledgement submitted before the
disturbance, departure or lag that still lands discharges the entry, and the
carried copy is later ingested by a same-scope publication or reset: the
entry reopens or its revision is refreshed, invalidating an in-flight repair
result, and an `OperatorBlocked` policy is kept. `carried` is one merged
claim, so one id's share cannot be subtracted without dropping others'. Static
trace; whether an abandoned page's acknowledgement can land after a lag is not
established. The same observation identity closes it.

## BUG-706 - The proof union cannot tell an extreme finite time bound from an unbounded one

**Reported by:** T-replob (lateral, codex spar 01a2400a; read from source,
not reproduced).

`time_key` (`crates/sync/src/cursor/ledger.rs`) maps an unbounded lower end
to `i64::MIN` and an unbounded upper end to `i64::MAX`, so `ProofIndex::covers`
treats the union of `[i64::MIN, 0)` and `[0, i64::MAX)` as covering a window
unbounded on both ends, while `CoverageDomain::covers` keeps finite and
unbounded ends distinct. The discharge sweep and the empty-residual split
check both use this union. Only reachable with timestamps at the `i64`
extremes. The fix is an endpoint key that orders "unbounded" past every
finite value.

## BUG-707 - A repeated partial split is never charged, and a refused one counts as resolved

**Reported by:** T-replob (lateral, codex spar 01a2400a; traced from source,
not reproduced).

`classify_progress` (`crates/sync/src/cursor/ledger.rs`) returns `Progressed`
for any split with a non-empty `proved`. An account can answer every pass
with the same partial proof and a key-rotated replayable child that takes the
parent's whole domain, and no pass charges the lineage, so the loop is
unbounded. Separately, the repair pass's count of terminal resolutions
(`crates/sync/src/repair.rs`, returned through `repair_debt`) is computed
before the writer's verdict, so a split the ledger refuses still counts as
resolved while its debt stays open.

## BUG-549 - A live change batch lost to a departing receiver is skipped by its replacement's acknowledgement

**Reported by:** the fusion establishment-window fix (codex spar 01a23e9e,
traced from source, not reproduced). Re-traced by T-live (codex spar
01a23ed0), which refused the filed fix direction; needs an owner ruling.

Receiver A takes live batch c1 and departs unacknowledged (or the acknowledger
lags over it); B, subscribing later, acknowledges successor c2 and the durable
cursor skips c1. A third face: a live batch sent while no numbered receiver is
live is retired but its cursor stays installed (`multiplexer/changes.rs`,
the `!reached` arm), so the next acknowledger commits past it too. A
departure that loses only live batches also warns nobody
(`ChangesReceiver::drop` returns early when nothing was retired).

The filed direction (an establishment-window analogue: void the scope and
restart it) is WORSE than today on `Ready`-establishing providers: the restart
deletes the row and JMAP's fresh probe samples a server head past c1 and past
any mail Y that arrived since, which the current drive would have delivered.
A same-lineage inventory re-walk also keeps rows a lost deletion should have
removed. Replaying from the last durable row fails for snapshot-diff cursors
(IMAP known-UID, CardDAV, tokenless CalDAV: an add persisted unacked then
deleted is never re-reported) and provisional reattach rows are not a
certified floor. Holding the cursor back on a readerless send re-sends the
same page to observers forever. Detection would also have to track sends
independently of pending claims (cap eviction, checkpoint-free item batches)
and bind the acknowledging role to a receiver session (overlapping handoff).

What a fix needs: a recorded per-scope delivery gap that blocks durable
advance while preserving the last certified row, and a reconciliation walk
that removes entries absent from the authoritative view, owned outside the
drive (engine recovery, and a way to force inventory where a provider would
answer `Ready`, which is a `bifrost-types` surface). Product question for the
owner: is a scope blocked on a recorded gap (no new mail shown in that folder
until reconciliation exists) acceptable, against today's silent skip?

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


## BUG-519 - Raw send bytes are classified by declaration, never checked against the wire

**Reported by:** the binary-over-BDAT and SMTPUTF8 fix (codex spar
01a23e44, lateral; traced from source, not reproduced).

`EnvelopeBuilder::mail_options` (`crates/smtp/src/transport/smtp/client/envelope.rs`)
now reads SMTPUTF8 and BINARYMIME needs off the bytes through
`bifrost_mime::scan_wire_requirements`, but it never checks the physical
octets against what they declare. Caller-supplied raw bytes with an
undeclared NUL, a bare CR or an over-998-octet line in a nominally 7bit body
pass `is_ascii()` and go over DATA; a non-ASCII header octet that is not
valid UTF-8 (raw Latin-1) gets SMTPUTF8, which does not legalize it (RFC 6532
section 3.1). The typed builders never produce these. Fix would refuse such
bytes as `invalid_input` before MAIL FROM; that is a new refusal on the raw
path and wants its own ruling.

## BUG-544 - Opaque composite attachments and signed entities are not checked against their container

**Reported by:** the owned outbound Content-Type grammar (cold reviews and
codex spar of T-mime4, lateral). Needs a product ruling, not only a fix.

- The renderer (`attachment_encoding`, `crates/mime/src/render.rs`) emits a
  declared `multipart/*` or ordinary `message/*` attachment as its own bytes
  in 7bit when they are 7bit-legal. It now requires one plain legal boundary
  on a multipart, but does not walk the bytes: a body that never uses its
  boundary (or closes before it opens) reaches the recipient as a multipart
  with no part, and an ASCII child declaring `binary` makes the SMTP wire
  scan refuse the send on DATA. A byte scan was tried and dropped after three
  review rounds found new holes in it. The ruling needed is between an
  explicit structured MIME-entity input backed by a shared validator, and
  always sending such attachments as `application/octet-stream` (which drops
  recipient-side MIME interpretation, such as verifying an attached
  `multipart/signed`, and so is a capability question). The metadata rule
  also narrowed one case: a multipart attachment whose boundary is given only
  in RFC 2231 form now goes as octet-stream.
- `bifrost-smtp` builds a `multipart/signed` (PGP/MIME) whose signed part has
  raw UTF-8 headers (an EAI `Reply-To` written by the address writer), now
  correctly labelled 8bit on the wrapper. RFC 3156 sections 3 and 5 require
  the signed data, MIME headers included, to be 7bit, so a gateway may
  re-encode it and break the signature. Whether the Message gate should
  refuse 8bit content below a PGP/MIME signature is unruled.

## BUG-561 - IMAP cursors and cached messages are not tied to the UTF8=ACCEPT view

**Reported by:** codex spar of T-imapcid (RFC-traced; opened by that change).

The account now enables `UTF8=ACCEPT` at open and pins every pool member to
the primed session's view (`pool::Utf8View` in `crates/imap/src/account/pool.rs`),
so one open account never mixes views. Across opens nothing records the view.
RFC 6855 Section 7 lets a server show a legacy session a different message set
(hidden messages, surrogates, or a legacy-only notification with its own UID)
and asks an upgraded client to discard its downloaded message cache even
when UIDVALIDITY is unchanged.

- Upgrade (legacy cursors, account now UTF-8): cached surrogate
  representations are kept; a legacy-only notification UID would read as
  removed.
- Reopen into the other view (server granted ENABLE once, refuses it now):
  messages hidden from legacy sessions read as removed by `changes.rs`.

A fix records the view in the cursor envelope (`account/envelope.rs`) and
treats a mismatch as a baseline reset plus a cache invalidation signal the
engine can act on. That is a cursor format change and wants its own ruling.
Failing the open when advertised `UTF8=ACCEPT` is refused was considered and
rejected: it would make every server that advertises but refuses unusable.

## BUG-554 - The renderer does not check Content-ID syntax

**Reported by:** codex spar of T-mime5, lateral (source-traced; pre-existing).

`attachment_entity` (`crates/mime/src/render.rs`) writes any sanitized
Content-ID as `<id>` through `HeaderValue::MessageIds`, which refuses only
controls and overlong lines, not the `id-left@id-right` shape (RFC 2045
section 7, RFC 5322 msg-id). `content_id = "logo"` goes out as `<logo>`.
Refusing it would break forwarding real mail whose inline parts carry such
ids, so the right answer (refuse, repair, or keep as received) wants a ruling.

## BUG-686 - IMAP sends a blank search field value

**Reported by:** T-rawq implementer, lateral (source-traced; pre-existing).

Gmail, Graph and JMAP refuse a blank `From`, `To`, `Subject`, `Body`, `In` or
`Labeled` operand as `Request(Malformed)`, judged on the tree as written (the
`SearchFilter` doc in `crates/types/src/search.rs` names those three). IMAP
(`crates/imap/src/account/search.rs`, the `From`/`Subject`/`Body` arms) still
sends `SUBJECT ""`, a substring search that matches every message. Aligning it
makes the rule universal and lets the `SearchFilter` doc drop its provider
list; a blank leaf under an `Or` beside a constant needs the check before
folding.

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

## BUG-636 - An IMAP raw-lane read receipt goes out with a non-null reverse path

**Reported by:** codex spar of T-jsub, lateral (RFC-traced; pre-existing).

RFC 8098 section 3 asks an MDN's SMTP reverse path to be null. The raw lane can
tell a receipt from other bytes after all: its top-level `multipart/report`
declares `report-type=disposition-notification`. JMAP `send_raw_message` now
reads that declaration (`raw_receipt_recipients` in
`crates/jmap/src/sync/pim/submission.rs`) and submits an empty `mailFrom` with
RCPT TO from the receipt's own recipients. IMAP's raw lane
(`crates/imap/src/account/compose/mod.rs`) still derives MAIL FROM from
From/Sender through `HeaderMap::submission_envelope`, so its receipts carry the
author as reverse path. The detection could move into bifrost-mime beside
`submission_envelope` so IMAP and SMTP share it. Gmail and Graph offer no
envelope control on their raw sends.

## BUG-709 - A JMAP send that names no identity lists every identity in one unbounded read

**Reported by:** codex review of T-jsub (round 7), lateral (source-traced;
pre-existing, refiled by T-jsub2).

`sending_identities` (`crates/jmap/src/sync/pim/settings.rs`) sends
`Identity/get` with no `ids` whenever the request names no identity: every
raw send, every structured send without `identity`, `draft_send`, and the
`OnBehalfOf` delegate fallback. An account holding more identities than the
server's `maxObjectsInGet` gets `requestTooLarge` on each of those sends, and
the raw lane has no way to name an identity. A fix pages the listing (or
`Identity/query` where offered) under the session limit, keeping the rule that
a contradictory or unreadable row anywhere proves no default.

## BUG-710 - No account-level test drives the JMAP on-behalf-of delegate route

**Reported by:** T-jsub2 implementer and its cold reviews, lateral (test gap).

`JmapAccount::personal_submission` and the delegate inputs the `SendAs` route
builds (`crates/jmap/src/sync/account.rs`: first discovered address, session
username as hint) are reached by no test: the pim tests hand
`ForeignSubmission` a prebuilt personal slot and hints, and the
capability harness (`crates/jmap/src/sync/capability_true_direction_tests.rs`)
configures `user@example.test`, so a discovered own address always
short-circuits the fallback. Missing are a session whose default Submission
account is shared beside one personal Submission account, an opaque session
username with no discovered address, and two personal Submission accounts
(which must refuse). The same harness gaps left by the earlier T-jsub reviews
stay open: no wire test of `SendAs::As` with one shared identity and a
different caller From, no raw wire case with an uncovered From and a covering
Sender, and the session and Basic usernames are the same string, so a lost
session-username hint is invisible.

## BUG-639 - A zoned JMAP event time does not survive a read-modify-write echo across a fold

**Reported by:** codex spar of T-jcal (bz bifrost#13), source-traced.

The shared `EventTime` carries a zoned time as a bare wall clock plus a zone
name, with no offset. The JMAP reader now derives a zoned end correctly per
RFC 8984 (days on the wall clock, time exact), so Oslo `2026-10-25T02:45`
plus `PT30M` reads as end `02:15` in the SECOND 02:00 hour. Echoing those
bounds through `event_duration` resolves `02:15` compatibly (earlier
instant): the pair is ordered backwards and refused, and `02:15` plus `PT1H`
projects as `02:15` to `02:15` and is silently written back as `PT0S`. At the
previous HEAD the end read an hour wrong but echoed the original duration, so
this is a regression on fold-crossing events whose time fields are echoed;
patches that omit times are unaffected.

Related loss: a recurring event's duration is re-encoded on echo with the
most-days policy, so an original `PT24H` comes back `P1D` (and vice versa
before the change it went `PT86400S`), shifting later occurrences that cross
DST.

Fix options: an offset or instant beside `EventTimeKind::Zoned` in
bifrost-types, projected by every provider; or, narrower, the JMAP patch path
keeping the stored `duration` when the patched bounds equal the current
event's projection (only when the pre-read happens).

## BUG-712 - The CalDAV time writer renders a numeric-offset value's own clock under its TZID

**Reported by:** T-jstart, lateral (the JMAP twin is fixed).

`ical_time_from_event_time` (`crates/caldav/src/ical.rs`) projects a `Z` value
into its TZID's wall clock, but a numeric-offset value under a TZID renders
its own offset's wall clock (`local_datetime()`). `12:00+00:00` annotated
`Europe/Oslo` in June goes out as `120000` under `TZID=Europe/Oslo`, two hours
off the instant. The JMAP writer now projects every instant into its known
zone and refuses a start in the second pass of a fall-back hour; the same
shape fits here, and `reference/caldav.md` (time rendering) states the current
rule and changes with it.

## BUG-641 - JMAP duration grammar refuses week combinations RFC 8984 may allow

**Reported by:** codex spar of T-jcal, lateral (unverified against the ABNF).

`duration_parts` (`crates/jmap/src/calendar_event/value.rs`) accepts a week
only alone (`P2W`), refusing `P1W1D` and `P1WT1H`, and the scalar test pins
`P1W1D` as invalid; `reference/jmap.md` states week-only as enforced. Codex
reads RFC 8984 section 1.4.6 as allowing weeks with days and time. A server
sending such a duration fails the event's hydration. Check the ABNF; if it
allows them, accept and split them like any other days-plus-time duration.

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

## BUG-683 - A Graph References entry holding whitespace splits on read-back

**Reported by:** codex spar of T-gthread, lateral.

The draft writer (`crates/graph/src/account/pim/drafts.rs`) joins References
entries with one space and refuses only blank entries and control characters,
so `["a b"]` and `["a", "b"]` serialize identically and every reader (headers
or property) splits the first into two. Refusing whitespace inside an entry
is a grammar check the T-gdraft ruling declined; needs a ruling on whether an
internal-whitespace refusal is in or out of that.

## BUG-684 - Graph public-folder messages never report reply threading

**Reported by:** scout of T-gthread, lateral.

The EWS public-item projections (`message_from_ews_item` in
`crates/graph/src/account/pim/hydrate.rs`, and `public_folder.rs`) set
`in_reply_to: None` and `references` empty unconditionally; the `GetItem`
shape asks for neither `InReplyTo` nor `References`. Asking for them would
let a public-folder discussion thread.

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

## BUG-715 - A Graph series from an off-pattern start loses its first instance

**Reported by:** codex spar of T-guntil, lateral. Read from source, not run.

RFC 5545 counts `DTSTART` as the first instance of a series. Graph's first
occurrence is the first pattern date on or after `startDate`. A create or
restated rule whose start is not a date its `BYDAY` / `BYMONTHDAY` / `BYMONTH`
select (`FREQ=WEEKLY;BYDAY=MO` from a Tuesday) is written by
`GraphRecurrenceRule::anchored` with the Tuesday instance silently dropped.
Only a range that holds no selected date at all is refused today. Candidate
fixes: refuse an off-pattern start as `Unsupported`, or accept it as the
synchronized-DTSTART case RFC 5545 leaves undefined and record the choice.

## BUG-666 - A loss drained at detach before a queued reset is refused stale after it

**Reported by:** spar on T-discard (codex), lateral; narrowed by T-sync666,
whose spar found the residue. Read from source, not run.

A row-preserving reset (and an account clear) now takes the scope's
outstanding discard request after each fence raise and owes a durable
backfill purge mark in its place (`carry_backfill_loss` in
`crates/sync/src/engine/writer/reset.rs`). What it cannot see is a request
already out of the map: detach (`crates/sync/src/engine/mod.rs`, the
`take_backfill_discards` loop) drains requests outside writer order, so when a
Restart, Disable or account clear is queued ahead of the drained discard, the
reset finds nothing, raises the fence, keeps the rows, and the discard then
arrives stale and is refused. The next attachment has neither the request nor
a mark and resumes past the hole (or a `Fixed` plan skips). Fix: detach peeks
instead of draining (a non-destructive read in `cursor/coverage.rs`), so a
reset ordered first converts the map entry and the copy arrives stale
harmlessly, while a discard ordered first is current and settles it; or a
writer-turn drain message. Both were outside T-sync666's files.

## BUG-724 - A consumer backfill permit resumes from rows a current loss condemned

**Reported by:** T-sync666 spar (codex), lateral. Read from source, not run.

`issue_backfill_permit` (`crates/sync/src/engine/writer/reset.rs`) reads the
scope's resume row directly and never passes `BackfillScan::begin_walk`, the
one place that refuses a stored row while
`PendingCoverage::backfill_loss_outstanding` holds a current request. A
consumer opening a backfill attempt between a loss and its discard gets the row
past the hole as its starting position. It should get a repaired position (the
request turned into a purge before the read, as a reset now does) or a
retryable refusal.

## BUG-725 - Coverage comments still say a reset leaves a stale discard request unowned

**Reported by:** T-sync666 implementer, lateral. Read from source.

`PendingCoverage::note_undelivered_publication` and
`backfill_loss_outstanding` (`crates/sync/src/cursor/coverage.rs`) say a
request a reset outdated is never settled, and that what a row-preserving
reset owes for it is its own question. Writer resets now take such requests
and owe a backfill purge mark; the comments should say so (cursor/** was
another agent's at the time). Separately, `abandon_pending_checkpoints` in
`crates/sync/src/control.rs` says `record_checkpoint` advances the snapshot
for a checkpoint it no longer tracks, which describes the public
value-identified door; engine acknowledgements go through
`record_publication`.

## BUG-689 - CalDAV does not read a resource's own VTIMEZONE, and JMAP counts duration days differently

**Reported by:** T-caldav implementer, lateral; narrowed by T-rdnorm, which
moved the RDATE/EXDATE value rules and the duration split into bifrost-types
(`calendar::recurrence_dates`). Read from source, not run.

`parse_vevents` (`crates/caldav/src/ical.rs`) skips VTIMEZONE, and TZIDs
resolve through the tzdb only (`recurrence_dates::zone_for`). A custom zone a
resource defines itself (`TZID:Office`, an Outlook "customized time zone")
drops its RDATE/EXDATE values, which blocks a recurrence replacement. Worse, a
resource whose VTIMEZONE redefines a known name (`TZID:Europe/Oslo` with a
fixed `+0100`) resolves through the tzdb's rules, so the projection silently
names a different instant and is NOT marked dropped. A fix builds a jiff
`TimeZone` from the observances (a POSIX TZ string covers a single
STANDARD/DAYLIGHT pair with yearly BYMONTH/BYDAY rules) and prefers it over
the tzdb, with DTSTART resolution on the same path. Separately, bifrost-jmap
adds a duration's days to the written start wall clock while the shared
`zoned_end` counts from the resolved start, so the two differ for a start
written inside a DST gap; JMAP could use `RfcDuration` and `zoned_end`.

## BUG-726 - A CalDAV move with field changes overwrites a concurrent edit at the destination

**Reported by:** T-rdnorm cold review (codex), lateral. Read from source, not run.

`DavCollectionAccount::relocate` (`crates/dav-core/src/collection_account.rs`)
MOVEs the resource without a version condition, then PUTs the body built from
the pre-move fetch with `If-Match: *`. An edit another client made between the
fetch and the MOVE travels to the destination and is then overwritten, and the
update reports success. It hits every field, and it bypasses the CalDAV
recurrence-replacement guard, which inspected the older body. Fix: condition
the MOVE on the fetched etag where the server supports `If-Match` on MOVE, and
the destination PUT on the etag the MOVE leaves, or re-fetch after the MOVE and
refuse when it changed.

## BUG-727 - A recurrence replacement drops parameters other than TZID and VALUE on RDATE and EXDATE

**Reported by:** T-rdnorm implementer, lateral. Read from source, not run.

Both readers (`crates/caldav/src/ical/recurrence_dates.rs`,
`crates/google/src/account/calendar/recurrence.rs`) keep only TZID and VALUE
on an RDATE/EXDATE line and do not count any other parameter (an `X-` one) as
a loss, so a recurrence replacement rewrites the line without it. Google
already counts a parameter on RRULE as a loss. Whether an unknown parameter on
a date line should block a recurrence edit is a product question with little
evidence either way.

## BUG-690 - CalDAV reads and writes RECURRENCE-ID without its TZID or VALUE

**Reported by:** T-caldav scout, lateral. Read from source, not run.

`project_event` and `block_recurrence_id` (`crates/caldav/src/ical.rs`) take
`RECURRENCE-ID` from the bare value, and `push_recurrence` writes
`RECURRENCE-ID:` with no parameters, so a `RECURRENCE-ID;TZID=Europe/Oslo:...`
override read and rewritten becomes floating, and a `VALUE=DATE` one a
malformed date-time. The value mints the override's `EventId` and is the
exact-match key of `select_block_index`, so a normalisation like RDATE/EXDATE
changes ids that consumers have stored: a design question, not a mechanical
fix. Today the write path is reached only through a recurrence patch, which is
refused on any resource that has overrides.

## BUG-691 - A CalDAV end inside the second occurrence of a fall-back hour cannot be written

**Reported by:** codex spar of T-caldav, residual. Read from source, not run.

The shared `EventTime` carries a zoned end as a bare wall clock, so
`DTSTART;TZID=Europe/Oslo:20261025T024500` with `DURATION:PT30M` projects an
end of 02:15 that names the FIRST 02:15, half an hour before the real end. A
patch that echoes start and end unchanged now keeps the stored DURATION and
skips ordering validation, but a genuine end edit to a time in the second
occurrence is written as the first, and a start edit with the end echoed
materialises it as DTEND. Same shared-type limit as JMAP's fall-back end;
fixing it needs an offset on the shared zoned time, or refusing such ends.

## BUG-656 - A CalDAV range page can return a master without the exception that moved one of its occurrences

**Reported by:** codex spar of T-joverride (bz bifrost#18), lateral. Read from
source, not run.

The CalDAV range lane (`crates/caldav/src/account.rs`, the `range.admits`
filter) judges every projected VEVENT on its own, so a recurring master
(always admitted) comes back while the override VEVENT that moved one of its
occurrences out of the window is filtered away. A consumer that expands the
master's RRULE then puts the meeting back at its original slot: an Outlook
user sees a meeting that is not happening. The same holds for any provider
that hands back masters and exceptions as separate rows, and the shared model
has no field that says "this occurrence is taken by an exception". JMAP now
avoids it locally by admitting a series whole (master plus every edited
occurrence). Fix candidates: the same whole-series admission in CalDAV, or a
shared contract (an exception-key list on `EventRecurrence`, or a documented
"substitute by recurrence_id before clipping" consumer rule) that every
provider and ratatoskr follow.

## BUG-657 - JMAP cannot update, delete or answer a single edited occurrence

**Reported by:** T-joverride (bz bifrost#18), residue of the landed read side.

JMAP now lists each edited occurrence of a series as `{native}#{key}`, but
`update`, `delete` and `rsvp` on that id are refused `Unsupported` before any
I/O (`refuse_occurrence_write` in `crates/jmap/src/sync/calendar_ops.rs`). An
Outlook user cannot decline or delete one meeting of a series. JMAP can express
all three in one patch on the master: `recurrenceOverrides/{key}/...` pointers
for an edit or a participant's `participationStatus`, and for a delete either
`recurrenceOverrides/{key}` set to `{"excluded": true}` (an occurrence the rule
generates) or the entry removed (an added occurrence), which needs RRULE
expansion to tell apart. Each must be guarded by the read's state, and the
scheduling side (`sendSchedulingMessages`, an attendee's delete versus the
organizer's cancellation) needs its own ruling. CalDAV refuses the same
delete and RSVP for the same reason.

## BUG-658 - A JMAP occurrence's recurrence id carries no zone

**Reported by:** T-joverride (bz bifrost#18), lateral.

An edited JMAP occurrence carries its override key as `recurrence_id`: a bare
`LocalDateTime` in the series' `timeZone` (RFC 8984 s4.3.5). The shared value
names no zone, so a consumer matching it against an occurrence must know to
read it in the master's zone, and an override that patches `timeZone` gives
the occurrence a start in a different zone from its own recurrence id. Google
drops the `originalStartTime` zone the same way (BUG-655). A zone on the shared
recurrence id, or a documented "series zone" rule, would close both.

## BUG-701 - The post-hydration range guard keeps every zoned JMAP timed event

**Reported by:** T-joverride (bz bifrost#18), lateral; unverified.

`EventRange::admits` counts only explicit-offset times as instants, so a JMAP
timed event, which reads back as a bare wall clock plus `timeZone`, is always
admitted. The guard that drops rows outside the requested window after
hydration therefore has no effect on JMAP timed rows, and a row the server
returned outside the window reaches the consumer. Neighbour of the todo entry
on calendar range reads having no viewer timezone, which is the query side of
the same zone gap.
