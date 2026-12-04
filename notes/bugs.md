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

## BUG-737 - An IMAP raw or draft send without a Message-ID correlates by an id nothing carries

**Reported by:** codex spar of T-imapblank, lateral (source-traced;
pre-existing).

`parse_draft_for_submission` (`crates/imap/src/account/compose/headers.rs`)
generates a fresh Message-ID when the bytes carry none and reports it as the
receipt's `imapmsgid1:` correlation, but never writes it into the SMTP payload
or the Sent copy, so the token names a Message-ID no copy of the message holds,
and a second parse of the same bytes generates a different one. Either the id
belongs in both payloads (with DKIM-signed and byte-preserving raw input
accounted for) or the token needs a representation distinct from
`imapmsgid1:`, which promises a Message-ID.

## BUG-738 - JMAP keeps its own copy of the read-receipt rule

**Reported by:** T-imapblank implementer, lateral (source-traced).

The rule that a top-level `multipart/report` declaring a
`disposition-notification` report is a read receipt, sent with the null
reverse path to its own deduplicated To/Cc/Bcc, now lives in bifrost-mime as
`HeaderMap::read_receipt_recipients`, used by IMAP. JMAP still runs its own
copy, `raw_receipt_recipients` in `crates/jmap/src/sync/pim/submission.rs`,
returning bare strings. They already disagree once: the mime rule refuses a
`report-type` in RFC 2047 encoded-word form, which the tolerant parameter
reader decodes and a conforming reader does not, while JMAP's copy reads
`report-type="=?UTF-8?Q?disposition-notification?="` as a receipt and sends
it with an empty `mailFrom`. Its dedupe also reparses every kept address per
new one, quadratic in the header block. JMAP should call the mime rule and
delete its copy (its tests in `crates/jmap/src/sync/pim/tests.rs` move with
it).

## BUG-739 - A JMAP identity listing over the server limit has no reason of its own

**Reported by:** T-jsub3 implementer, lateral (source-traced).

JMAP cannot page an `ids: null` `Identity/get` (RFC 8621 defines no
`Identity/query`), so a send on an account holding more identities than
`maxObjectsInGet` now refuses `Unsupported(IdentitySelection)` with the
server's `requestTooLarge` kept in the cause chain. Two gaps remain. The
consumer sees the same `UnsupportedReason` as an ambiguous default, so a UI
cannot say "this account has too many identities to list"; a distinct
variant needs a persisted ordinal in
`crates/sync/src/cursor/ledger_envelope.rs` beside the one in
`crates/types/src/error/kind.rs`. And `identities_list`
(`crates/jmap/src/sync/pim/settings.rs`) still reports the same server refusal
as `Request(PayloadTooLarge)`, which reads as the caller sending too much
rather than the account being unlistable; it would take that same new reason.
Also, saehrimnir's `Identity/get` never enforces `maxObjectsInGet`, so no
downstream test reaches either path.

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
writer-turn drain message. Both were outside T-sync666's files. The same
drain opens a window for consumer backfill permits: `issue_backfill_permit`
refuses while a current request stands, but a request detach already drained
is invisible to it, so a permit issued in that window is handed the row past
the hole (the drained discard revokes it only when it later deletes).

## BUG-735 - A region repair proof is checked against its own sighting only where it closes that sighting

**Reported by:** T-sync5 spar (codex), lateral. Read from source, not run.

Three gaps in what the writer accepts from a repair outcome
(`crates/sync/src/engine/writer/repair.rs`, `apply_replacement`;
`crates/sync/src/repair.rs`, outcome dispatch). A `Partitioned` split feeds
every `proved` domain into the ledger's global proof sweep at the binding
generation (`DebtLedger::replace_obligation`), with no check that a domain is
in the answered sighting's scope, so a split for scope A can discharge debt
or a barrier in scope B, while any recovered ids are delivered under A. A
bare `InventoryRepairOutcome::Replaced` is not checked against the request's
target the way `RegionRecovered` is, so an object request can reach the
region handler and discharge through `ExactReplay`. And a `CoveredBy` whose
domain does not cover the bound sighting changes nothing and charges
nothing, so the same open sighting stays planned forever without a lineage
charge; it should be a charged refusal while the binding is current, as a
refused split is.

## BUG-736 - An outstanding backfill discard request can outlive every owner in its attachment

**Reported by:** T-sync5 spar (codex), lateral. Read from source, not run.

A current discard request is settled only by a successful unbounded discard.
The orchestrator's pre-retry discard can fail and the retry proceed from
scratch anyway (`crates/sync/src/engine/backfill.rs`); if that retry
publishes its marker on an unchanged watermark the scan settles, later scans
compare the same baseline and skip the scope, and nothing schedules another
discard. The orchestrator also waits for a real subscriber and checks for a
coverage barrier before its discard, so a consumer driving backfill only
through the checkpoint helper, or an operator-blocked barrier, defers it
indefinitely; receiver departure and lag record requests after the publishing
walk ended. Until detach drains the request, consumer backfill permits on the
scope answer `Error::Superseded` (they refuse while a current request stands)
and `begin_walk` restarts from scratch. A fix gives cleanup an owner keyed to
the outstanding request rather than to whether the scan plans another walk;
such an owner could also let permit issue repair the loss in its own turn,
which today it cannot do safely (an engine page registered before either of
the discard's fences would be retired without being counted lost). Separately,
a loss recorded while a consumer persist's store write is in flight is not
seen by that persist's watermark check.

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

## BUG-727 - A Google recurrence replacement drops parameters other than TZID and VALUE on RDATE and EXDATE

**Reported by:** T-rdnorm implementer, lateral; narrowed by T-caldav2. Read from source, not run.

`read_line` in `crates/google/src/account/calendar/recurrence.rs` keeps only
TZID and VALUE on an RDATE/EXDATE line and does not count any other parameter
(an `X-` one, a repeated `TZID`, a multi-valued `VALUE`) as a loss, so a
recurrence replacement rewrites the line without it. The product question is
settled by the CalDAV twin: the values still read, but the line counts as not
carried whole and a recurrence replacement is refused (`has_only_params` in
`crates/caldav/src/ical.rs`, called from `ical/recurrence_dates.rs`; the rule
is in `reference/caldav.md`, RDATE and EXDATE values). Google already counts a
parameter on RRULE as a loss; extend `lossy` to date lines the same way and
state it in `reference/google.md`.

## BUG-731 - A DAV MOVE answered 207 Multi-Status is taken as a committed move

**Reported by:** codex spar of T-caldav2, lateral. Read from source, not run.

`DavDispatch::move_resource` (`crates/dav-core/src/dispatch.rs`) returns
success for any 2xx, 207 included, without reading the multistatus. RFC 4918
section 9.9.4 uses 207 to report member failures of a collection MOVE; for a
single resource a server may still answer 207 with a failing status inside.
A relocation then reads back or reports a destination that may not exist (the
read-back now turns that into `NotFound` after a "committed" Moved step,
which misstates the source as moved). Classify a 207 body through
`classify_207` before treating the MOVE as done.

## BUG-732 - The shared end validator refuses an explicit-instant start paired with a zoned end

**Reported by:** codex spar of T-caldav2, lateral. Verified by reading `validate_end`, not run.

`EventTime::validate_end` (`crates/types/src/calendar.rs`) falls to
`_ => false` for an `Offset` bound paired with a `Zoned` or `Floating` one, so
a start-only edit sending an explicit instant (`12:00+00:00` with
`Europe/Oslo`) against a stored zoned DTEND is refused even when both resolve
in the same zone in order. Two zoned bounds in different named zones skip the
ordering check entirely. Resolve both bounds to instants where their zones are
known and compare those; the CalDAV and JMAP writers both reach it.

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

## BUG-728 - The backfill runner's module doc names the wrong store write and wake

**Reported by:** scout of T-sync666, lateral; confirmed from source by its
accountant.

The "Checkpoint-durability contract" section of `crates/sync/src/backfill/runner.rs`
says the ack writer routes a backfill acknowledgement to
`CheckpointStore::put_backfill` and fires `record_checkpoint` to wake pause
waiters. The ack path (`crates/sync/src/engine/writer/acknowledge.rs`) writes
through `CheckpointStore::apply_transition` and wakes waiters with
`SyncControl::record_publication`; `put_backfill` has no caller on that path,
and `record_checkpoint` is the public value-identified door engine paths do
not use. The at-least-once reasoning in the same section stays true; only the
two names are wrong.

## BUG-729 - Ledger docs still say a split discharges its parent

**Reported by:** scout of T-replob, lateral; confirmed from source by its
accountant.

Since an entry owes every sighting of its key, `replace_obligation` closes only
the answered sighting (`close_bound` in `crates/sync/src/cursor/ledger.rs`),
and the entry stays open while another sighting is open. Three comments in the
same file still state the pre-sighting fact: the `replace_obligation` doc ("The
swap discharges the parent"), `ReplacementProgress::Stalled` ("the swap
discharges the parent and a discharged key is never charged") and
`open_lineage` ("a replacement discharges its parent"). The advice they carry,
resolving the lineage before the call, is still right; the stated reason holds
only for a single-sighting entry.
