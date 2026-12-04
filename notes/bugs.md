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

The in-process cases are fixed: rows live in a factory-shared `WebhookStore`
(`crates/graph/src/account/push/registry.rs`) and handles lease them, so a
reopen and overlapping subscribes attach instead of creating a duplicate. The
residue is a row the store cannot see: one left by a previous process (a crash,
or a teardown that never ran), or one made by a second `GraphAccountFactory`
for the same credentials. Graph answers 409 to every create for that resource
until the existing subscription expires, and the subscribe fails whole-request,
so the account has no push for the remaining lifetime granted by Graph.
A fix means listing `/subscriptions` on 409 and adopting or deleting the row
whose resource and notification URL match. Adopting keeps a clientState that
may have been rotated; deleting can kill another live process's identical
subscription (the trade-off `run_subscribe`'s doc records). Product decision
before build. Not reproduced live; the 409 rule is documented
(subscription-post-subscriptions, Duplicate subscription behavior).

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

## BUG-209 - Graph contact reads never show the photo Graph now uploads

**Reported by:** the Graph contact photo upload work (spar lateral).

`contact_from_graph` (`crates/graph/src/account/contacts.rs`) projects
`photo: None` and `photo_url: None`, so a photo set through
`ContactPatch::photo` is not visible on a reopened card, and an uncertain
upload cannot be checked. Graph documents `GET .../photo/$value`, but fetching
it on every list read is costly. The residue is an API decision in
bifrost-types: a dedicated on-demand photo-read method on `Account`, or an
opt-in on `contact_get`, shaped to work across providers. Graph's read wiring
follows that ruling.

## BUG-211 - The create-then-upload photo two-step has no identity when a create answers without one

**Reported by:** the Graph contact photo upload work (spar lateral).

`ContactCreate`'s doc tells a consumer to create, then `contact_update` with
`ContactPatch::photo`. A Graph or Google create whose answer has no usable id
is reported as created without an id (`created_or_unidentified`), so the
second step cannot address the contact, and recreating it risks a duplicate.
Needs a ruling on how the consumer reconciles the identity (a sync-observed
match, or a create-side idempotency key where the provider has one).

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

`SyncControl`'s durable snapshot (`crates/sync/src/control.rs`) is now the
latest committed acknowledgement write per lane, but other store mutations
never reach it. A completion or time-window backfill write compacts sibling
partition rows, and discards, purge settles, and scope and account resets
delete rows. A purge settle can delete a row and then fail to persist its
cleared mark. `persist_backfill`, `persist_established`, and reattach
provisional inserts, commits and abort deletes also write without an ack. So
`pause` can list a row the store no longer holds. The open decision is what
`pause` promises: current durable rows, which would mean applying every
committed insert and removal to control, or only surviving ack-earned rows,
which would mean non-ack overwrites and removals invalidate the snapshot
entries they replace.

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

## BUG-677 - A split whose only residual is a barrier consumes its debt

**Reported by:** the multi-sighting ledger change (lateral, codex spar
01a23fe6; traced from source, not reproduced).

`DebtLedger::replace_obligation` (`crates/sync/src/cursor/ledger.rs`) skips
every barrier child (`child.is_barrier()`) and then closes the answered
sighting as `ReplacedByChildren`. A `RegionRepairProof::Partitioned` whose
residual is only a barrier therefore removes the debt and represents the
remainder nowhere: no entry, and no barrier incident either. Likewise a split
with some barrier children keeps only the non-barrier ones. The fix is to
refuse such a split before recording any of its proofs, or to record the
barrier residue atomically (an incident, or an entry with no repair target).
Pre-existing; the sighting change kept the behaviour for the bound sighting.

## BUG-678 - `replace_obligation` claims a conservation check it does not run

**Reported by:** the multi-sighting ledger change (lateral, codex spar
01a23fe6; read from source).

The doc on `DebtLedger::replace_obligation` says that where the extent is
expressible in the lattice "the engine verifies that `proved` plus the
children's domains cover the parent". Nothing in the body does: it checks
lineage and collision rules, classifies progress, records the proofs and
swaps. A `Partitioned` result whose proved domains and children leave part of
an expressible parent uncovered is accepted, and that part is dropped. Either
the check is built (a union-cover test of the answered sighting's domain), or
the doc is narrowed to what is enforced and the risk is stated.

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

## BUG-686 - IMAP and JMAP send a blank search field value

**Reported by:** T-rawq implementer, lateral (source-traced; pre-existing).

Gmail and Graph now refuse a blank `From`, `To`, `Subject`, `Body`, `In` or
`Labeled` operand as `Request(Malformed)`, judged before constant folding (the
`SearchFilter` doc in `crates/types/src/search.rs` states it for those two).
IMAP (`crates/imap/src/account/search.rs`, the `From`/`Subject`/`Body` arms)
sends `SUBJECT ""`, a substring search that matches every message, and JMAP
(`crates/jmap/src/sync/pim/search.rs`) sends an empty `subject`/`from`
condition, whose meaning is server-defined. Only a blank `Attachment(Name)` and
`ProviderQuery` are refused there. Aligning them makes the rule universal and
lets the `SearchFilter` doc drop its provider list; a blank leaf under an
`Or` beside a constant would need the same before-folding check.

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

## BUG-636 - A raw-lane read receipt goes out with a non-null reverse path

**Reported by:** codex spar of T-jsub, lateral (RFC-traced; pre-existing).

RFC 8098 section 3 asks an MDN's SMTP reverse path to be null. JMAP
`send_raw_message` (`crates/jmap/src/sync/pim/submission.rs`) submits with no
explicit envelope, so the server derives MAIL FROM from Sender/From (RFC 8621
section 7) and the receipt bounces like ordinary mail. The raw lane cannot tell
an MDN from other raw bytes: `Account::send_raw_message(raw, save_to_sent)` in
`crates/types/src/account.rs` carries no intent. Fixing it means either a
receipt-specific door (JMAP `MDN/send`, RFC 9007, which also sets `$mdnsent`) or
an envelope argument on the raw lane, and an empty `mailFrom` a server may
refuse. A product and contract ruling.

## BUG-637 - JMAP OnBehalfOf sends without Sender when no own address was discovered

**Reported by:** codex spar and review of T-jsub, lateral (source-traced;
pre-existing).

The foreign `SendAs::OnBehalfOf` route in `crates/jmap/src/sync/account.rs`
takes the delegate Sender from `self_emails.first()` only. With bearer
credentials and no Principals extension that list is empty, so the message goes
out from the shared mailbox with no Sender and the recipient loses the
delegation the request asked for. The personal default-identity hints already
fall back to the session username (`personal_identity_hints`); the Sender could
use the same evidence, or the send could refuse rather than silently drop
on-behalf-of.

## BUG-638 - No test pins that the JMAP raw lane uploads the caller's bytes verbatim

**Reported by:** codex review of T-jsub, lateral (test gap).

The `SendTransport` upload double in `crates/jmap/src/sync/pim/tests.rs`
measures the uploaded body and discards it, so a change that rewrote line
endings or headers after `raw_header_addresses` parses them would pass every
raw-send test, while `Account::send_raw_message` promises the original octets.
Record the uploaded bytes and assert them in one raw-send test.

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

## BUG-640 - The JMAP start writer takes an offset time's clock from its offset while sending its zone

**Reported by:** codex spar of T-jcal, lateral (pre-existing).

`jmap_time_from_shared` (`crates/jmap/src/sync/calendar_mapping.rs`) writes an
`EventTimeKind::Offset` start as the wall clock in its own numeric offset,
and the create and patch writers send `start.timezone()` as `timeZone` beside
it. When the annotation's offset at that instant differs from the numeric
one, the server reads a different instant. One conversion producing the wire
start, zone and duration together would close it.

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

## BUG-695 - A Graph UNTIL's time of day is lost to the date-only endDate

**Reported by:** codex spar of T-grecend, lateral. Read from source, not run.

`GraphRecurrenceRule::anchored` (`crates/graph/src/calendar/recurrence.rs`)
projects `UNTIL` to a date, and `project_until` drops a floating DATE-TIME's
clock. Graph's `endDate` is inclusive, so a daily 10:00 series with
`UNTIL=...T090000Z` gains the end day's 10:00 occurrence the RRULE excludes.
Candidate fix: write the end date as the last date with an occurrence at or
before the cutoff (the day before when the event's local start time is past
the UNTIL's local clock), or refuse.

## BUG-696 - A Graph range in date order can still hold no occurrence

**Reported by:** codex spar of T-grecend, lateral. Read from source, not run.

The date-order check on Graph ranges (`restarted_series`, `anchored`) refuses
only an end before the start. A Monday-only weekly series whose start moves to
a Tuesday with a Wednesday end date is ordered but empty. What Graph does with
such a range (rejects it, or keeps an event with no occurrences) is unchecked;
a live or mock check decides whether a pattern-window walk is worth adding.

## BUG-653 - A Google EXDATE or RDATE with an unresolvable TZID is lost on the next recurrence save

**Reported by:** codex spar of T-gexdate (bz bifrost#12), residual. Degraded
path, no captured response reaches it.

The Google recurrence reader (`crates/google/src/account/calendar/recurrence.rs`)
resolves a `TZID=` value to its UTC instant through the bundled IANA tzdb. A
TZID the tzdb cannot resolve drops that line with a warning, rather than
guessing it as floating, which could name another occurrence. A scalar patch
leaves recurrence alone, but a recurrence patch built from that read replaces
the whole array, so the exclusion is deleted server-side and the meeting comes
back after a save that reported success. Reaching it needs Google to return a
non-IANA zone id, or one newer than the bundle. A captured v3 `recurrence[]` response like that would confirm it.
Candidate fixes: an incompleteness marker on the shared `EventRecurrence` that
a recurrence write refuses, or a read-before-write of the server lines on a
recurrence patch.

## BUG-655 - Google keeps only the first RRULE and drops the originalStartTime zone

**Reported by:** scout of T-gexdate, lateral. Read from source, not run.

The Google event projection (`crates/google/src/account/calendar.rs`) keeps the
first `RRULE:` line only, so the next recurrence write drops any further RRULE
lines. RFC 5545 deprecates multiple RRULEs, but other clients still write them. `recurrence_id` takes
`originalStartTime`'s value and drops its `timeZone`, so a zoned instance id
is a bare wall clock with no zone.

## BUG-666 - A row-preserving scope reset drops the replay obligation of a backfill loss it outdated

**Reported by:** spar on T-discard (codex), lateral. Read from source, not run.

A recorded backfill loss requests a discard stamped with the scope fence.
`ScopeReset::Disable` and `ScopeReset::Restart` (`reset_scope` in
`crates/sync/src/engine/writer/reset.rs`) raise that fence but keep the
backfill rows, so the request goes stale and the writer refuses it, and the
old marker's late acknowledgement is refused by the same fence before it can
delete anything. The rows that point past the hole (or a `Fixed` plan's
durable completion marker) survive. A walk on a new incarnation has no
lost-page note and `PendingCoverage::backfill_loss_outstanding` deliberately
ignores the stale request, so the walk resumes past the hole or skips the
scope. Fix: a reset that keeps backfill rows either purges the suspect rows
or carries the replay obligation forward under the new fence.

## BUG-689 - The RDATE/EXDATE normaliser exists twice, and neither copy reads a resource's own VTIMEZONE

**Reported by:** T-caldav implementer, lateral. Read from source, not run.

`crates/caldav/src/ical/recurrence_dates.rs` restates the rules of
`crates/google/src/account/calendar/recurrence.rs` (zoned value to UTC
instant, VALUE=DATE and VALUE=PERIOD kept, unresolvable TZID dropped), because
bifrost-types and bifrost-google were owned by other agents when CalDAV was
fixed. Two copies of one rule drift; hoisting the value normaliser and the
RFC 5545 duration split into bifrost-types would leave one. The copies already
differ in three ways: CalDAV's duration grammar is strict (Google's goes
through jiff `Span` parsing, which takes friendly syntax and fractions), CalDAV
refuses a value its reader would drop on write while Google does not, and
CalDAV refuses a recurrence replacement over dropped values (Google's BUG-653
is the same hole, still open). Separately, a CalDAV resource may define a
custom zone in its own VTIMEZONE (`TZID:Office`); `parse_vevents` skips
VTIMEZONE, so such RDATE/EXDATE values are dropped and the resource's
recurrence cannot be replaced. Also unshared: bifrost-jmap adds a duration's
days to the written start wall clock, CalDAV to the resolved one, so the two
differ for a start written inside a DST gap.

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
