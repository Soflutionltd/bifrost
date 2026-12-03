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
spent. Folded admission now reopens a discharged entry at any stamp, so an
older prefix's acknowledgement reopens one too. Cost, never loss. Closing it
needs an observation identity (the origin publication) carried through
absorb, carry-forward across streams, invalidation, and the token codec, with
writer-owned admission state reclaimed only when no copy can be presented
again; pruning by the persisted watermark was shown unsound (codex spar
01a23dc7).

## BUG-450 - A ledger entry holds one domain, so two observations of a key cannot both be owed

**Reported by:** the per-report stamp change (latent; traced from source in
codex spar 01a23dc7, not reproduced).

`DebtLedger::upsert_evidence` (`crates/sync/src/cursor/ledger.rs`) rebinds an
OPEN entry's domain and target to whatever report arrives, on the
acknowledgement and replay paths alike; folded admission now does the same
only for a merge at least as new. So a key observed missing in disjoint
domains A then B ends owed in B alone, and a proof of B closes it with A never
covered; the reverse order on the replay path lets an older observation's
domain replace a newer one's. Every single-domain alternative was shown to
lose somewhere (keeping the old domain is the mirror loss; widening to
`Full(scope)` breaks repair authority, since an `ExactReplay` of the one kept
target closes the whole widened entry; a bare generation raise inflates the
stamp on the repair's proofs, which `replace_obligation` stamps with the entry
generation). Needs a multi-observation entry (each observation's domain and
target, a repair binding to one, discharge only when all are accounted for),
which touches the ledger codec.

## BUG-504 - A page proof claims the whole domain for the part of it a walk has covered

**Reported by:** the walk-generation ordering ruling (traced from source in
codex spar 01a23e28, not reproduced).

`DebtLedger::record_proof` (`crates/sync/src/cursor/ledger.rs`) discharges any
open entry whose domain a `Complete` report's domain covers, at an equal or
newer generation. That is only sound if the domain is covered by what the
acknowledged enumeration actually walked. Two producers report more:

- IMAP inventory (`crates/imap/src/account/inventory.rs`, the stream adapter)
  stamps each page with only the obligations drained since the previous page,
  over the whole folder or UID-window domain. Page 2 `Degraded(k)` then page 3
  `Complete(folder)` at the same generation durably discharges `k`; so does a
  LATER walk's clean early page before it reaches `k`. The fixed backfill plan
  rewalks the partition after an interruption, so the repair obligation is
  erased rather than the object made unreachable, but nothing re-raises it
  until a walk reaches `k` again and the repair planner stops selecting it.
- Graph REST inventory (`crates/graph/src/account/inventory.rs` `coverage_of`,
  `delta.rs`) resumes a delta walk from an acknowledged next link at a fresh
  generation and still reports `Full`. A waived barrier crossed before the
  resume becomes a waived, unresolved entry behind the resume point, and the
  resumed walk's first clean page marks it discharged: a coverage record
  claiming proof for accepted loss. No unwaived object debt was found on that
  path (Graph REST raises only an id-less barrier).
- Gmail and Graph report every page over `CoverageDomain::full(scope)`, so a
  clean first page records `Full` at the walk's generation for a prefix. If
  another open target keeps that proof retained, debt the same walk raises on
  a later page is discharged by it at the next proof sweep in the scope (the
  earlier-proof order of the same over-claim). Not traced to a sweep trigger
  in a bundled flow.

Strict generation ordering was weighed and refused: it closes neither case
(the next walk's prefix over-claims at a newer generation). The fix is on the
producer side, a `Complete` domain that describes what this walk covered
(cumulative obligations at least, and a domain bounded by the resume point
and the acknowledged boundary), or an engine rule that a page report proves
only the prefix it rides.

## BUG-505 - A region recovery whose entries never reached a consumer still discharges the region

**Reported by:** the split-residue fix (latent: no bundled provider emits
`RegionRecovered`; traced from source in codex spar 01a23e28).

`crates/sync/src/repair.rs` turns `InventoryRepairOutcome::RegionRecovered {
entries, proof }` into the same `RepairResolution::Replaced` a proof-only
`Replaced` outcome produces, and queues the entries' ids for publication. When
no numbered receiver takes them, the writer applies the resolutions with
`published_and_acknowledged = false`
(`crates/sync/src/engine/writer/repair.rs`), and only `Recovered` checks that
flag: the `ExactReplay`, `CoveredBy` or `Partitioned` proof discharges the
region although the recovered objects were never delivered. The resolution
needs to say whether its proof depends on delivering recovered ids, and such a
proof must wait for the acknowledgement as `Recovered` does.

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


## BUG-489 - SMTP ContentType accepts malformed media types and odd but legal spellings badly

**Reported by:** SMTP digest, raw-edit and CTE-case fix (cold review, lateral).

`ContentType::parse` in `crates/smtp/src/message/header/content_type.rs`
delegates to the `mime` crate, which is lenient and strict in the wrong
places, and `ContentType::display` re-emits the parsed source verbatim, so
"re-set from the parsed value" is not canonical. Accepted though malformed:
an empty subtype (`application/`), a trailing `;`. A child of
multipart/digest typed `application/` with base64 bytes passes the digest
gate (it has a Content-Type), and a raw-body edit to
`multipart/mixed; boundary=old;` passes the freeze. Refused though legal,
now that the body builders refuse a present Content-Type that does not
parse: comments (`application/pdf (invoice)`), a bare HTAB after a
semicolon, an empty quoted string (`example=""`), and a quoted-pair in a raw
multipart Content-Type (refused deliberately, because the parser ends a
quoted string at an escaped quote and can expose a hidden `boundary`). A
fold inside a quoted parameter value turns its HTAB into SP. The structured
`MultiPart` path now strips `boundary*` with `boundary` and refuses a
quoted-pair, but its boundary edit is still a string splice reparsed by the
`mime` crate. The fix is an owned outbound Content-Type grammar with a
canonical writer, used by every door (smtp `ContentType`, both multipart
paths, and the renderer's attachment classification in
`crates/mime/src/render.rs`, which accepts only a bare `token/token` essence
until then). The tolerant inbound `bifrost-mime` parser cannot serve: it
falls back on malformed input and resolves RFC 2231 parameters.

## BUG-491 - A message declaring binary is sent over DATA by the typed send path

**Reported by:** SMTP digest, raw-edit and CTE-case fix (cold review, lateral).

`Transport::send` and `AsyncTransport::send` (`crates/smtp/src/transport/mod.rs`)
format the `Message` and hand the bytes to `send_raw`, which uses DATA. A
message whose root (or, now that the message gate settles nested transfer
domains, any part) declares `binary` therefore never gets BDAT with
`BODY=BINARYMIME`: a binary body holding a NUL is ASCII, so the envelope's
`!email.is_ascii()` heuristic adds nothing, and one holding a high octet gets
`BODY=8BITMIME`, which is still wrong for binary. Proposed fix: carry the
settled root transfer domain on `Message` and have the typed DATA path
refuse a binary message before submission (or dispatch it to BDAT when the
server advertises CHUNKING and BINARYMIME), for both traits; the explicit
`send_raw_bdat` path stays the remedy.

## BUG-495 - An 8bit message/rfc822 part with UTF-8 headers is submitted without SMTPUTF8

**Reported by:** the attachment-encoding and transfer-domain fix (codex spar
01a23e27, lateral; traced from source, not reproduced).

The SMTP body builders choose 8bit for a `message/rfc822` body or part that
holds non-ASCII (`crates/smtp/src/message/body.rs`, identity-only automatic
selection). If those octets are raw UTF-8 in the encapsulated message's
header fields, that is internationalized header content (RFC 6532 section
3.7), which needs SMTPUTF8 even with an ASCII envelope. The envelope logic
(`crates/smtp/src/transport/smtp/client/envelope.rs`, `mail_options`) asks
for SMTPUTF8 only for a non-ASCII envelope and adds just `BODY=8BITMIME`
for a non-ASCII message. Candidate fixes: refuse or retype such a part, label
it `message/global` (which permits base64), or have the typed send path
request SMTPUTF8 when the message declares internationalized content.
