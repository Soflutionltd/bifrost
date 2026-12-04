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

## BUG-516 - A fusion walk's Done can be acknowledged by a receiver that missed its earlier pages

**Reported by:** the page-proof fix (traced from source, not reproduced). The
backfill half is closed (walk-watermark guard on every runner page, see
`reference/sync.md` "Only a walk's completion proves"); this is the fusion
residue.

Fusion's data pages (`InventoryFusion::run_stream_with`, forwarded through
`publish_inventory` with no checkpoint) are never registered, so a page lost to
a departing receiver or to a lag is recorded nowhere. Receiver A gets an early
page and leaves without persisting it; B, subscribed behind it, receives and
acknowledges the terminal `Done`, whose claim carries the walk's proof and
whose checkpoint is the change cursor. The proof discharges debt over the lost
page, and the cursor becomes durable past it; a clean lost page owes no debt,
so nothing drives a re-walk. Demoting the proof alone does not fix it: fusion
installs the cursor in memory right after sending `Done`, and live changes can
publish on the scope before `Done` is acknowledged, fold its claim into a
successor, and write a later cursor. Also a same-receiver case with no
membership change: the receiver lags, loses a checkpoint-free page, gets the
lag warning, then reads a retained `Done` (lag can be observed after `Done` was
sent). And fusion can publish checkpoint-bearing inventory batches before
`Done`, which a replacement can acknowledge over the missing prefix. Fix
direction (sparred, not built): a delivery-disturbance verdict over the whole
walk (numbered receiver joins and departures read under the delivery lock from
the walk's first send to `Done`'s send, and controlled-receiver lag, firing
even when abandonment finds no registration) that governs cursor installation
and every cursor advance depending on the walk's prefix, not only the proof;
a disturbed walk answers `Undelivered` so attach retries.

## BUG-534 - Backfill resume selection can keep a dense older window over a sparse later one

**Reported by:** the multi-batch window fix (codex spar, traced from source).

`cursor/store.rs` `backfill_checkpoint_is_later` orders rows by `items_done`,
then the page window's end. `items_done` is the runner's per-partition count,
so a closed `page:0:10` with 10 entries outranks a closed `page:10:20` with 3,
and an open-ended walk interrupted after the second resumes at 10 and walks a
window again. Rework only, never a skip, now that a row moves past its window
only when its batch closed it. Fix direction: order two page rows by their
resume coordinate (closed: `T`, open: `F`) before the count. The ordering is a
contract every `CheckpointStore` implements, so the change reaches
downstream stores.

## BUG-535 - A backfill partition's terminal proof is not checked against the partition it walked

**Reported by:** the multi-batch window fix (codex spar, traced from source,
not reproduced; predates it).

`BackfillRunner::run_partition` publishes the last data page with the
completion's report as its proof (`PageClaim::Terminal`), and
`InventoryCompletion::validate` checks only that the checkpoint and coverage
agree. A provider that answers a page or UID window with a `Complete` report
over the whole scope passes, and the acknowledged proof discharges debt
outside the window the partition enumerated. Fix direction: the engine checks
the completion's domain against the partition (or treats a domain wider than
the partition as debt only).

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

## BUG-543 - Inbound Content-Type readers disagree with the outbound media-type grammar

**Reported by:** the owned outbound Content-Type grammar (cold reviews of
T-mime4, lateral; traced from source, the wire case reproduced in a test that
was then reverted).

Two readers in `bifrost-mime` read a Content-Type differently from what the
outbound grammar (`crates/mime/src/media_type.rs`) checked and wrote:

- The SMTP wire scan (`scan_wire_requirements`, `crates/mime/src/wire.rs`)
  reads type and boundary through the tolerant `parse_content_type`, which
  RFC 2047-decodes a parameter value. A legal boundary shaped like an encoded
  word (`boundary="=?UTF-8?B?Yg==?="`, which the builders accepted before the
  grammar too) is walked as `b`, so a child declaring `binary` under the
  literal delimiter is missed and the message goes over DATA without
  `BODY=BINARYMIME`. It also falls back to text/plain on a commented type
  (`multipart/mixed (x); boundary=b`), which builders now canonicalize away
  but `send_raw` bytes can still carry. A first fix (walk under both
  readings) was reverted from T-mime4: it needs the type taken from both
  readings and de-duplication against the entity budget, which is its own
  change.
- The RFC 2231 decoder (`decode_rfc2231_params`, `crates/mime/src/params.rs`)
  treats the first encoded section it sees as the `charset'lang'` initial one
  and keys "have I seen the charset" on a non-empty charset. So
  `charset*0*=''%75tf; charset*1*=%2D8` keeps `%2D8` literally, and
  `charset*0=utf; charset*1*=%2D8` decodes to `utf%2D8`. Both are legal
  RFC 2231 the outbound grammar accepts.

The fix for both is to read the identity the way the writer wrote it: framing
through the outbound grammar where it parses, and section 0 alone as the
initial section in the decoder.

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

## BUG-545 - The renderer writes a raw UTF-8 Content-ID under an implicitly 7bit multipart

**Reported by:** the owned outbound Content-Type grammar (cold review of
T-mime4, lateral; traced from source).

`attachment_entity` (`crates/mime/src/render.rs`) writes an attachment's
Content-ID through `HeaderValue::MessageIds`, which keeps UTF-8 identifiers
raw (RFC 6532). The enclosing `multipart/mixed` the renderer builds declares
no Content-Transfer-Encoding, so it is implicitly 7bit while its body holds
8bit header octets, and the renderer documents itself as 7bit-clean (a draft
may later go through a relay without 8BITMIME). bifrost-smtp's Message gate
now counts such header octets toward the parent's domain; the renderer has
no equivalent. Either refuse a non-ASCII Content-ID at render as
`Request(Malformed)` (keeping the 7bit promise), or declare 8bit on the
wrapper and accept that the draft needs 8BITMIME.
