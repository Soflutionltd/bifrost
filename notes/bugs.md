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
or a teardown that never ran; it lives up to the seven-day expiry we request),
or one made by a second `GraphAccountFactory` for the same credentials. Graph
answers 409 to every create for that resource until it expires, and the
subscribe fails whole-request, so the account has no push for up to a week.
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

Three limits of the JMAP `draft_update` replacement flow
(`crates/jmap/src/sync/pim/draft_update.rs`, `draft_edit.rs`), each needing a
ruling rather than a fix in place:

- A named inline resource (a Content-ID or Content-Location, no attachment
  disposition) cannot be removed. A full attachment list always keeps it,
  because no reading of the HTML proves it unused, so an image the user
  deleted from the body stays as a hidden part. Removal needs an explicit
  per-part operation or a `DraftPatch` field naming the parts to drop.
- An uncertain replacement create records a Blocking `Created` with unknown
  targets. The Message-ID minted for the replacement is not in the evidence,
  so a consumer cannot find a replacement that may have landed except by hand.
- The write legs share `write_leg_error` with the reschedule legs, and so
  inherit the misclassification filed in `notes/todo.md` ("JMAP reschedule leg
  classifier misjudges two error shapes"). A plain acknowledged HTTP refusal of
  the replacement create becomes an uncertain Blocking create, and of the
  destroy becomes `OriginalDraft::Unconfirmed` instead of `Retained`.

## BUG-286 - A root MIME part can carry address fields the message envelope never sees

**Reported by:** the raw-address-header fix (lateral; found in spar).

`MessageBuilder::build` derives the envelope and removes Bcc from the
message-level `Headers` only, but formatting writes the root `SinglePart` or
`MultiPart` headers into the same top-level block
(`crates/smtp/src/message/mod.rs`, root formatting;
`crates/smtp/src/message/mimebody.rs`, part header builder). A root part
carrying `To: bob@example.com` beside a message-level `To: alice@example.com`
puts two To fields on the wire while the envelope holds only Alice, and a
root-part Bcc escapes Bcc removal and goes to every recipient. Needs an owner
for top-level address fields when a part becomes the message body. Not
reproduced by a run.

## BUG-287 - smtp address readers cannot read a group, so a raw group is invisible to the typed side

**Reported by:** the raw-address-header fix (lateral; found in spar).

Typed getters and `address_identities` (originator rule and edit freeze) read
`raw_value` through strict `Mailboxes`, which rejects groups and comments,
while the header-derived envelope reads the checked grammar, which accepts
them. A raw `To: Team: alice@example.com;` therefore sends to Alice, reads as
absent through `headers.get::<To>()`, and makes any later `edit_headers` call
(an unrelated Subject edit included) fail because the freeze cannot parse the
unchanged field. The builder's append now fails the build instead of silently
replacing such a field; the reading side is still split. The fix shape is one
checked address representation that keeps groups, used by getters, append,
the originator rule, the freeze and the envelope. Related: the checked
grammar accepts an unterminated group (a missing `;` only sets the strict
error), so `Team: alice@example.com` passes as a recipient list.

## BUG-288 - parse_header_block attaches continuations across skipped lines and decodes lossily

**Reported by:** the raw-address-header fix (lateral; scout inventory).

`parse_header_block` (`crates/mime/src/header.rs`) skips a colon-less line but
still appends a following continuation line to the entry before it, and drops
a leading continuation line with no previous entry silently. It also decodes
with `String::from_utf8_lossy`, so an 8-bit octet in a draft header becomes
U+FFFD in the envelope IMAP derives while the transmitted bytes keep the
original octet. Both are view-versus-wire gaps on the inbound header reader.

## BUG-233 - Permission-masked EWS reads can establish a false destroy outcome

**Reported by:** the public-folder flag and destroy refusal fix (lateral).

A correlated `GetItem` response with `ErrorItemNotFound` identifies the
request, but Microsoft documents the same code for a missing item and denied
access. `ews/ops.rs` accepts the correlated response and Graph maps it to
acknowledged `NotFound(Message)` on the ordinary hydration stream. The sync
destroy read-back guard in `crates/sync/src/mutation/readback.rs` accepts
that result as proof that an uncertain destroy landed. Keep permission-masked
read-back unresolved without changing ordinary public-folder hydration.
Correlation proves which request failed, and a folder listing also lacks
proof that the caller can see the specific item. The typed category
preflight now fails before writing on this reply. No live Exchange probe was
run.

## BUG-262 - Graph reschedule writes the deferred stamp without queue evidence

`reschedule_send` in `crates/graph/src/account/pim/send.rs` PATCHes
`PidTagDeferredSendTime` by the supplied handle and returns the handle on
success. Graph's PATCH acknowledgment confirms a property write, while the
contract needs evidence that a pending submission was rescheduled. The
current handle comes from the pre-submit draft id, and the PATCH carries
no queued-state guard. Verify the provider mechanism for rescheduling
before treating a successful property write as a queue update.

## BUG-274 - Graph raw send cannot resume an import whose id was lost

`send_raw_message` posts the caller's MIME octets as base64 to
`/messages`. Graph's MIME create format does not accept the JSON extended
property used to recover a structured send's draft. An acknowledged import
without an id or a lost import answer still leaves an unnamed draft, and
repeating the raw send can create another. Rewriting Message-ID would change
caller content and can break signed mail. An existing Message-ID is optional
and can identify several imports of the same MIME. Needs a way to recover a
specific import while preserving the caller's bytes.

## BUG-275 - Graph structured send ignores a selected sending identity

`message_from_send_request` in `crates/graph/src/account/pim/drafts.rs`
does not project `SendRequest::identity` when `from` is omitted, despite the
request contract. Before the saved-draft fix it copied the identity into a
projection that ignored it. Align structured sends with the identity contract
and check precedence against the shared-mailbox `SendAs` modes.

## BUG-283 - IMAP fresh reservations cannot reclaim sibling idle capacity

**Reported by:** the overlapping IMAP ordinary checkout fix (lateral).

`PoolInner::reserve_fresh` in `crates/imap/src/account/pool.rs` waits on the
shared session semaphore and the local pool's idle queue. It backs push and
selected-member replacement. At cap two, three overlapping opens can leave
the oldest pool empty and both newer pools holding one parked member each:
the third open reclaims the oldest primed member. The oldest pool can then
reserve its shared push slot but cannot start a fresh session while both
sibling sessions stay parked. The ordinary checkout fix reclaims sibling
capacity only for ordinary checkout.

## BUG-289 - A receipt saved before a process restart can name a live publication of the new process

**Reported by:** the provider-deletion purge and ack-validation fix (lateral,
from a spar review; verified in source, not reproduced by a test).

`PendingCoverage`'s instance segment comes from `NEXT_LEDGER_ID` in
`crates/sync/src/cursor/coverage.rs`, a process-static counter that starts at
zero, and `AckToken` equality and hashing use only the publication number and
the account. A consumer persists receipts across a process restart, so a
receipt minted by the previous process's first ledger carries the same
segment the new process's first ledger uses: `minted_here` answers true for
it, and its number can equal a live publication's. Consequences wherever the
token is looked up by identity: `claim_in` can `Apply` the live publication's
claim to the old receipt's checkpoint (same stream), the foreign-backfill
withholding in `persist_ack_request` is skipped, and a store-failure
retirement (`retire_publication`) can free the live publication's capacity.
The ack path now binds a receipt to its exact checkpoint before retiring on a
store failure, which narrows but does not close the last case: an identical
checkpoint reissued by the new process still collides. Fix: an issuer
identity that is distinct across restarts (random per `PendingCoverage`, or a
durable counter) in the receipt and in token equality and lookup.

## BUG-290 - An acknowledgement refused because the ledger never loaded leaves its publication pending

**Reported by:** the provider-deletion purge scout and a cold review (lateral;
read from source, consequence not reproduced by a test).

`WriterRequest::reject_unloaded` in `crates/sync/src/engine/writer/protocol.rs`
answers an `Ack` with `Error::AckStore` and retires nothing, while `Writer::ack`
retires the publication on every store failure after a valid
acknowledgement, and `reference/sync.md` documents `retire_publication` as
fired when "the ack was processed but produced nothing durable", because a
pending entry gates every later `pause` / `checkpoint_now`. An acknowledgement
dequeued while the writer cannot load its ledger therefore keeps its boundary
registration and backfill capacity charged although the consumer was told the
write failed. Any fix must run the request-only validation first
(`validate_ack_request` in `acknowledge.rs`), so a receipt naming a sibling
still retires nothing.
