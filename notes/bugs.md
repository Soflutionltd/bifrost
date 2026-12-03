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

An acknowledged MIME import without a usable id now records an unidentified,
blocking Created step. An ambiguous import failure records an uncertain Created
primary. The remaining gap is a handle that can identify that particular draft
for `draft_send`. Graph's MIME create body carries the original octets in
base64 and has no documented per-import correlation field. Message-ID can be
absent or shared by repeated imports. A recovery design needs provider-backed
correlation while preserving the caller's MIME bytes and existing Graph access.

## BUG-307 - A foreign acknowledgement receipt is ordered against this ledger's own publications

**Reported by:** the cross-restart receipt identity fix (lateral, from a spar
review; read from source, not reproduced by a test).

Receipt IDENTITY now carries the minting ledger's random issuer, but several
sites still ORDER tokens by raw publication number across issuers, and a
foreign receipt (an earlier attachment or an earlier process, whose segment
can be lower, equal or higher) has no meaningful order against this ledger's
ids. In `crates/sync/src/cursor/coverage.rs`, `settle_in` raises the
`persisted` watermark for any same-account token, so a replayed foreign
receipt with a higher number makes a later local retry with no pending claim
answer `AlreadyPersisted` for a write that never landed;
`invalidate_scope_backfill` (a published door) accepts a foreign ceiling and
compares it numerically; the backfill-only fence in `claim_in` compares
foreign numbers raw. In `crates/sync/src/control.rs`, `announce_durable` keeps
the higher token, so a foreign change receipt the writer really persisted can
lose the snapshot to a lower-ranked local one (the store holds the foreign
checkpoint while `pause` reports the local one), or keep a later local commit
out of it. A snapshot fix needs `AckPersistOutcome::Durable` split into a
committed write and an already-persisted answer, since only a committed write
may replace the snapshot. The store-side rewind by a foreign replay is the
separate prior-attachment replay item in `notes/todo.md`.

## BUG-308 - A ledger that mints 2 to the 32 publications spills into the next segment

**Reported by:** the cross-restart receipt identity fix scout (lateral; read
from source, not reproduced or sized).

`PublicationMint::issue` in `crates/sync/src/cursor/coverage.rs` advances the
whole packed `u64` with `wrapping_add`, and fence burns consume the same
sequence, so after 2 to the 32 mints in one attachment the counter carries
into the segment bits, where the next ledger of the process mints, and the
in-process numeric ordering of fences and snapshots breaks. Identity is not
affected, since it rides the receipt's issuer. Make the boundary explicit:
refuse or re-segment at exhaustion rather than spill.

## BUG-309 - A repair acknowledgement whose store write fails is answered Ok on retry

**Reported by:** the unloaded-ledger ack fix (lateral, from a spar review;
verified from source, not reproduced by a test).

`Writer::acknowledge_publication` in `crates/sync/src/engine/writer/repair.rs`
removes the parked resolutions from `pending_repairs` before
`apply_repair_resolutions` runs. When that store write fails the consumer gets
`AckStore`, but a retry of the same acknowledgement replays from its receipt,
finds no parked resolutions, takes the ack-first branch, records the
publication as acknowledged and answers `Ok`, so the repair stays owed while
the consumer believes it landed. The unloaded-ledger path keeps the
resolutions parked and is not affected.

## BUG-310 - Gmail draft_send keeps a Date field spelled with whitespace before its colon

**Reported by:** the SMTP header wire scout (lateral; read from source, not
reproduced by a test).

`restamp_draft_date` in `crates/google/src/account/pim/compose.rs` prepends a
fresh `Date:` and drops existing Date lines by comparing the bytes before the
colon to `date` without trimming, so an obsolete-syntax `Date :` field (RFC 5322
section 4.5 allows WSP before the colon) survives and the sent message
carries two Date fields, one of them the stale draft date. IMAP's twin
(`header_name_is` in `crates/imap/src/account/compose/headers.rs`) trims the
name and removes it.

## BUG-298 - Editing an explicit-envelope message can reintroduce Bcc without keep_bcc

**Reported by:** the root MIME address fix (lateral; verified from source).

`MessageBuilder::build` in `crates/smtp/src/message/mod.rs` strips Bcc by
default but does not retain that policy on `Message`. With an explicit
envelope, `Message::edit_headers` accepts a newly added Bcc and
`Message::formatted` writes it to every recipient, even though the builder
never opted into `keep_bcc`. Decide how to carry the default privacy policy
through edits while preserving the explicit opt-in for EML and transports
that route from headers.

## BUG-299 - Invalid UTF-8 in a raw Message-ID can supply a different submission receipt ID

**Reported by:** the MIME header decoding fix (lateral; verified from source).

`HeaderMap::message_ids` in `crates/mime/src/header.rs` extracts identifiers
from the display view. IMAP's `parse_draft_for_submission` in
`crates/imap/src/account/compose/headers.rs` uses that value for the receipt
while copying the original header bytes into the outgoing message. A value
such as `<id\xff@example.test>` can therefore produce an identifier whose
UTF-8 spelling does not occur in the transmitted or saved message. Resolve
how a raw submission should report an unusable caller-supplied Message-ID.

## BUG-304 - A JMAP problem document overrides the wire status in recovery advice

**Reported by:** the JMAP write-leg classifier fix (lateral; found in spar,
verified from source).

`convert_problem` in `crates/jmap/src/sync/error.rs` prefers the problem
body's `status` member over the HTTP status, and a recognized problem `type`
(such as `notRequest`) selects a protocol leaf before the HTTP status is
consulted at all. A wire 429 whose body is a JMAP problem document therefore
loses its throttle recovery and `Retry-After` hint, even when both statuses
say 429. Write-leg application is unaffected (the leg classifier reads the
wire), but retry advice is wrong. The wire response should drive HTTP
recovery and a consistent problem document only refine the diagnosis.

## BUG-305 - A JMAP write refused with 429 reads uncertain if the deadline fires while its body drains

**Reported by:** the JMAP write-leg classifier fix (lateral; found in spar,
not reproduced by a run).

When a total deadline expires while bifrost-net drains a 429's diagnostic
body, net returns an acknowledged `Timeout` inside `AttemptHistory` with the
429 kept as earlier evidence and an `Acknowledged` verdict.
`bifrost_net::Error::proves_refusal` looks at the terminal `Timeout` and says
false, so the JMAP write leg reads Uncertain for a write the server refused.
Conservative, so no duplicate can result, but the user is told to check a
save that never ran. A fix belongs in net's completion evidence (the refusal
must survive into the classification), not in a JMAP-side reconstruction.

## BUG-306 - JMAP immediate send still reads every HTTP 5xx on a submission as uncertain

**Reported by:** the JMAP write-leg classifier fix (lateral; verified from
source).

The reschedule replacement create now follows the shared write-leg classifier,
where a 501 is a proven refusal (`bifrost_net::is_proven_refusal`). The
immediate-send boundary (`submission_create_error` in
`crates/jmap/src/sync/pim/submission.rs`) still uses
`Application::from_http_submission`, which raises every 5xx, including 501,
and takes the status from a problem body when the wire gives none. Two JMAP
submission paths therefore disagree on a 501. Decide whether immediate send
adopts the write-leg rule; `from_http_submission` is in `crates/types` and has
other providers' callers.
