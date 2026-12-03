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

## BUG-250 - An immediate JMAP `draft_send` submits without an `identityId`

**Reported by:** the JMAP draft replacement work (lateral; found in spar).

`draft_send` (`crates/jmap/src/sync/pim/submission.rs`) sets the
`EmailSubmission` `identityId` only on the scheduled path, which resolves it
from the draft's From. An immediate `draft_send` creates the submission
without one, although RFC 8621 section 7 makes `identityId` a required
property, so a conforming server can refuse every immediate send of a saved
draft. The scheduled path's From-to-identity resolution
(`draft_sending_identity`) is the likely fix for both.

## BUG-251 - Gmail `draft_update` and Graph draft saves ignore `DraftPatch::identity`

**Reported by:** the JMAP draft replacement work (lateral).

JMAP draft create and update, and Gmail draft create, save an identity-only
patch's address as From. Gmail `draft_update`
(`crates/google/src/account/pim/compose.rs`) records the identity but renders
the stored From, so an identity-only edit keeps the old sender. Graph's
`message_from_draft_patch` (`crates/graph/src/account/pim/drafts.rs`) never
reads the field on create or update, and reports success for an identity-only
edit. The `DraftPatch::identity` doc states the gap.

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

## BUG-256 - A raw SMTP address header can emit a different recipient list than it parses as

**Reported by:** the address-grammar unification (lateral; found in spar).

`HeaderValue::new` (`Grammar::Raw`) keeps a caller's address value and falls
back to RFC 2047-encoding each space-delimited word that holds non-ASCII
(`crates/mime/src/writer.rs`, raw word encoding). That word can swallow
address structure. `To: Jäne<alice@example.com>, <bob@example.com>` parses
(typed getter, `address_identities`, the `edit_headers` freeze) as Alice and
Bob, but the first word, comma included, is emitted as one encoded word, so
the wire field and the header-derived `Envelope::try_from` (which reads the
emitted fields) hold only Bob. `Équipe:alice@example.com;` is the same shape.
A related gap is that typed getters and the edit guard read `raw_value` while
recipients read the emitted field. `dangerous_new_pre_encoded` makes the two
differ deliberately, and the guard cannot see it. Fix shape needs a ruling:
refuse a raw value on an address header name unless it is wire-legal as
written, or route it through the structured address writer, and let the
build validator and edit guard read the emitted spelling.

## BUG-257 - Header unfolding collapses continuation whitespace

**Reported by:** the address-grammar unification (lateral; found in spar).

`parse_header_block` (`crates/mime/src/header.rs`) replaces each CRLF plus
its continuation whitespace with a single space and trims the line. RFC 5322
section 2.2.3 unfolds by removing the CRLF only. A folded quoted local part
such as `"a  b"@example.com` broken before its two spaces therefore reads
back as `"a b"@example.com`, a different addr-spec, on IMAP submission and
on smtp's header-derived envelope. Any header holding significant runs of
whitespace across a fold is affected the same way.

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
