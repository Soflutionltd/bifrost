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

## BUG-349 - Page and backfill publishers can count receivers on a gate bound to another ledger

**Reported by:** a cold review of the repair ledger-binding fix (lateral; traced
from source, not reproduced).

The repair send now refuses a gate bound to a ledger other than the minting
one (`ChangeDelivery::publish_acknowledgeable_on` in
`crates/sync/src/delivery/mod.rs`), but the other producer doors do not.
`PagePublisher::publish_page_claimed` registers on the publisher's own ledger
and sends through `ChangeDelivery::publish_inventory_if_fence`, which counts the
gate's numbered receivers whatever ledger the gate is bound to; the public
`ChangeDelivery::publish_backfill` likewise takes a gate and a ledger
independently and stamps the supplied ledger with the gate's receiver numbers.
Sequence: bind the gate to ledger B, build a publisher on control A, publish a
checkpoint-bearing page. The send reports delivered, so A keeps the checkpoint
pending; drop every receiver, and departure sweeps B, leaving A's entry with
nobody who can acknowledge it. `checkpoint_now` on A then waits forever. The
engine's own wiring pairs one gate with one ledger, so only a standalone
producer reaches this. Fix: the same identity check under the delivery lock in
`publish_inventory_if_fence` and `publish_backfill`, refusing before the send.
The low-level-doors todo entry covers `drive_changes_stream` with
`control: None`; this is the `control: Some(A)` over a B-bound gate case.

## BUG-350 - The orphan retrier's topology bump re-wakes a terminally parked push lane

**Reported by:** the spar and cold review of the Registration-lane park change
(lateral; traced from source, not reproduced).

`PushSupervisor::park` (`crates/sync/src/push/supervisor.rs`) wakes a lane
parked on a terminal session failure (every kind but
`ProxyCredentialsRejected`) on any engine topology bump.
`run_orphan_teardown_retrier` (`crates/sync/src/engine/orphan_teardown.rs`)
bumps topology around each delete attempt, including one that fails and leaves
the orphan registered. So with an orphan outstanding, a lane parked on, say, a
revoked permission reopens its session on the orphan timer, re-sends the
refused request and broadcasts `PushDegraded` again, with nothing about its
credentials or subscriptions changed. True for Connection lanes since the park
existed, and now for Registration lanes too (which before re-ran on every
backoff, so this is fewer retries than they made). Fix direction: wake only on a
topology change that could repair the failure - a successful subscribe or
unsubscribe - not on a failed orphan delete.

## BUG-352 - JMAP thread-target mutations expand an uncorrelated Thread row

The `MutationTarget::Thread` arm in `crates/jmap/src/sync/pim/mail_mutation.rs`
requests one Thread id and takes the last returned row with
`GetResponse::pop`, without checking the row's id or the `notFound` lane. A
reply carrying an unrelated Thread hands its `emailIds` to the mutation, so a
move, flag or destroy can land on a different conversation; a silent or
contradictory answer is not distinguished from a miss. The same uncorrelated
`pop` reads the single Thread and Email in `crates/jmap/src/sync/pim/message.rs`
(read paths, so a wrong row is shown rather than written). Correlate through
`GetResponse::answer` the way `reschedule_send` now does, and test an
unrelated-only answer.

## BUG-353 - JMAP reschedule races a concurrent reschedule into two live replacements

`reschedule_send` in `crates/jmap/src/sync/pim/submission.rs` reads the
submission without requiring `undoStatus: pending` and cancels it without
`ifInState`. Two callers rescheduling the same handle can both read the
pending row; a server that acknowledges the second `canceled` patch as an
already-satisfied update lets both create a replacement, so the message is
sent twice. Require `pending` on the read and guard the cancel with the read's
state, retrying on `stateMismatch` only after a fresh read.

## BUG-354 - GetResponse::answer picks the first of duplicate matching rows

`GetResponse::answer` in `crates/jmap/src/core/get.rs` uses `find`, so a reply
listing the same id twice with different contents silently resolves to the
first row. Every correlated reader, including the reschedule preflight whose
row decides which Email is rescheduled, inherits list order as its answer.
Treat more than one matching row as a contradicted answer. Related, in the
same function's caller: `reschedule_not_found` in
`crates/jmap/src/sync/error.rs` reports both a missing submission and a
missing linked Email as `NotFound(Message)` with no scope, so a caller cannot
tell which one vanished.
