# Sending, drafts and scheduled sends

This page covers the submission doors: `send_message`, `send_raw_message`
and `draft_send`, how a send's outcome is read and reported, identity
selection and send-as, the draft doors including draft update as a
replacement Email, and scheduled sends with their cancel, reschedule and
recovery rules. How a partial commit is classified in general is on
[errors.md](errors.md#partial-commit-evidence).

## Send doors

Every send door submits through one request and reads its outcome from the
submission and the implicit `Email/set` RFC 8621 section 7.5 runs for an
`onSuccess*` argument.

- **`send_message`** creates the draft Email and an `EmailSubmission` in one
  request. The submission names the Email by creation id (`"emailId":
  "#c0"`; RFC 8620 section 5.3), never a nested `#emailId` result reference,
  which RFC 8620 section 3.7 resolves only on method arguments. It then sets
  `onSuccessUpdateEmail` to Sent, or `onSuccessDestroyEmail` when
  `save_to_sent == Some(false)`; a scheduled send instead creates the Email
  held (see [Held schedules](#held-schedules)).
- **`send_raw_message`** imports the uploaded blob, then submits it (`#i0`).
  It never rewrites the caller's bytes.
- **`draft_send`** submits an existing draft and moves it to Sent (see
  [draft_send](#draft_send)).

`SendRequest::validate_recipients` runs before identity lookup or submission
for immediate and scheduled sends, with `Protocol::Jmap`; empty To, Cc and Bcc
is `Request(Malformed)`. The Drafts and Sent role lookup (`role_mailboxes`, one
`Mailbox/get`) runs before any write on all three doors; its errors keep the
public send operation and the read's evidence with an idempotent override, as
an Outlook user expects a transient lookup failure to retry without checking
whether the message was sent. Submission creates omit `undoStatus`, which the
server sets.

The `onSuccessUpdateEmail` payload (`EmailPatch::submitted_to_sent`) is built
from dotted paths, as in RFC 8621 section 7.5's example:
`mailboxIds/{draftsId}: null`, `mailboxIds/{sentId}: true`,
`keywords/$draft: null`. Assigning `mailboxIds` whole would drop unrelated
memberships the message holds. With no resolvable Drafts mailbox the drafts
path is omitted, and the message gains Sent and keeps what it had. Repeated
on-success Email patch builders for one submission keep earlier entries, for
creation-id and existing-id references alike.

### Read receipts

`send_raw_message` submits with no explicit envelope, except for a read
receipt: a top-level `multipart/report` whose `report-type` is
`disposition-notification` (RFC 8098) or `global-disposition-notification`
(RFC 6533) is submitted with an empty `mailFrom`, the null reverse path RFC
8098 section 3 asks for so a receipt never bounces to someone who did not ask
for mail, and RCPT TO from its own To, Cc and Bcc, one per mailbox, first
spelling kept. The rule is `bifrost_mime::HeaderMap::read_receipt_recipients`,
the one IMAP submits by. These are `Request(Malformed)` before any call:

- a second Content-Type field beside such a declaration
- more than one `report-type` (repeated, plain beside an RFC 2231
  continuation, or a repeated section)
- a `report-type` in RFC 2047 encoded-word form
- a malformed header line
- recipients that fail the checked address grammar or name nobody

A server that refuses the empty `mailFrom` refuses the submission, and that
refusal is reported, never retried with a non-null path.

## Reading a send's outcome

The submission result is examined before the preceding Email create or import
result, so a malformed Email result cannot hide an acknowledged submission.

### The implicit Email/set

All three sends read the per-item answer of the implicit `Email/set`, keyed by
the Email's native id, through one classifier (`take_implicit_email_set`):

| Implicit answer | `SentCopy` on the Sent move |
|---|---|
| `updated` | `Filed` with the Email's owner-qualified id |
| `notUpdated`, or a method error other than `serverPartialFail` | `NotFiled { MoveRefused }` |
| Absent, undecodable, `serverPartialFail`, or silent about the id | `Uncertain` |

Both refusal and uncertainty carry a `Warning`, with no `AccountError` that
might invite a resend. An explicit `notFound` reports the Email was gone when
the server tried to file it; other refusals warn that the Email may remain in
Drafts. On the destroy path the Sent copy is `NotRequested` whatever the
answer.

The receipt id of an immediate send is `SubmissionRef::Message` of that Email
(`submitted_email_ref`), unless the implicit answer established the Email is
gone (an applied destroy, or `notFound` for the move or the destroy), when it
is `SubmissionRef::Correlation`. A refused or unconfirmed outcome stays
`Message`, since the Email may still be there.

Whenever the implicit step was refused or not confirmed, `SendReceipt::staging`
names the Email by its owner-qualified message id, with
`StagingAction::{FileToSent, Destroy}` and
`StagingOutcome::{Refused, Unconfirmed}`: an enterprise user expects a sent
message never to sit unseen in Drafts looking unsent. It is a message id, not
a `DraftHandle`, so it is never offered for editing or sending again. A
refusal proves the step changed nothing, not where the Email is; an explicit
`notFound` names nothing. A scheduled send's surviving Email backs its pending
submission and is what a reschedule resubmits, so it is not cleaned up; its
staging warnings say the message was scheduled, not sent.

The implicit response carries the post-move state, which the send paths use
for their compare-and-swap cache advance; `draft_send` probes only when it
cannot supply a nonempty state. The post-submit probe is best effort, since a
cache refresh cannot reverse a committed send.

JMAP send receipts leave `recipients_not_accepted` empty. `EmailSubmission`
exposes `delivery_status()`, and each entry `smtp_reply()` and `delivered()`,
but these describe asynchronous delivery progress, not this call's acceptance:
a negative result can follow an accepted submission, and an enterprise user
expects later non-delivery to arrive as a delivery report without being
invited to repeat the send. These doors do not poll delivery status.

### Naming the submitted Email and submission

Every send door (`send_message`, `send_raw_message`, `draft_send` and the
reschedule replacement) sends an empty `createdIds`, which asks the server for
the map (RFC 8620 section 3.3). The response envelope keeps `createdIds` raw,
so a malformed map never fails the decode of an acknowledged send.

After an acknowledged submission, the submitted Email is named by up to three
sources (`submitted_email_id`): the create or import answer's id, the
`createdIds` entry for its creation id, and the `emailId` the correlated
submission echoes. Every source that names an id must name the same one. Any
of these is `Protocol(ContractViolation)` and identifies nothing:

- a source naming an Email beside a refused create
- two sources that disagree
- a malformed `createdIds` entry: not a string, empty, not a valid native id,
  or a key repeated with different values (which a JSON parser would collapse
  last-wins)

That contradiction stays an error whose record commits the submission
(`Blocking`) and records a `Created` step with unknown targets only when the
create's own answer proved one, never beside a refused create.

The submission is named from two sources (`named_submission`): the create's
answer id and the map's `submit0` entry. Agreeing sources, or one alone, name
it; disagreement, a malformed or empty entry, or a map that is not an object
names nothing, which costs only the handle: a disputed id is never published.
A submission refusal or `stateMismatch` beside a `submit0` entry is
contradicted by the server's own record of a create, so it is an uncertain
submission, never retried by the guarded loops and never followed by Email
cleanup, since the message may be queued.

### Unidentified sends

A create that was not refused but named no usable id (or went unanswered),
with no source naming one, is still a sent message: the submission's
`#<creation-id>` resolves only once the Email exists. Such a send is `Ok`
(`unidentified_receipt`): an enterprise user expects an accepted send shown as
sent or scheduled, not a failure inviting a duplicate.

- An immediate send's receipt is `SubmissionRef::Correlation` over
  `jmap-submission:` plus the owner-qualified submission id, or `jmap-local:`
  plus 128 random bits when the submission was unnamed too (a process-local
  clock-and-counter token if entropy fails).
- A scheduled send is `Scheduled` with its handle, else
  `ScheduledUnidentified` over the submitted Email's id or such a token, on
  this path and on a scheduled `send_message` alike (`scheduled_ref`).
  `scheduled_sends_list` can recover the handle.
- The implicit transition is observed but no per-item answer can be
  attributed, so the Sent copy is `Uncertain` (or `NotFiled` on a method-level
  refusal, `NotRequested` on the destroy path), never `Filed`, and `staging`
  keeps its warning with `email: None`.

An empty id never becomes an `ObjectId`. How id-less creates are reported on
other doors is on
[errors.md](errors.md#acknowledged-creates-without-an-id).

### Refused submissions and cleanup

After the Email create or import succeeds, only a submission `notCreated`
entry or a correlated method-level error other than `serverPartialFail`
permits a best-effort destroy, and that destroy is guarded
(`discard_created_send_email`). Once the refusal is answered the Email is a
visible draft, and an Outlook user expects a refused send to leave no stray
copy but never to lose what another device or delegate did with it meanwhile.

- The destroy runs under `ifInState` set to the `newState` of the send's own
  create or import answer. A `stateMismatch` is rechecked with
  `Email/changes` from that state: an Email named in `updated`, `destroyed`
  or `created` is kept, an untouched one retried under the walk's `newState`
  (three attempts, eight pages per walk).
- Before every attempt an `EmailSubmission/query` asks whether a pending or
  final submission names the Email, since a submission need not move Email
  state. One that does keeps the copy and marks its `Created` step
  `Blocking`; a copy kept because the walk found it changed is queried again.
- That query (`email_submitted`, shared with `draft_update`,
  `draft_discard`, `draft_send` and reschedule) takes an empty answer as
  proof only from position 0 with a positive `limit`; any other empty page
  fails closed.
- No usable anchor state, a failed or uncorrelated changes walk, a failed
  query or exhausted attempts keep the copy. A kept copy records no
  compensation and adds a support-only note; a destroy answered `notFound`
  records none either. A missing `destroyed` answer is `Unconfirmed`.
- A submission created between the query and the destroy without moving Email
  state is not seen.

A proven refusal can destroy only an Email this call created, never a
caller-owned draft, and cleanup runs after the cache advance. Its result is a
compensation naming only that `Created` step. Cleanup errors keep their own
hints, scopes and causes and never replace the primary refusal. A
`serverPartialFail` submission may have changed server state and is excluded:
the Email stays, with Uncertain Submitted and committed Created facts.

The Email leg of a failed submission is classified once (`email_leg`):

| Email leg | Record |
|---|---|
| Identified create | Committed `Created`, compensated on a proven refusal |
| Create answered with no usable id | Committed `Created` with unknown targets |
| Unanswered, contradicted or undecodable create | Uncertain `Created` sibling |
| Answer id the `createdIds` map disputes | Unidentified |
| Create proven without an id, or silent | Recorded by the map's id, so the user can find the copy; only an id the create's own answer named is destroyed |
| Refusal beside a map entry | Uncertain |

Beside a proven submission refusal, the unidentified and uncertain legs are
`AuxiliaryResidual`: the user can retry without first finding an unidentified
working copy. A proven Email refusal that explains why the submission could
not resolve its reference stays a support-only diagnostic. A missing,
undecodable or incomplete submission result keeps the Email and the leaf
classification with an Uncertain `Blocking` Submitted primary, requiring
reconciliation before another send.

A scheduled send validates the created submission id. Missing usable Email or
submission ids after an acknowledged creation are committed unidentified
`Blocking` effects with an effectless extraction primary, projecting
`PartialCommit` with `CheckTarget` and `ObserveOnly`. See
[Partial commitment](../error-model.md#partial-commitment) for the replay
rules.

An immediate send's `EmailSubmission/set` create uses the same wire refusal
evidence as a reschedule replacement (see
[errors.md](errors.md#partial-commit-evidence)): a 501 with no earlier
possibly committing attempt is a proven refusal, an ambiguous 5xx leaves the
submission uncertain. Method-level and per-item refusals keep their typed
handling.

## Identity selection

Every submission create has an `identityId` (RFC 8621 section 7 gives it no
default), resolved in `sync/pim/settings.rs` from one `Identity/get` of the
submission account before any write: by id when the request names one, else a
full listing. A failed read has idempotent recovery.

A full listing is an `ids: null` read, which RFC 8620 section 5.1 lets a
server refuse with `requestTooLarge` once the account holds more identities
than `maxObjectsInGet`, and JMAP gives no way to page it. That refusal proves
no identity, so the send refuses `Unsupported(IdentityListingTooLarge)` before
any write, keeping the server's code as evidence. The reason is separate from
`IdentitySelection` because the remedy differs: an ambiguous choice is settled
by naming an identity, while an unlistable account cannot offer one, and a UI
should say the account has too many identities. `identities_list` refuses the
same way (`listing_too_large`); a by-id read the server refuses stays
`Request(PayloadTooLarge)`. The raw lane and `draft_send` always list.

The identity is chosen in this order:

1. An explicitly selected identity always wins. Its id must name the account
   it is used on; one naming another account or none is
   `Unsupported(IdentitySelection)` before the lookup.
2. The identity covering the author: exact over a same-domain wildcard, then
   by id, never the server's row order.
3. The account default: the first discovered own address (login address,
   Principal address and aliases, then session username) that is the address
   of exactly one concrete identity (exact mailbox match on any hint first,
   then case-insensitive, since a login address is often typed in another
   case), else the account's only concrete identity. A listing with a
   repeated, contradictory or unreadable row proves no default.
4. With no default, `Unsupported(IdentitySelection)`.

Addresses compare as addr-specs (`bifrost_mime::parse_addr_spec`): the domain
ASCII case-insensitively, the local part exactly after a quoted string is
unquoted, so an identity `alias@x` covers a raw From `"alias"@x`. A bare `*`
local part is a wildcard, a quoted `"*"` a literal mailbox. A row without an
id, or whose email is not one addr-spec, is unreadable and never selects; a
by-id read whose correlated row has such an email refuses as an identity with
no usable address.

Bifrost selects an identity; it does not judge permission. A personal or
`OnBehalfOf` From no identity covers stays on the wire with the default
identity, because a server may permit an alias it does not list, and a
refusal arrives as `forbiddenFrom` / `forbiddenMailFrom` (`PermissionDenied`
with the code in wire evidence). A structured send with no `from` takes the
resolved identity's address, so a scheduled send with neither `from` nor
`identity` schedules as the user's own identity. A wildcard identity never
supplies From. The explicit envelope follows From, deduplicates RCPT TO, and
is sent on every structured send. `send_raw_message`'s identity covers the
message's completely parsed From list, else its single Sender, else is the
default.

### Send-as and on behalf of

`SendRequest::send_as` routes a send to a seeded shared account advertising
Submission, resolves the shared identity the same way (no own-address hint
applies), and submits with it. Scheduled send-as is unavailable. The send-as
branch runs before the primary account's Submission check.

- **`As`** makes the shared mailbox the author. A `from` exactly equal to one
  of the mailbox's concrete identities selects it, which is the door to a
  multi-identity mailbox, since the consumer cannot list shared identities.
  Any other `from` is overridden by the mailbox default.
- **`OnBehalfOf`** keeps an explicit author, as Graph does, selects the
  identity covering it, and names the authenticated user as Sender: the first
  discovered own address (login address, then Principal address and aliases,
  each kept only when it is one addr-spec), else the default identity of the
  user's personal Submission account (the registered default when the
  session marks it `isPersonal`, else the session's only personal Submission
  account). The session username alone is never the Sender, since RFC 8620
  makes it a credential name. With neither, the send refuses
  `Unsupported(IdentitySelection)`: an Outlook user sending on behalf of a
  mailbox expects the recipient to see the delegation. Such a send lists the
  personal account's identities first, so naming the shared identity does not
  spare that read.

Every id a send-as returns is owner-qualified: `SendReceipt::id`,
`SentCopy::Filed`, and the Email and Submission targets of a partial-commit
record. The wire keeps the native id. Send-as routing precedence is feature
availability, scheduled-send support, known mailbox, then that mailbox's
Submission capability; the unknown-mailbox branch is `Request(Malformed)`
without an unsupported reason.

## draft_send

`draft_send` resolves Sent and Drafts from one `Mailbox/get`, then reads the
addressed Email's keywords and From. Explicit absence is
`NotFound(Message)`. Draft and identity read failures have idempotent
recovery, since submission has not run.

- **Author.** `header:From:all` must hold exactly one raw field and
  `Email.from` one usable address; otherwise `Request(Malformed)` before
  staging or submission. Its identity is resolved from the saved From through
  the same `Identity/get` a send makes; an unusable From or unresolvable
  identity refuses before submission.
- **Eligibility** is `draft_update`'s `check_editable`: a missing `$draft`
  (an omitted keywords property included), `$bifrost-held`, or a pending or
  final `EmailSubmission` naming the Email (one `EmailSubmission/query`
  through the owner's Submission view) refuses `Unsupported(RequestShape)`
  scoped to the message before any write. Keywords are case-insensitive. An
  Outlook user expects a stale handle to refuse after a successful move clears
  `$draft`, and a message already scheduled or sent never to go out again
  because a failed Sent move left `$draft` set.
- **Guarded submission.** Each attempt first reads the EmailSubmission state
  (before the draft read and the query) and submits under `ifInState` with
  it, so of two concurrent sends of one draft only the first create lands;
  the other answers `stateMismatch` and re-runs the preflight, which finds the
  winner and refuses. Up to three attempts absorb unrelated submission
  traffic. A scheduled release time is rechecked before each dispatch.
- **Envelope.** An immediate send lets the server derive the envelope. A
  scheduled one (a positive `maxDelayedSend`) validates the instant, reads To,
  Cc and Bcc, and sends an explicit envelope with `holduntil`; missing
  recipients refuse before submission. The envelope reflects the addressing
  read before the write.
- **Sent copy.** `save_to_sent = Some(false)` is a provider limit here, as
  for Gmail and Graph: the draft is filed and the receipt's `SentCopy` reports
  the filing. Honouring the decline would mean destroying the caller's own
  Email, which may be filed elsewhere, be a stale handle to a sent message, or
  change between read and submit, and JMAP has no conditional
  `onSuccessDestroyEmail`.

A server that purged a `final` submission, or a relay that discards
submissions once accepted, hides an earlier send from the eligibility check.

### Staged send for an origination instant

`send_message` sets `sentAt` from `SendRequest::origination_date` (refused
before any request when out of range, see
`SendRequest::resolve_origination_date`) and leaves it to the server when
`None`. A caller-chosen `SendRequest::message_id` is validated at the same
point and written bare as `Email.messageId`. RFC 8621 makes a stored Email's Date immutable, so `draft_send` with
an origination instant sends a staging Email in the draft's place
(`sync/pim/staged_send.rs` has the full rules):

1. The draft is downloaded, its `Date` set to the instant and its
   `Message-ID` minted fresh.
2. The result is imported without `$draft`, in Drafts, with the linkage
   keyword `$bifrost-sent-for-<sha256 of the draft id>`, and submitted in the
   same request. The import is guarded by the Email state that proved the
   draft live, the submission by the EmailSubmission state read before that.
3. The draft is destroyed once the send is accepted; a failed retirement is
   reported in `SendReceipt::draft_discard`.

A DKIM-signed draft, or a call with no instant, submits the stored Email as
it stands. There is no claim on the draft; every door reads the linked
staging Emails instead. `draft_send` reads them first, and a pending or final
submission naming one completes that earlier send (retiring the draft, never
submitting again), so a lost answer finishes on the outbox's next replay.
`draft_update` refuses a draft whose staging Email was sent, and
`draft_discard` removes it as a leftover; both remove unsubmitted staging
Emails first under the state they read the draft at. A staging Email is
submitted only by the request that imported it. A repaired import (RFC 8621
section 4.8) is what goes out. An Outlook user expects a queued message to
have the moment they pressed Send and to go out once.

Accepted limits: a server that forgets accepted submissions; a non-bifrost
client sending the draft; and a staging Email whose Sent filing failed being
destroyed by a concurrent discard or edit between that door's submission
check and its guarded destroy, which erases the evidence and lets a surviving
draft be sent again.

## Drafts

`draft_create` works against Drafts and creates through the primary
Submission account when it exists, else the primary Mail account. Draft
handles are owner-qualified. `draft_update`, `draft_discard` and `draft_send`
route the handle to the Mail account it names, whichever account is the
Submission primary now, and check for pending submissions through that
account's own Submission view; `draft_send` refuses `SubmissionUnavailable`
when the account has none. A handle naming no reachable account is a local
`NotFound(Draft)` before any request. Every draft door refuses an Email
carrying `$bifrost-held`, even one some writer added `$draft` to: an Outlook
user changes a scheduled message by cancelling or rescheduling it.

A draft create or update with an identity and an omitted From resolves the
identity and saves its concrete address as From, refusing a wildcard, which
names no From. An explicit From, a clear included, takes precedence. The
identity is resolved on the caller's patch before any merge, so a stored From
never masks the identity asked for.

References entries on `send_message`, `draft_create` and `draft_update` are
held to the shared entry rule (`bifrost_types::message_id`): an entry that is
blank, only brackets, or holds whitespace or a control character is
`InvalidArgument` field `references` before any read, upload or write, since
the server renders the array into one whitespace-split header and a dropped
entry would turn an edit into a clear. Each entry loses exactly one optional
bracket pair (`reference_id`) for the bare-id property, or keeps it for a
header-only splice; an empty list is the clear.

### Attachments

`attachment_upload` stores bytes in the account selected for draft editing
(Submission when present, else Mail) and returns an opaque handle with the
blob id and its source account; it keeps blob id and MIME type, not the
uploaded filename. Blob ids are account-scoped, so a send to another account
uses `Blob/copy` and the destination id before building the Email body.

- A handle without a source account is refused, since its owner cannot be
  established.
- A handle whose source account the live session no longer holds is a local
  `NotFound(Account)` with `AbsenceEvidence::Local`, checked before the
  same-account fast path and any `Blob/copy`.
- `Account::upload` refuses an answer naming another `accountId`
  (`ResponseAccountMismatch`), so no blob ref, handle or inline part ever has
  another account's blob id.
- The raw-send blob upload leaves only unreferenced server-collected storage
  before the set, so it needs no partial-commit producer.

### draft_discard

`draft_discard` (`pim/drafts.rs`) destroys only an Email it has just proved
to be an unsent draft. It reads `id` and `keywords`, refuses
`Unsupported(RequestShape)` scoped to the message when `$draft` is gone or
(where the account has a Submission view) a pending or final submission names
it, and destroys under `ifInState` set to that read's state. A `stateMismatch`
re-runs the read and checks, up to three attempts, then surfaces as
`ConcurrencyConflict`. An Email the read confirms gone is success, as a
destroy's `notFound` is. An Outlook user discarding a stale handle expects
never to lose the sent message or the Email a pending schedule needs.
`ifInState` covers Email state only, so a submission created after the query
without moving Email state is not seen, and a purged `final` submission makes
an empty query no proof the Email was never sent.

## Draft update is a replacement Email

RFC 8621 section 4.6 lets a client change only `keywords` and `mailboxIds`
on a stored Email, so `draft_update` (`sync/pim/draft_update.rs`, pure edits
in `sync/pim/draft_edit.rs`) saves an edit as a new Email and retires the old
one. It returns `DraftUpdated`: the replacement's handle, what became of the
original (`OriginalDraft`), and whether the server stored what was written.
The consumer adopts the returned handle before it saves, sends or discards
again: JMAP ids are server-assigned and bifrost holds no durable id map, so
the replacement's id can reach the consumer only through the return value.
Graph and Gmail edit in place and return the same handle.

### Read and check

The flow reads the stored draft and the Email state, then refuses a message
that has lost `$draft` or that a pending (a scheduled send: cancel or
reschedule it) or final (already sent) `EmailSubmission` references. A
canceled submission leaves the draft editable. An empty patch stops here and
returns the same handle, proving it a live, editable draft.

### Write the replacement

The replacement has the stored keywords and mailboxes, a fresh Message-ID
(one per call, kept across re-reads: a refused write created nothing and every
re-read reads the same Email, whose From is immutable) and `receivedAt` set to
the save time, guarded by `ifInState` of the read state.

- A header-only patch splices the stored raw message's top-level header
  block and `Email/import`s it, keeping every body octet, and reuses its
  spliced upload for the same source blob. A splice requires a nonempty
  source `blobId` before staging cleanup, so a save that fails for missing
  source content leaves the staging copy intact.
- A body or attachment patch rebuilds the body tree through `Email/set`,
  carrying untouched parts by blob with their own header fields.
- The Message-ID domain comes from a single usable author in the patched
  From, or the one raw From field. Repeated From fields, several authors, a
  cleared From or no usable domain yield `localhost`, so an unrelated edit
  keeps the From fields without attributing the Message-ID to one of them.

Only a body with one reading is rebuilt: a plain leaf, an HTML leaf or a
two-branch `multipart/alternative`, optionally the first child of a
`multipart/mixed` whose other children are attachments (an attachment
disposition, or a non-text leaf with a Content-ID or filename). A nested
multipart with any field beyond its boundary and transfer encoding, an
unknown transfer encoding or an ambiguous leaf refuses before any write: an
enterprise user who changed one part expects the rest exactly as left. A
rebuilt multipart's preamble and epilogue are not kept, because JMAP does not
expose them. A carried leaf that becomes the root keeps only its Content-*
fields, so no field is stated twice (RFC 8621 section 4.6); a nested leaf with
fields of its own is kept inside a one-child `multipart/mixed`.

### Attachment and inline-part rules

A full attachment list (`attachments_inline`) replaces the visible
attachments (an attachment disposition, or unnamed) but keeps every named
inline resource (Content-ID or Content-Location): no reading of the HTML or
its stylesheets can prove such a resource unused, and a stale hidden image is
harmless where a broken one is not. A part with an explicit attachment
disposition follows the list even when the HTML uses it: an Outlook user who
removes an attachment expects it not sent.

- A new part with the same Content-ID supersedes the stored one, which goes
  or stays under its Content-Location alone, so one part answers each `cid:`
  reference. Two new parts claiming one Content-ID are refused.
- A named inline resource is removed by naming its stored occurrence in
  `DraftEdit::remove_parts`. The reference is the `AttachmentPart` a Full
  hydration lists in `Message::draft_parts`: the part's `partId` bound to the
  qualified Email id and witnessed by its blob id and header fields in order.
  A content key cannot stand in: identical bytes share a blob id on
  content-addressed servers, and location-only parts have no Content-ID.
- `draft_parts` comes from the same classifier and body properties the
  editor reads, so a reference is issued exactly where the writer accepts
  it, and only on a `$draft` Email whose every leaf has a part id unique
  across the tree. It is separate from `Message::attachments`.
- A reference naming another Email or version, no part, a body leaf, a part
  whose blob or headers differ, or one part twice refuses the whole edit.
- Removals apply first, then the full-list and Content-ID rules.

The body plan and removal checks run after each read and eligibility check.
The attachment preflight decodes uploaded handles and checks their source
accounts before staging cleanup or any upload, so a stale attachment
selection fails without changing the staging Emails; a handle that cannot be
decoded or routed is still refused only at upload time, after cleanup.
Cross-account `Blob/copy` runs after cleanup with a live route check. A
`stateMismatch` re-reads and re-checks within the attempt limit; the new body
plan reuses the transferred blobs, and each import uses the latest Email
state, keywords and mailboxes after checking eligibility again.

### Retire the original

The original is retired only when the replacement is identified, distinct
from the original, and stored as written (an import whose answered `blobId`
differs was repaired by the server, RFC 8621 section 4.8, and is reported with
`stored_as_written: false`). The destroy is guarded by the state the write
produced and never retried: a mismatch reads whether the original survives and
reports it, because a stale copy in Drafts is better than deleting what
another client just saved.

A replacement write that may have landed has a `Blocking` uncertain `Created`
record with the original draft as `Source` and a `TargetCorrelation::JmapKeyword`.
Both writers add a fresh reserved keyword to the replacement in the create
request. It persists on the Email, stays hidden from public flags, and is
excluded when a later edit creates a new replacement. An Outlook user whose
save went unanswered expects to recover the copy even if the server repaired
its Message-ID.

Search for the keyword with `search_messages` and `SearchFilter::Labeled`.
For a shared account, combine it with an `In` filter naming an owner-qualified
mailbox that contains the draft. JMAP translates the label to the exact
`hasKeyword` filter (RFC 8621 section 4.4.1). Treat a match as a candidate.
A miss leaves the replay gate in force. Keyword retention through server
repair is unverified against a live server.

An acknowledged replacement still reports the Message-ID it was written with
in `DraftUpdated::written_message_id`. If the replacement comes back unnamed
and the server rewrote that header, a search using the written value can miss.

Both write legs narrow their errors to
non-idempotent, while `DraftUpdate` stays idempotent in the operation table
for Graph and Gmail. Whether a leg may have landed is the shared write-leg
classifier's call: a throttled create is a plain retryable failure, a
throttled destroy is `OriginalDraft::Retained`. A cleanup failure never fails
the call; `Retained` or `Unconfirmed` carries the evidence.

The pending-submission check and the guarded write cover two object types with
no joint precondition, so a submission created between them is not seen. Two
concurrent saves of one version can each leave a replacement; both survive,
so no version is lost.

## Scheduled sends

Scheduled send uses RFC 8621 and RFC 4865 FUTURERELEASE. When
`SendRequest::scheduled` is `Some(t)`, the boundary validates `t` against
`max_delayed_send` through the checked timestamp boundary (an unrepresentable
instant is `Request(Malformed)`), forces an envelope, and stamps `holduntil`
(RFC 3339) as a `mailFrom` parameter. A scheduled send returns the
EmailSubmission id as `SubmissionRef::Scheduled(ScheduledSendHandle)`, the
only type `cancel_scheduled_send` and `reschedule_send` accept;
`reschedule_send` returns the replacement's handle.

Handles route to the Submission account that minted them: the Submission
primary or any session account the live session lists with Submission, with or
without Mail; a slot cached at open is not enough. Neither door is gated by
`scheduled_send`, which describes scheduling a new send through the primary:
an Outlook user whose window was closed after queueing still expects to
cancel. Reschedule refuses `Unsupported(ScheduledSendUnavailable)` only when
the owner's own window is zero, and bounds the replacement by the owner's
`maxDelayedSend` from the live session. A handle naming no reachable account
is a local `NotFound(Message)` scoped to the Submission. A send scheduled
under an unqualified handle cannot be cancelled or rescheduled with it;
`scheduled_sends_list` re-keys it.

### Cancel

`cancel_scheduled_send` sets `undoStatus: canceled`, added with `call_as` so a
refresh that withdrew Submission keeps it off the wire. On an owner serving
Mail it first reads the row and its Email; a pending schedule takes the
guarded path below, and any other cancel (row not pending, Email gone, no
Mail, a failed read, a state that kept moving) is the plain update. A
correlated `updated` is success, including an already-canceled submission the
server accepts. Per-id refusals are scoped `ErrorScope::Submission`
(`withdraw_answer_error`), and the reschedule's cancel leg classifies them
the same way:

| Refusal | Outcome |
|---|---|
| `notFound` | `NotFound(Message)`, `AbsenceEvidence::Local`: the server no longer holds the schedule |
| `cannotUnsend` | Terminal `Request(PreconditionFailed)`: too late to cancel, not a vanished message |

### Reschedule

`reschedule_send` reads the submission and correlates the answer to the
requested id; an unrelated, silent, duplicated or contradictory answer
refuses before any write (a declared miss is `NotFound`). The preflight reads
wrote nothing, so their failures retry even though `RescheduleSend` is not
idempotent.

- A row without `identityId` or envelope recipients, or with a missing or
  unknown status, is refused as malformed rather than canceled into a
  replacement that could not repeat it.
- Only a pending row is rescheduled. `final` and `canceled` (typically by a
  concurrent reschedule holding the replacement) are `NotFound(Message)`
  scoped to the Submission with `AbsenceEvidence::Local`: RFC 8621 keeps the
  submission and Email lifetimes apart.
- A pending submission whose linked Email is confirmed missing is refused
  `Unsupported(RescheduleSend)` with `RequestShape` before any write: the
  message will still go out as scheduled and can be cancelled, but JMAP keeps
  no copy outside its Email, so nothing can be resubmitted. A `NotFound` would
  tell an enterprise user a pending send is gone. bifrost never creates such
  a schedule.
- The new instant is validated before the cancel, preserving the existing
  schedule when the replacement cannot be represented, and rechecked before
  each cancel dispatch, never after a confirmed cancel: an Outlook user who
  loses a second to the network expects the message to go out, not to find it
  silently unscheduled.

The cancel has `ifInState` set to the submission read's state, so of two
concurrent reschedules only the first cancel lands; the loser re-runs the
preflight, sees `canceled` and refuses instead of creating a second
replacement. Up to three guarded attempts absorb unrelated traffic, then the
mismatch surfaces as `ConcurrencyConflict`.

The replacement repeats the original `identityId`, `emailId`, every `rcptTo`
with its parameters, and the `mailFrom` parameters except `HOLDFOR`,
`HOLDUNTIL` and `ENVID` (case-insensitive; ENVID may be the server's id for
the old transaction), then sets the new `holduntil`: an Outlook user moving a
send time expects the same sender and delivery options. Once the old
submission is canceled, nothing stops another door submitting the same Email,
so the replacement is never unguarded: each attempt queries for a pending or
final submission naming the Email, then creates under `ifInState` with a state
read no later than that query (the cancel's `newState` first, a fresh read
after a `stateMismatch`). A rival found is terminal `Request(PreconditionFailed)`
with a record of the committed `Cancelled` step and an unapplied replacement:
the message goes out once, through the other send. Three attempts absorb
churn, and exhausting them surfaces the `stateMismatch` with the same record.
An unguarded fallback would risk a duplicate sent to customers, which cannot
be taken back. A relay that discards a submission once relayed can hide a
rival immediate send.

| Cancel or replacement outcome | Result |
|---|---|
| Cancel refused (proven) | Plain leaf; no replacement can be live |
| Cancel uncertain (unanswered, contradicted, undecodable, wire failure neither `Unsent` nor proven refusal) | Leaf with a lone uncertain `Blocking` `Cancelled` primary, no replacement, projecting `[CheckTarget]` |
| Replacement fails after a confirmed cancel | Leaf with a `Blocking` `Cancelled` step and the replacement Submitted primary |
| Replacement refused, terminal | Stays terminal |
| Replacement refused, retryable | Protected `PartialCommit` reconciliation |
| Replacement uncertain | Requires observation with `CheckTarget` and `ObserveOnly` |

## Held schedules

A scheduled `send_message` does not use `onSuccessDestroyEmail`, even with
`save_to_sent = Some(false)`: RFC 8621 section 7.5 runs it when the submission
is created, leaving nothing to resubmit, and an Outlook user expects to move a
scheduled send's time whether or not they keep a Sent copy. The Email is
created held (`held_send`): in Drafts, without `$draft`, with the fixed keyword
`$bifrost-held` and a digest keyword `$bifrost-hold-<sha256 of its Message-ID,
NUL, the Drafts mailbox id>`, under a Message-ID minted for it, submitted with
no `onSuccess*` action, so the receipt is `SentCopy::NotRequested` with no
`staging`. A held schedule stays held while its send time moves.

An Email counts as held only while its single Message-ID and single mailbox
reproduce the digest, `$bifrost-held` is present, and (for the destroying
sweep only) `$draft` is absent; a copied keyword or a moved Email no longer
verifies. The digest is a consistency check, not bound to the server-assigned
id: binding it needs a write after the create, which opens a
held-but-unverifiable window or splits the create-and-submit request. A
same-mailbox, same-Message-ID copy that keeps the markers and that another
client then submits and leaves in Drafts therefore satisfies the sweep and is
destroyed. Restores are unaffected, since their Email id comes from the
withdrawn submission.

### Cancelling a held schedule

Only a caller whose own guarded withdrawal (`ifInState` at the state its read
saw the row pending at) landed may return the held Email to a draft, so a
rival withdrawal loses with `stateMismatch` and no stale answer authorizes a
restore over a replacement. `cancel_scheduled_send` of a pending held schedule
rides the restore on the cancel (`onSuccessUpdateEmail` keyed by the
submission id: `$draft` on, both hold keywords off), as Outlook returns a
cancelled scheduled message to Drafts. RFC 8621 section 7.5 runs that patch in
the same method as the withdrawal, so no crash falls between them; the
accepted cost is that the patch is conditional on the withdrawal rather than
on the Email's contents.

The patch is attached only when the hold has no operation markers and one
`EmailSubmission/query` (pending or final, naming the Email, `limit` 2 with
`calculateTotal`) proves the withdrawn submission is the only one. A
dispatching marker can denote a replacement with unresolved cleanup, and a
withdrawal marker beside a pending row is ambiguous evidence of another
submission; either, a rival, or an inconclusive lookup leaves the Email held
while the guarded cancel proceeds. The implicit answer classifies restoration
as restored, gone, refused or unconfirmed, and the receipt reports the
confirmed withdrawal with that evidence.

Reschedule preflight requests the Email's keywords and hold evidence. An
unreadable keyword set or an existing `$bifrost-withdrawn-*` or
`$bifrost-dispatching-*` marker refuses before the cancel.

### Rescheduling a held schedule

A held reschedule's guarded cancel adds
`$bifrost-withdrawn-<generation>-<unix seconds>` through
`onSuccessUpdateEmail` keyed by the old submission, with a random 64-bit
lowercase hex generation per attempt.

1. Before looking for a rival or dispatching, the worker proves its marker is
   the sole operation marker on the verified hold and replaces it with
   `$bifrost-dispatching-<generation>` under the exact state of that read. A
   proven refusal of the implicit patch permits installing the dispatching
   marker directly on a freshly verified, marker-free hold; a missing or
   undecodable implicit answer requires read-back evidence of the
   withdrawal. On `stateMismatch` the worker re-reads, up to three attempts.
2. Losing the marker to recovery leaves a committed cancellation and an
   unapplied replacement. An unanswered claim write authorizes dispatch only
   when a fresh read verifies the sole dispatching claim.
3. The replacement's `onSuccessUpdateEmail`, keyed by `#submit0`, removes the
   claim. A cleanup failure leaves the accepted replacement intact.

Only a proven-unapplied replacement, with no rival from the last attempt and
the dispatching claim still the sole marker, restores the Email to Drafts: an
exact-state patch adds `$draft` and strips the hold, digest and dispatching
marker. A lost guard needs a fresh claim check and rival query before retry.
A failed rival query, a rival found, an uncertain create or a terminal
`stateMismatch` leaves the hold. A user whose send was withdrawn and whose
replacement was refused expects to find it in Drafts when that is safe.

## Filed schedules

A filed schedule (`filed_send`) is one whose Email moved to Sent when the
submission was created. An Outlook user expects a withdrawn scheduled message
back in Drafts, and a message whose send time is moving to stay a scheduled
send the generic doors refuse. A filed Email has no hold keyword, and between
a reschedule's cancel and its replacement no pending row names it, so the
reschedule claims it before cancelling.

1. Under the exact Email state of the preflight read, the worker adds
   `$bifrost-rescheduling` (fixed, queryable) and
   `$bifrost-withdrawing-<generation>-<hint>-<unix seconds>`, `hint` being the
   first 16 hex digits of the SHA-256 of the original submission id (ids are
   case-sensitive and servers lowercase keywords). A moved state refuses the
   claim with nothing written and restarts from the preflight; a lost answer
   is read back.
2. The cancel has no `onSuccessUpdateEmail`.
3. After the confirmed cancel the worker swaps withdrawing for
   `$bifrost-dispatching-<generation>` under the exact state of a read showing
   only its own claim. Losing that swap ends the reschedule with the committed
   cancel and no replacement.
4. The replacement's `onSuccessUpdateEmail` strips the dispatching marker and
   the fixed keyword; when an acknowledged create's implicit answer does not
   confirm that, the worker releases the claim itself under exact state.

Who may end a claim follows one rule: its own worker, someone whose
exact-state write the worker must lose before it can send another
queue-changing request, or anyone once that request's outcome is settled.

- A worker whose cancel was proven not applied releases its withdrawing claim
  only while a fresh read shows the original pending or final; otherwise the
  claim stays for the cancel door or recovery.
- A worker releases its dispatching claim when no attempt of its generation
  can have been applied, and on the same evidence that restores a held Email
  returns the Email to Drafts. An unknown dispatch keeps the Email fenced,
  because the provider may have purged an applied submission.

The restore is a fresh read and a separate exact-state `Email/set`, never a
patch riding the cancel, because the move is right only while the Email is
where its submission filed it. It applies only to a member of the Sent-role
mailbox without `$draft` or a hold keyword, with no marker but the caller's
own, when a fresh pending-or-final query finds no submission naming it. It
writes `mailboxIds/<sent>` null, `mailboxIds/<drafts>` true, `keywords/$draft`
true and the caller's markers null as dotted paths. Placement is a heuristic,
not provenance: a client resubmitting an old Sent message whose first
submission was purged gets it back as a draft, and schedules other clients
filed have no provenance. An Email outside Sent keeps its placement, and the
caller's settled markers are still released.

A filed cancel first installs a distinct marker in the same fixed-keyword
sweep, replacing a withdrawing reschedule claim only when it names the same
submission, which prevents the reschedule worker from taking that claim into
dispatch. Once the withdrawal is confirmed, one exact-state Email write
restores Drafts and clears the marker. A cancel can still stop a send when the
Email or its claim cannot be read or written; the receipt reports the
withdrawal and its separate draft outcome.

### Abandoning a claim

An Outlook user needs control of a message even when its provider no longer
has the evidence automatic recovery needs. `abandon_scheduled_send_claim`
takes the account-qualified Email id and releases the exact filed claim under
the read's Email state. The caller offers it after the user accepts that the
message may already have been delivered or may still go out. It writes only
the claim keywords. A pending submission still protects the Email through the
generic submission check, a released pre-withdrawal claim no longer blocks a
fresh reschedule, and releasing a cancel claim gives up the outstanding draft
restoration.

## Listing scheduled sends

`scheduled_sends_list` (`pim/scheduled.rs`) walks every session account with
Submission, by the handle doors' owner rule. The door is unflagged (no
`PimMethodSupport` field), and `SyncEngine::scheduled_sends_list` forwards it.

- Per owner, an `EmailSubmission/query` for `undoStatus: pending` pages under
  one pinned `queryState` until `total` or an empty page. A moved state is
  `ConcurrencyConflict`; a page served from another position, an empty page
  short of `total`, or a repeated id fails that owner's walk.
- `EmailSubmission/get` follows in `maxObjectsInGet` chunks. A row read back
  `final`, `canceled` or `notFound` left the queue between the calls and is
  not listed; a row with no readable status stays.
- `pending` is RFC 8621's "may be possible to cancel", so an immediate send
  still being handed off can be listed and its cancel refused; `send_at`
  tells it apart.
- Each item has the owner-qualified handle, the `emailId` the submission
  reports (owner-qualified, possibly naming an Email since destroyed) and
  `sendAt` in whole seconds.
- An owner whose queue cannot be read is a `skipped_scopes` entry scoped
  `ErrorScope::Owner`, so an unreachable delegate never hides the user's own
  queue nor reads as empty. Only a call where no owner could be read is
  `Err`, and a session with no Submission account refuses
  `Unsupported(SubmissionUnavailable)`.

### Recovery sweep

Each readable owner is then swept best effort; sweep failures never reach the
listing. Each call visits one window of 64 held Emails and keeps an in-memory
position per owner, advancing over unresolved rows and wrapping at the end;
concurrent changes can shift rows across a window.

| Hold state | Sweep action |
|---|---|
| Verified hold, exactly one withdrawal marker older than one hour (client clock) | Restored as a draft if a pending-or-final query finds no submission naming it, stripping the marker under the read's exact state |
| Marker-free verified hold without `$draft`, a final submission and no pending one | Destroyed under the exact Email state (final read first) |
| Dispatching marker, ambiguous markers | Left held |
| Unmarked canceled-only or unsubmitted hold | Left in Drafts |
| Sent Email whose final submission was purged first, or still pending | Left |
| Filed cancel claim with a matching canceled submission on a complete query page | Completes the restore |
| Filed claim with a matching final submission | Claim released |
| Filed claim with pending, missing or ambiguous evidence | Left |

The one-hour lease gives the reschedule worker time to finish; ordinary
withdrawing reschedule claims keep it before automatic recovery. A provider
can purge evidence of a dispatched submission, so the sweep cannot assume
absence in the cases it leaves. A non-bifrost client submitting between the
last submission read and the guarded Email write is outside the fence, since
JMAP has no guard spanning both types. Automatic recovery depends on the
server retaining the canceled submission until it can be observed. The
`SendRequest::scheduled` contract in bifrost-types states this for JMAP.

## Reserved keywords

The `$bifrost-` keyword namespace is reserved. A caller flag write naming it
(`update_flags` in any `FlagOp` shape, versioned or not, and `set_keyword`,
matched case-insensitively) is refused `Unsupported` with
`UnsupportedReason::FlagOperation` before any request. The public flag views
(hydrated `Message::flags`, flags-only hydration, the inventory flags hash)
leave the namespace out, so a client that reads flags, edits one and writes
the set back never trips the refusal, and a marker never shows as a user flag
change.
