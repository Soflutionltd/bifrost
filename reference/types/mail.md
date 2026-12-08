# Pages, containers, messages and sending

This page covers the consumer-facing read and send vocabulary: paged search
results and their degradation lanes, container provenance, hydrated messages
and blobs, send and cancel receipts, and draft edits. Calendar types are in
[calendar.md](calendar.md); write results are in [mutation.md](mutation.md).

## Paginated results

`PageCursor` (`page.rs`) is the opaque continuation type for
`Page::next_cursor`, every page-taking `Account` method, and the search,
contact and calendar request shapes. It is distinct from bytes, change
cursors and inventory progress. Consumers pass it back to the same surface;
`as_bytes`, `into_bytes` and `from_bytes` support storage, and transparent
serde keeps the byte-array representation. Debug output reports only its
length. Restoring bytes does not validate them: the owning provider does
that when resuming. Cursor refusals through
`AccountError::invalid_page_cursor` tell callers to restart the page walk
without clearing durable account state.

Each provider versions its own payload and decides what a cursor is bound
to; a local binding mismatch returns `invalid_page_cursor` before any I/O.
The provider references give the full binding; the identity part is:

| Provider | Cursor binding |
|---|---|
| CalDAV, CardDAV | walk digest bound to the absolute `current-user-principal` URL resolved at account open |
| Graph | version 2 envelope `owner`: API base, authenticated user, factory mailbox route and its resolved mailbox; public-folder cursors also bind to the minting handle through a per-handle nonce |
| JMAP | mail search, contact and calendar cursors bind to the native `accountId` queried, primary account included |
| IMAP | folder, UIDVALIDITY and UID, with no account identity; folders with non-sticky UIDs also bind the generation of the retained selection (`reference/imap/search.md`) |
| Google (`google-page-3`) | operation, page token, the minting account owner and the walk criteria (`reference/google/account.md`) |

A changed live UIDVALIDITY under an IMAP cursor is not a binding mismatch;
the IMAP reference states its recovery.

### Zero-limit search

A zero `limit` on any search surface (mail thread and message search,
contact search, directory search and event search, public folders included)
means "stop here without searching", on every provider. The call ends the
walk with the empty terminal page (no items, no cursor, no
`estimated_total`, empty failure lanes) after every local check has run
and before any request. Local checks are capability gates, cursor decoding
and its binding to the walk, filter compilation and routing snapshots.

Live state is not consulted (an IMAP folder's UIDVALIDITY, a JMAP
`queryState`), so a zero-limit page makes no claim that its cursor would
still resume. A caller asking for no results gets none: flooring to one
would serve a row it declined, and refusing would turn a harmless request
into a client bug. Google directory search accepts a zero-limit cursor for
the same query and any valid wire page size for that query.

Range reads are not search surfaces: Google Calendar range reads refuse a
zero limit as `Request(Malformed)`, since an empty final range page is
coverage evidence.

### Page envelopes

`Page<T>` (`page.rs`) is the envelope `search_messages` and the other paged
list surfaces return, and the core of `search`'s `ThreadSearchPage`. It has
`items`, an opaque protocol-owned `next_cursor`, an optional
`estimated_total`, two degradation lanes with distinct namespaces, and a
truncation flag:

- **`failed_ids`**: resources (item-namespace native ids) the provider
  fetched but could not materialize.
- **`skipped_scopes`**: scopes a multi-scope walk quarantined instead of
  visiting. Each `SkippedScope` has a mandatory `ErrorScope` (which scope
  went unsearched) and the classified `AccountError` that caused the skip
  (for Graph, a shared mailbox whose delegate access was revoked: terminal
  `NoPermission`). A skip is advisory, since the walk continued and `items`
  stay valid, but absence of results from a skipped scope is not evidence of
  absence.
- **`truncated`**: false at every constructor; true when a provider result
  limit cut this page's results short with no continuation for the cut part,
  so a terminal page is not necessarily exhaustive. It can coexist with
  `next_cursor` (Graph search sets it on the page where one mailbox reached
  the `$search` ceiling while the walk continues), so a consumer ORs it
  across a walk's pages; a later page cannot recover what an earlier one
  capped. It is independent of both degradation lanes
  (`reference/error-model.md`, "Page completeness").

`Page` and `SkippedScope` are deliberately not `#[non_exhaustive]`: protocol
impls construct them directly, and a new lane must break every constructor
so each one answers the new question instead of silently defaulting it.

`ThreadSearchPage` (`page.rs`) is what `Account::search` returns: `page`, a
`Page<ThreadId>`, plus `unplaced`, a list of
`UnplacedHit { id: ObjectId, error: AccountError }` for confirmed matches the
provider could not place in a thread (a JMAP email without `threadId`, a
Graph message without a usable `conversationId`). `id` is owner-qualified
exactly as `search_messages` returns it, `error` is a
`Protocol(ContractViolation)` scoped to that message, and entries are
deduplicated by message id in walk order.

An unplaced hit is a known match a UI can show as a lone message. It is not
a `skipped_scopes` entry (a skip means results there are unknown) and not a
`failed_ids` entry (that lane is in the thread namespace). Failing the page
instead would withhold its good threads and continuation, letting a server
that keeps returning the hit block the rest of the walk. A page whose every
hit is unplaced is a success with empty `items` and whatever continuation
the walk earned. It is a separate envelope rather than a `Page` lane because
the question arises on no other paged surface; IMAP and Google always place
every hit (`ThreadSearchPage::placed`). `ThreadSearchPage` and
`UnplacedHit` are not `#[non_exhaustive]`, for the same reason as `Page`.

`SkippedScope` is the shared degradation vocabulary, not a search-only one.
Two sibling envelopes reuse it under the same not-`#[non_exhaustive]` rule:
`OpenedAccount` (`account.rs`, see
[account.md](account.md#async-object-safe-surface)) and `ContainerList`
(`container.rs`), the `containers_list` envelope pairing the materialized
containers with the namespaces a multi-namespace enumeration skipped. In all
three the skip is advisory and the returned data stays valid, and the
classified error lets a consumer tell a transient outage (a retry or reopen
heals it) from a revoked grant.

## Provenance and container vocabulary

Identifiers are typed newtypes. `Container`, `Label` and related values keep
provider-native provenance, which convenience dispatch reads (see
[account.md](account.md#conveniences-and-provider-hooks)).

`Container::native_id()` borrows the native string from its private
provenance, so there is no independently mutable duplicate. `provenance()`
reads the metadata, and `with_provenance` replaces it together with the
native id. The public `kind` is a presentation classification, independent
of `provenance().kind`, which records the wire classification, so a consumer
can present a native label as a folder without changing its protocol
identity. `Container::new` keeps its arguments and every metadata builder.

`ContainerRights::may_share` reports authority to change folder sharing.
JMAP projects `mayShare`, IMAP projects ACL administration, and EWS
EffectiveRights leaves it unknown.

## Hydration and blobs

`Projection` controls bulk `get_stream` hydration; typed
`HydrationProjection` drives single-message hydration. They stay distinct:
the bulk result can be flags, inventory metadata or MIME bytes, while every
typed projection returns a parsed `Message`. Combining them would admit
flags-only and metadata requests with no parsed-message result, or require a
second selector to recover the distinction. The object-safe stream chooses
its projection at runtime, and flag and move read-back still check
`HydratedObjectKind` before treating a result as state evidence; a
mismatched kind leaves that state unresolved.

`Message::memberships` uses `Vec<MembershipScope>`, exactly as inventory
does:

- Gmail labels stay `Label`.
- Primary JMAP mailboxes stay `Mailbox`.
- IMAP and Graph folders stay `Folder`.
- Foreign JMAP mailboxes use qualified `Folder` memberships plus `Owner`,
  and shared IMAP messages keep their discovered `Owner` annotation.

Parsed reads and thread hydration keep these identities, so opening a
message cannot move it into a different mailbox view or conflate a shared
folder with a personal one. Consumers use `MembershipScope::same_container`
to compare placement with typed destinations instead of inferring a provider
from an untyped container string.

`HydratedObject`, `Message` and `ThreadHydration` keep parsed content
separate from inventory and change signals. `HydratedObject::blobs` is the
engine-side `BlobHandle` shape. User-facing `Message::attachments` uses
`MessageAttachment`, whose source is one of:

- **`AttachmentSource::Blob`**: an on-demand provider handle.
- **`AttachmentSource::Inline`**: decoded RFC 5322 content already in a
  hydration response.
- **`AttachmentSource::None`**: metadata from a provider with no redeemable
  attachment handle.

`Message::incomplete` marks a parser-limited body or attachment, so
consumers do not present a prefix as a complete message.

Three unrelated attachment families share the name:

- **`compose::AttachmentHandle` and `compose::AttachmentInline`**: outbound,
  what a caller hands the serializer to send.
- **`hydration::MessageAttachment` and `AttachmentSource::Inline`**:
  inbound, what a hydrated `Message` gives a consumer.
- **`bifrost_mime::DecodedAttachment`**: the MIME selector's intermediate
  representation (`reference/mime.md`), which consumers can project into
  `MessageAttachment`. It knows nothing about blobs.

`AttachmentInline` and `AttachmentSource::Inline` are not related.

### Removable draft parts

`Message::draft_parts` lists removable stored occurrences separately from
`Message::attachments`. Each `DraftPart` describes an attachment or a named
inline resource and includes its opaque `AttachmentPart` reference. An empty
list means hydration established no removable occurrence. Only JMAP fills
the list, when full hydration identifies removable parts of an editable
draft.

Pass the reference back to the account that issued it. On JMAP it binds the
qualified Email id and `partId` to a witness of the blob id and ordered
header fields, and the editor compares the witness exactly. Hydrate the
replacement draft to get fresh references after a save replaces it. See
[JMAP's part selection and edit rules](../jmap/send.md#attachment-and-inline-part-rules).

### Blobs and MIME

Blob methods return byte streams. `open_blob_range` is usable only when
advertised by `blob_range`; `open_raw_rfc822` returns verbatim
server-assembled message bytes.

Address-list parsing, header decoding, the MIME parser and the outbound
renderer live in `bifrost-mime` (`reference/mime.md`), which depends on this
crate. `compose::Address` stays here as contract vocabulary; the parsers
that produce it are `bifrost_mime::parse_address_list` and
`parse_address_list_checked`.

`CloudUploadMeta` has name, declared MIME type and share scope. Upload
length comes from the payload bytes, so consumers cannot supply a
conflicting size. Attachment media-type strings keep the declared wire
value. `bifrost_mime::parse_content_type` is tolerant and substitutes
`text/plain` on malformed input, so it cannot validate outbound declarations
or replace raw inbound evidence without losing information; the attachment
fields therefore keep their strings.

## Submission validation and reverse paths

`Account::draft_send` takes an optional origination instant after its
schedule: the time the user pressed Send, independent of deferred delivery.
IMAP, Gmail and JMAP refuse an instant outside RFC 5322's range as
`Request(Malformed)`, with an `InvalidArgument` cause naming
`origination_date`, before any wire contact. No provider refuses a
draft send over a valid instant, because an outbox replay of a queued draft
must not become permanently unsendable over metadata. The providers treat a
valid instant as follows:

| Provider | Origination instant |
|---|---|
| IMAP, Gmail | finalizes the Date of an unsigned draft |
| Graph | ignored: Exchange owns the date for draft submissions |
| JMAP | for an unsigned draft, sends a restamped staging Email in the draft's place and attempts to retire the draft once the send is accepted, reporting a failed retirement in `SendReceipt::draft_discard`, because an existing Email's Date is immutable ([JMAP staged send](../jmap/send.md#staged-send-for-an-origination-instant)) |
| DAV-only accounts | `draft_send` is refused outright |

### Send receipts

Across providers, unknown submission acceptance returns `Err`, because an
enterprise Outlook user needs an actionable error when acceptance is
unknown, and a `SendReceipt` would signal success.

Acknowledged acceptance is a receipt, even when the provider named nothing
the receipt could address: Gmail mints a local `CorrelationToken`, and JMAP
correlates an acknowledged submission whose Email went unnamed by the
`jmap-submission:` EmailSubmission id, or a minted `jmap-local:` token.

`SendReceipt::staging` names the submitted message's Email (a message id,
never a `DraftHandle`) when a post-submission step meant to file it in Sent
or remove it was refused or not confirmed, with the step (`StagingAction`)
and how it ended (`StagingOutcome`). Only JMAP sets it, from the implicit
`Email/set` that follows its submission, including for a scheduled send,
whose receipt id is the schedule handle. `email` is `None` when the server
acknowledged the send without naming its Email: the warning still tells the
user a working copy may remain in Drafts, with no target to clean up by id.

Gmail and Graph file a Sent copy even when `SendRequest::save_to_sent` is
`Some(false)`, a provider limit of the send paths used here. The send
proceeds and the receipt reports `SentCopy::ProviderManaged`, which keeps
the user's ability to send and avoids a post-send delete that could race
server-side filing.

### Recipients

`SendRequest::validate_recipients` and `compose::validate_send_recipients`
own the requirement for at least one To, Cc or Bcc recipient. Draft patches
are partial updates, so validate the resolved draft rather than a patch
alone. The MIME send renderer, Google send renderer, JMAP send boundary and
shared header submission resolver apply this rule before submitting.
Recipient validation takes the calling `Protocol` and stamps it on
empty-send refusals; provider-neutral MIME rendering and header resolution
pass `Unknown`, and account boundaries stamp their protocol when
propagating renderer failures. The header resolver
(`HeaderMap::submission_envelope`) and Message-ID minting live in
`bifrost-mime`; see `reference/mime.md`.

### Cancel receipts

A cancel receipt separates confirmed queue withdrawal from draft placement.
`CancelSendReceipt::Withdrawn` has a `DraftRestoration`, so an Outlook user
can see that a send stopped while the return to Drafts is still
unconfirmed. `WithdrawalUnconfirmed` records an acknowledged provider
operation that did not prove withdrawal. The optional
`abandon_scheduled_send_claim` method lets the user release a provider's
unresolved message claim after accepting that a pending or in-flight send
could still take effect.

## Draft edits

`Account::draft_update(draft: DraftHandle, edit: DraftEdit)` applies an edit
and returns an `AccountFuture<Result<DraftUpdated, AccountError>>`.
`DraftEdit` combines a partial `DraftPatch` with `remove_parts`, a list of
[stored references from hydration](#removable-draft-parts).
`From<DraftPatch>` creates an edit with an empty removal list.
`Account::draft_create` takes `DraftPatch`, so a create cannot request
removal of stored parts.

Gmail and Graph refuse a non-empty removal list with
`Unsupported(RequestShape)` before writing, because an Outlook user who
removes an inline image expects the saved draft to omit it. See
[JMAP's draft edit rules](../jmap/send.md#attachment-and-inline-part-rules).

`DraftUpdated::written_message_id` records the bare Message-ID used to write
a replacement draft; in-place edits leave it unset. When a provider
acknowledges the replacement without identifying it, use the Message-ID to
look for a candidate. A search hit alone gives no authority to remove the
original draft. See
[JMAP's replacement rules](../jmap/send.md#retire-the-original).
