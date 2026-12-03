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

## BUG-048 - IMAP sync lanes cycle on a `UIDNOTSTICKY` folder

**Reported by:** imap-account; reopened by the wave 1 review.

Inventory and changes on a `UIDNOTSTICKY` folder mint cursors the next SELECT
voids, so each poll publishes `Terminated(CursorInvalid)` and re-inventories.
Worse than noise: the restart never retires the old generation's ids, and
hydration and mutation of any id fail against their own fresh SELECT, so on a
server that rotates UIDVALIDITY per selection the folder's mail is listed but
unreadable. Refusing the folder is ruled out (removes a capability).
Recognition, stickiness observation and a guard against redeeming an id on a
reselection that reuses the UIDVALIDITY value and reports UIDNOTSTICKY are
fixed. The rest is a chain
in `notes/imap-uidnotsticky.md`: general engine generation retirement, then a
retained-selection owner with client-minted generations, then routing every
lane through it. The note records why recurring inventory alone, a
generation roll in changes, a Message-ID identity bridge and session pinning
were rejected.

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

## BUG-218 - Google custom contact labels are written to an output-only field

**Reported by:** the Google `sourcePrimary` work (lateral).

The Google create and update encoders (`crates/google/src/account/contacts.rs`)
write a custom email, phone or address label as `type: "custom"` with the label
in `formattedType`. People documents `formattedType` as output only, so the
submitted label can be dropped while the write reports success. Which
writable field carries a custom label needs checking against the People
documentation; unverified against a live account.

## BUG-219 - CardDAV patching one photo representation erases the other

**Reported by:** the CardDAV field-violation work (lateral).

The CardDAV patch writer (`crates/carddav/src/vcard.rs`) replaces every `PHOTO`
line when either `ContactPatch::photo` or `ContactPatch::photo_url` is patched.
A card carrying both an inline photo and a URI photo loses the untouched one
when the caller updates or clears only the other.

## BUG-220 - CardDAV organization reader can attach a standalone title to the wrong organization

**Reported by:** the CardDAV field-violation work (lateral).

The vCard organization reader (`crates/carddav/src/vcard.rs`) can attach a
standalone title to the preceding named organization, overwriting that
organization's own title in the read projection; a read-modify-write then
persists the merge. Not reproduced by a test yet.

## BUG-221 - JMAP draft create and update ignore `DraftPatch::identity`

**Reported by:** the JMAP scheduled `draft_send` work (lateral).

The JMAP draft writers (`crates/jmap/src/sync/pim/`) do not apply
`DraftPatch::identity`. A caller that saves a draft choosing only a sending
identity (no explicit `from`) gets a draft with no usable `From`, which
scheduled `draft_send` now refuses because it resolves the identity from the
draft's own `From`. Applying the identity's address as `From` on save would
close it.

## BUG-222 - IMAP account-wide search reads a stale folder registry

**Reported by:** the IMAP stale-registry-reader work (lateral).

Container doors, scope discovery and Sent / Drafts / Trash resolution now
re-LIST first when a committed hierarchy write left `FolderRegistry` stale.
Account-wide search (`crates/imap/src/account/`) still reads the registry
directly, so after a failed post-write refresh it can search the pre-edit
folder set, including a renamed folder's old name, or miss a new folder.

## BUG-223 - Renaming a shared IMAP parent can leave cached descendants under old paths

**Reported by:** the IMAP shared-row refresh work (lateral).

A shared-folder edit now re-LISTs the exact shared names it touched
(`crates/imap/src/account/containers.rs`, `refresh_folders`). Renaming a shared
parent moves its descendants too, and when the server omits that namespace from
the personal LIST, their cached rows keep the old paths until reopen.

## BUG-224 - An IMAP NOTIFY partial registration reads as full coverage

**Reported by:** the IMAP NOTIFY refusal attribution work (lateral).

RFC 5465 lets a server answer `NOTIFY SET` with a tagged OK while reporting
`\NoAccess` LIST rows for mailboxes it will not watch. The push path
(`crates/imap/src/account/push.rs`, `register_notify`) attributes `\NoAccess`
rows only on a tagged refusal; on OK it treats the registration as covering
every watched folder, so those folders get no push and no warning.

