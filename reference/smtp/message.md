# SMTP message builder and DKIM

This page covers the `message` module of `bifrost-smtp`: the builder, header
encoding and its failure contract, address fields, multipart structure, the
delivery gate, body encoding, header edits after build, generated
Message-IDs and DKIM signing. The shared writer, media-type grammar and
entity walk the builder uses are in [mime.md](../mime.md).

## Builder surface

`Message::builder()` returns a builder for typed headers (From, To, Cc, Bcc,
Reply-To, Subject, Date, Message-Id, In-Reply-To, References, MIME-Version,
Content-Type and more). Other entry points:

- `reply_to_many(...)` for an RFC 5322 address-list `Reply-To`
- list-management headers `List-ID`, `List-Help`, `List-Unsubscribe`,
  `List-Unsubscribe-Post` (fixed `List-Unsubscribe=One-Click`, RFC 8058),
  `List-Subscribe`, `List-Post`, `List-Owner`, `List-Archive`
- `text_plain_flowed()` and `text_plain_flowed_delsp()` (RFC 3676)
- `MultiPart::multiparts(...)` and `.singleparts(...)`

`MultiPart` kinds are `Mixed`, `Alternative`, `Related`, `Signed`,
`Encrypted` and `Report { report_type }`; `Mixed` is the default for
`MultiPart::builder().build()`.

## Header encoding and its failure contract

Every header is written by the shared `bifrost-mime` writer (`write_header`,
see [mime.md "Renderer"](../mime.md#renderer)), so the builder and the
`SendRequest` renderer apply one policy: prefer 78-octet lines, never exceed
998, use RFC 2047 where it is legal, and refuse an indivisible structured
token that cannot fit rather than write it long.

`Header::display` describes; it does not encode. A `HeaderValue` is a name,
the raw value typed getters parse back, and a declared grammar:
`HeaderValue::new` for the caller's own spelling, `unstructured`,
`message_ids`, `structured`, `mailboxes`, `parameterized` or
`dangerous_new_pre_encoded`. Encoding happens once, when a value enters a
`Headers`: `Headers::set` and `Headers::insert_raw` return `Result` and
encode before replacing anything, so a refused value leaves the old entry.
A `Headers` therefore holds only validated bytes, and `Display`,
`formatted()` and the DKIM signer read exactly those bytes.

A refusal surfaces in one of three places:

- **`MessageBuilder` setters** keep chaining and latch the first refusal;
  the build step (`body`, `singlepart`, `multipart`) reports it as
  `InvalidInput` first, and it never reaches a `Message`.
- **`SinglePartBuilder::header` / `content_type`,
  `MultiPartBuilder::header` and `Attachment::body`** return `Result`,
  since the part builders end in infallible steps.
- **Headers the crate builds** from constants or validated input (transfer
  encoding, MIME-Version, kind-derived Content-Type, a boundary re-roll) go
  through an internal path that cannot fail. Kind parameters
  (`report_type`, `protocol`, `micalg`) are bounded at 900 octets by the
  validators that panic in the infallible constructors.

### Grammar per header

Each typed header has one grammar:

| Headers | Grammar |
|---|---|
| Subject, Comments | Unstructured |
| From, Sender, To, Cc, Bcc, Reply-To | Address list |
| Message-ID, In-Reply-To, References, Content-ID | Message ids |
| Content-Type, Content-Location, List-* URLs, Content-Transfer-Encoding, MIME-Version, minted Date | Structured ASCII, never encoded |
| Content-Disposition | Parameterized (RFC 2231 for long or non-ASCII file names) |
| Keywords | Phrase list |
| List-ID | Display phrase plus ASCII angle-bracketed dot-atom identifier |
| User-Agent | Caller spelling |

Content-Type is structured rather than parameterized because the shared
parameter rule turns a long ASCII value into RFC 2231 continuations, and a
70-octet `boundary*0*=` breaks many MIME parsers.

The caller-spelling rule (`HeaderValue::new`): legal wire text (printable
ASCII and WSP, CRLF only as a fold before WSP, every line within 998
octets) is emitted byte for byte, with no trim and no inserted fold, which
is how a caller's `Date` stays exact. Otherwise words holding non-ASCII or
control octets become encoded words and the value folds at 78. An ASCII word
is never encoded, because the grammar is unknown, so one past 998 octets is
refused.

Keywords and List-ID use the shared phrase writer: quoted strings and
quoted-pairs become display text before RFC 2047 encoding, and commas split
Keywords only outside quotes and nested comments. ASCII comments stay
comments; control or non-ASCII octets in comments are refused. Empty list
items, unfinished syntax and invalid List-ID identifiers fail at insertion,
and typed getters keep the original input. Long phrase words encode; an
overlong identifier fails instead of being encoded as display text.

`dangerous_new_pre_encoded` validates framing only. That its raw and encoded
values mean the same thing is the caller's responsibility, except on an
address field.

Display names are emitted as RFC 5322 phrase text when atom-shaped, quoted
and escaped when ASCII but not atom-shaped, and as RFC 2047 encoded words
when long, non-ASCII or holding control octets.

A minted `Date` (`date`, `date_now`, the automatic one) comes from the
shared `format_rfc5322_date`: UTC, whole seconds, `+0000`, unpadded day.
`Date::new` returns `Result` and refuses a year outside `1900..=9999`.

### Content-Type

`ContentType` holds a `bifrost_mime::media_type::MediaType`, the one
outbound Content-Type grammar (see [mime.md "Outbound media
types"](../mime.md#outbound-media-types)). Every way in (`ContentType::parse`,
`FromStr`, serde, the typed getter over a raw field) reads that grammar:

- **Accepted**: comments, folding (an HTAB inside a quoted value stays an
  HTAB), quoted-pairs and empty quoted strings.
- **Refused**: an empty type or subtype, a trailing `;`, a parameter
  without a value, a duplicate parameter name, and an RFC 2231 family that
  could resolve two ways.

A `ContentType` is written in canonical spelling: lowercase type, subtype,
names and `charset` value, a value as a token when it is one and a quoted
string otherwise, each parameter its own folding unit. A raw field inserted
through `Headers::insert_raw` keeps the caller's spelling until a builder or
`Message` gate re-sets it from the parsed value, which every body builder
and the multipart validator do, so the sent entry is the value every check
read. A single parameter too long to share a 998-octet line with its `;` is
refused where the header is set rather than given a second folding rule.

Content-Transfer-Encoding tokens parse case-insensitively (RFC 2045 section
6.1) with folding whitespace around them, so `BASE64` is a base64 request.
Both body builders refuse a Content-Type or Content-Transfer-Encoding that
is present but does not parse, an extension token such as `x-uuencode`
included, instead of treating it as absent and overwriting it, and re-set a
present Content-Type from its parsed value.

### Repeated fields

`Headers` cannot represent repeated header fields. `insert_raw` overwrites
by name, so a second `Received`, `Comments` or other repeated trace header
replaces the first. That suits building fresh mail for submission, but a
caller routing an existing message through `Message` loses repeated fields:
keep such headers outside `Headers`, or submit the original bytes with
`send_raw`.

## Address fields

Address fields (From, Sender, Reply-To, To, Cc and Bcc) have one more
insertion rule, whatever constructor built the value: the emitted field must
read as the same address list as `raw_value`. Typed getters, the originator
rule and the edit freeze read `raw_value`; recipients and the header-derived
envelope read the emitted field. A sender expects the message to go exactly
where the app says, so a value whose encoding would change the list is
refused at insertion. The check runs in this order:

1. Byte-identical values (wire-legal raw text, a group included) pass as
   written.
2. Otherwise both spellings are unfolded and parsed with `bifrost-mime`'s
   checked grammar, and their addr-spec lists must match. A pair that does
   not parse on both sides is refused.

A raw value that needs encoding and parses as a strict mailbox list is
written by the address writer rather than word by word, because a word-wise
encoded word can swallow a comma or angle bracket
(`Jäne<alice@example.com>, <bob@example.com>` would otherwise reach only
Bob). A raw group whose label encodes without touching its punctuation
(`Équipe : alice@example.com;`) keeps the word encoder; one that cannot
(`Équipe:alice@example.com;`) is refused.

`MessageBuilder::to`, `cc` and their siblings append to an existing field.
Typed address headers expose group members as mailboxes and keep the field
spelling for groups, comments and folded values when writing the header
back; appending keeps that spelling and adds the new mailboxes. An
unreadable field fails the build, so adding an address cannot drop
recipients.

Typed reads, originator validation, the edit freeze and envelope derivation
use the checked MIME address grammar and validate the resulting SMTP
addresses. Standalone `Mailbox` and `Mailboxes` `FromStr` still use the
strict grammar (see [mime.md "Address parsing"](../mime.md#address-parsing)).

### Envelope derivation

Header-derived `Envelope::try_from` delegates reverse-path selection and
checked recipient extraction to `bifrost_mime::HeaderMap::submission_envelope`
(see [mime.md "Submission envelope"](../mime.md#submission-envelope)). A
single From takes precedence over Sender, so a shared mailbox receives its
own bounces when a delegate sends on its behalf; multiple authors require a
single Sender, and missing From and Sender keep the null reverse path.
Unsupported addresses fail conversion rather than silently losing
recipients.

## Multipart structure

A multipart `Content-Type` gets its `boundary` when it enters a multipart
builder, which adds one to a boundary-less multipart type and refuses a
non-multipart type. Default boundaries use OS randomness. A caller-supplied
boundary is regenerated if it appears at a MIME delimiter position in an
added part, using `bifrost_mime::entity::contains_delimiter`.

`try_boundary`, `try_encrypted` and `try_signed` are the fallible
validation entry points. The infallible `boundary`, `MultiPart::encrypted`
and `MultiPart::signed` panic on values that would break out of the MIME
parameter.

Every boundary edit (insertion, `try_boundary`, the collision re-roll) is
structural on the parsed media type. The builder owns the whole `boundary`
family: the plain parameter and every RFC 2231 `boundary*` form a reader
would prefer are removed, and one plain `boundary` is put first. No other
parameter and no subtype changes, vendor parameters included: rebuilding
from `MultiPartKind` would keep or lose a caller's parameter depending on
whether the body forced a re-roll. Because the boundary is first and each
parameter is its own folding unit, a re-roll replaces one unit of at most 84
octets with another, which keeps the re-roll infallible. Quoted-pairs are
read by the grammar, so an escaped quote can neither hide nor expose a
parameter.

Multipart headers change only through `MultiPartBuilder::header` and
`MultiPart::edit_headers`, a transaction that runs the caller's closure on a
copy and commits only if the result still describes a multipart; there is no
`headers_mut`. One validator serves both:

- Content-Type must parse, be `multipart/*` and have a legal RFC 2046
  boundary: a missing one is added, one a child contains is re-rolled, an
  illegal one refused. The entry is then re-set from the parsed value, so
  the emitted bytes are what `boundary()` reads; duplicate boundary
  parameters are refused by the grammar, since readers disagree on which
  wins.
- Content-Transfer-Encoding may only be 7bit, 8bit or binary.
- `edit_headers` refuses a removed Content-Type; a builder may lack one
  until `build` supplies multipart/mixed.

These are refused rather than repaired at format time because adding a
boundary can push an indivisible media-type token past the line limit, so
repair can only happen where refusal is reportable, and formatting stays
infallible. Falling back to multipart/mixed would lose the caller's subtype
and parameters.

The shared framing rule: a `SinglePart` typed `multipart/*`, and a raw
multipart body, must name exactly one plain legal boundary and no
`boundary*`.

## The delivery gate

`Message` is the delivery gate for structure the chained part API passes
through incomplete. `MessageBuilder::multipart` / `singlepart` check the
whole tree at any nesting depth, in this order.

**Structure.** The gate refuses a `multipart/report` (recognized by
subtype) without two or three children or without a token `report-type`.
It refuses a `multipart/digest` child that has no Content-Type and a
transfer encoding other than 7bit, 8bit or binary: RFC 2046 sections 5.1
and 5.1.5 make that child `message/rfc822`, but a child body is encoded
before it has a parent, so non-ASCII bytes chose base64 for the untyped
default, and only the gate sees the final tree. The error names the child
and the remedy, its real Content-Type.

**Transfer domains.** The gate checks domains bottom-up (RFC 2045 section
6.4). A part's declared encoding puts its body in the 7bit (7bit,
quoted-printable, base64), 8bit or binary domain, and every enclosing
multipart must declare at least the widest domain inside it; no declaration
means 7bit. A part's own header section is octets of its parent's body, and
the writer keeps internationalized addresses and message identifiers as raw
UTF-8 (RFC 6532), so a part with non-ASCII emitted headers counts as 8bit
to every ancestor. That widens what the parent must declare, never the
part's own Content-Transfer-Encoding, which describes its body only; the
root header section is classified by the wire scan. These rules settle a
mismatch:

- A multipart with no Content-Transfer-Encoding whose parts need 8bit or
  binary is given that declaration: the label is true, and a sender who
  attached an 8bit part expects the message to go.
- An explicit narrower declaration is refused with the remedy.
- Below a `multipart/signed` or `multipart/encrypted` nothing is added,
  because the signature covers the signed part's MIME headers; such a part
  is refused and the caller declares the encoding before signing. The
  signed multipart's own header block is outside the signature and is given
  its declaration like any other.

**Signed data.** The first part of a `multipart/signed`, headers included,
must be 7bit on the wire (RFC 3156 sections 3 and 5, RFC 8551 section
3.1.3). The gate formats that part before settling anything below it and
refuses an 8bit or binary declaration anywhere in it, raw UTF-8 header
octets, raw high octets under a 7bit label, NUL, bare CR or LF, or an
overlong line, naming the remedies (encode eligible bodies before signing,
keep raw UTF-8 header fields out of the signed part). A hop that downgrades
8bit rewrites signed bytes, and a user signing a message expects the
recipient to see it as signed; the composer can re-encode and sign again.
The signature part and `multipart/encrypted` children get only the ordinary
domain check.

**Opaque bodies.** A `SinglePart` body is opaque caller-encoded bytes: the
domain check reads its declared encoding and emitted headers, never the
body, which keeps pre-assembled S/MIME or report blobs sendable. A raw
message body, the forwarding door, stays verbatim. A pre-assembled multipart
body, raw or in a `SinglePart`, is not walked, so the digest default and
other part-level rules are the caller's for such bytes. Standalone
`MultiPart::formatted()` emits whatever was assembled and never panics; it
is assembly output and may gain a Content-Transfer-Encoding when it becomes
a message body, so bytes a caller commits to (a detached hash or signature)
need the encoding declared first.

### Root headers

For a MIME body the part owns the root Content-Type and
Content-Transfer-Encoding, written in the same header block as the message
headers, so a message-level copy is refused at build and by
`Message::edit_headers`. A raw `body` keeps them on the message.

Root MIME address fields (From, Sender, Reply-To, To, Cc and Bcc) move into
the message headers before originator validation, envelope derivation and
Bcc removal. A field set in both places fails locally, so an enterprise
sender sees one unambiguous address list per role. Header-derived routing
uses the original address fields, and nested part headers stay on their
parts.

Root Bcc follows the message's default removal and explicit `keep_bcc`
policy. The builder always removes `Resent-Bcc` from the message and root
MIME headers, and `Message::edit_headers` refuses to add it: a sender
expects resent blind recipients to stay private even after opting to keep
ordinary `Bcc`.

`singlepart` and `multipart` always declare `MIME-Version: 1.0`, which the
message owns: one on the root part is refused, as is an explicit version
other than 1.0 on any message, never silently overwritten. `MimeVersion`
parses exactly `DIGITS "." DIGITS`.

## Bodies

`SinglePartBuilder::body(String)` and `MessageBuilder::body(String)` infer
`Content-Type: text/plain; charset=utf-8` when no type is set. Both builders
share one body path (`IntoBody::into_body`) and delegate to the shared
chooser and encoder:

- **`String` input** is `Text` and always CRLF-normalizes bare LF.
- **`Vec<u8>` input** is `Bytes`. With no requested encoding the chooser
  picks a literal encoding only for bytes that already have CRLF line
  endings. Bytes it re-encodes as base64, and any requested base64 or
  `binary`, pass through untouched, so `0x0A` inside a binary attachment
  survives. Bytes it re-encodes as quoted-printable get this builder's
  canonicalization first, where a bare LF stays a line break.
- **A caller-set `7bit` or `8bit`** declares the payload line-oriented, so
  byte input is CRLF-normalized too. A byte body then never reaches the
  DATA writer's defensive bare-LF dot-stuffing and gains a literal extra dot
  on a CRLF-strict relay.
- **A pre-encoded `Body`** supplies its published encoding, overriding a
  requested CTE. The builders check that metadata against the media type
  and keep the payload bytes without inspecting them.

A literal `7bit` or `8bit` request is honoured when the normalized body is
legal under it (`bifrost_mime::entity::encoding_fits`: no line past 998
octets before its CRLF, no NUL, no bare CR, ASCII only for `7bit`). That is
a legality check, not the chooser's preference, which re-encodes lines from
76 octets. When the body is too long for a literal request and the media
type permits an encoded form, the builder re-encodes it as quoted-printable
or base64 and publishes the encoding it used: servers can mangle or bounce
an overlong line, and an enterprise user expects the message delivered
intact.

### Allowed encodings per media type

Both body builders enforce the declared media type's allowed encodings
before returning an entity. The table is
`bifrost_mime::entity::MediaTypeEncodings`, shared with the renderer's
attachment path and classified on the full subtype (a `+suffix` makes
another type). A disallowed explicit or pre-encoded CTE, or a payload that
cannot fit an allowed automatic encoding, is `InvalidInput`: an enterprise
send queue needs that failure before sending MIME a recipient cannot
decode.

| Media type | Allowed | Automatic choice |
|---|---|---|
| `multipart/*`, ordinary `message/*` (RFC 2045 section 6.4, RFC 2046 section 5.2) | 7bit, 8bit, binary | 7bit, then 8bit, by the 998-octet limit; binary only on request |
| `message/partial`, `message/external-body`, `message/delivery-status`, `message/disposition-notification` (RFC 2046 sections 5.2.2 and 5.2.3, RFC 3464 section 2, RFC 8098 section 3.1) | 7bit | 7bit |
| `message/global`, `message/global-headers` (RFC 6532 section 3.7, RFC 6533 section 6.3) | 7bit, 8bit, binary, base64, quoted-printable | Ordinary chooser |
| `message/global-delivery-status`, `message/global-disposition-notification` (RFC 6533 sections 6.4 and 6.5) | 8bit, quoted-printable, base64 | A 7bit-transport-safe encoding; base64 where the chooser yields 7bit |
| Other types | Any | Ordinary chooser |

The global reports use a 7bit-safe encoding because the builder has no
negotiated transport, and base64 where the chooser yields 7bit so the
report's bytes are preserved, since 7bit is not an allowed label for them. `Body::new_with_encoding` checks payload fit without a
media type and returns the buffer on failure.

`MessageBuilder::body` writes `MIME-Version: 1.0` whenever the headers have
a Content-Type or Content-Transfer-Encoding, and the body path always
publishes the latter, so every built raw body declares it. Without it a
reader may ignore the Content-Type (RFC 2045 section 4), and a user who sent
HTML expects it rendered as HTML, not shown as markup. Only a type-less 7bit
body whose `edit_headers` removes both MIME fields is plain RFC 5322 again
and may drop MIME-Version in the same edit.

### Serialization and termination

Parts serialize through the shared `bifrost_mime::entity` walk (see
[mime.md "Entity serialization"](../mime.md#entity-serialization)), so the
boundary scan, DKIM and delivery read the same bytes. Root termination
(`Message` with a MIME body, `SinglePart::formatted`,
`MultiPart::formatted`) is the shared `terminate_root`: one CRLF after the
root entity only when it does not already end in one, so a text body the
sender ended in CRLF arrives without an added blank line. These cases add
nothing:

- A single-part root whose Content-Transfer-Encoding is `binary`, because
  BDAT delivers it byte-exact and an added CRLF would corrupt the payload;
  DATA still supplies the missing CRLF in its terminator.
- A `Message` built with `MessageBuilder::body`.

## Header edits after build

`Message::edit_headers` is the only door to a built message's headers and
is transactional. It keeps three properties the build step enforces,
each re-set from its parsed value so the wire has what was checked.

**Originator rule.** One shared validator requires a present, parseable
From with at least one mailbox, a Sender that, when present, parses as
exactly one mailbox (an unparseable Sender is an error, never absent), and
a Sender for several From mailboxes. This holds with an explicit envelope
too: an envelope override changes routing, not header validity.

**Address freeze.** The envelope is never re-derived after build, since the
Bcc header is usually stripped by then and re-deriving would drop blind
recipients. When the envelope was derived from the headers (recorded at
build, not inferred), the addr-specs of From, Sender, To, Cc and Bcc are
frozen per header:

- Display names, folding and order may change.
- Adding, removing or moving an address between roles is refused; moving a
  Bcc address into To would disclose a blind recipient with an unchanged
  recipient set.
- Identity is the addr-spec as written, with no case folding or alias
  inference, and a header that does not parse is an error.
- Adding a Bcc after it was stripped is refused like any other change.

Mail reaches exactly the people the message shows, so a header that
silently disagrees with delivery may not arise after build, and readdressing
means rebuilding. With an explicit envelope the caller already separated
routing from headers, so address edits are allowed, subject to the Bcc
policy: without `keep_bcc()`, an edit that adds a Bcc field fails and leaves
the headers unchanged, because a sender expects blind recipients to stay
private even when routing is supplied separately.

**MIME metadata.** The same check as the build step keeps the metadata true
to the body. A raw `body` records the encoding its bytes were published
under, since opaque bytes cannot be re-read. An edit must leave:

- a Content-Transfer-Encoding that means that encoding (respelling is fine;
  absence counts as 7bit)
- a Content-Type that parses and permits it, with exactly one valid
  boundary on a `multipart/*` type
- `MIME-Version: 1.0` wherever the message relies on MIME: any Content-Type
  or Content-Transfer-Encoding left in the headers, or a MIME body

The Content-Type of a raw body is frozen whole after build, and an absent
one cannot be added. Media type and every parameter are compared in order:
type, names and the plain `charset` value case-insensitively, an RFC 2231
`charset*` value as written. A pure reorder of distinct parameters is
refused too, which costs only a rebuild. Every part of the Content-Type says
how the bytes are read (framing, `boundary` and its `boundary*` override,
`charset`, `format` / `delsp`, markup versus literal text, the implicit
US-ASCII charset of `text/*`), so none is editable: a recipient must never
be told to decode bytes as something they are not, and a sender who wants
the body read differently rebuilds.

A display-name edit after signing still invalidates a DKIM signature, as any
header edit does.

## Builder-generated Message-ID

`message_id(None)` requests generation at build time, after authors are
resolved. A single From supplies the domain even with Sender, and multiple
From authors use the required Sender; an explicit envelope does not select
the identity. This keeps shared-mailbox messages associated with the
mailbox an enterprise user selected. `message_id_domain` overrides the
generated domain without requesting generation.

For both the selected author and an override,
`bifrost_mime::message_id_domain` keeps ASCII dot-atoms as written, and uses
an internationalized domain's A-label spelling only if it is an ASCII
dot-atom that decodes to the exact input. The mailbox identity then sits in
a relay-safe identifier without accepting IDNA mappings that change its
spelling. A refusal is handled by source:

- **An override it refuses** fails as local `InvalidInput`, because an
  explicit domain is a caller instruction.
- **An inferred author domain it refuses** (an address literal, or an
  internationalized spelling that changes on conversion) falls back to
  `localhost`, as the shared generator does once its candidates run out.
  The builder has no account default, and a send should not fail over a
  correlation header.

An id the shared writer cannot fit on one line fails as `InvalidInput`. No
machine-hostname fallback is used. Explicit Message-ID headers win, and
omitting `message_id(None)` leaves generation to the relay.

## DKIM

DKIM signing is behind the optional `dkim` feature. Default
canonicalization is `relaxed/relaxed`. `DkimSigningKey` implements
`From<rsa::RsaPrivateKey>` and `From<ed25519_compact::KeyPair>`; `new` also
parses an RSA PKCS#1 PEM or a base64-encoded Ed25519 seed. RSA signing
passes `sha2::Sha256` to `rsa::pkcs1v15::Pkcs1v15Sign::new`, so
compatibility follows that API's digest traits rather than fixed crate
versions.

Canonicalization follows RFC 6376 for empty bodies and missing final CRLFs.
Relaxed body canonicalization treats end of body as a line end, so trailing
whitespace on an unterminated last line is stripped exactly as it is once
DATA supplies the CRLF. Relaxed headers are normalized iteratively. The
signer does not support the `l=` body-length tag, because it enables
content-append attacks.

The signer reads the final bytes, not the header model. It serializes the
message once, with any existing message-level `DKIM-Signature` removed
since the insert replaces it, selects the `h=` fields from the emitted
header block bottom-up (RFC 6376 section 5.4.2), which includes the root
MIME part's headers such as a multipart `Content-Type`, and hashes the
emitted body. Simple canonicalization hashes the emitted field spelling, not
the configured name.

The `DKIM-Signature` field is a fixed template, with tags folded at fixed
points and `b=` always opening its own line, plus the signature in 72-octet
folded chunks. An 8192-bit RSA signature fits, and stripping the `b=` value
yields exactly the hashed template; the field is inserted byte for byte.
`Message::sign` / `dkim_sign` return `Result` and refuse, without touching
the message:

- a `d=` that is not a multi-label DNS name
- an `s=` that is not DNS labels
- a lookup name past 253 octets
- a signed header name holding `;`
- an `h=` list without From

A test verifies a signature with an independent verifier over the delivered
bytes.
