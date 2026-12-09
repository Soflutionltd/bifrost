# Submission, drafts and Sent copies

This page covers how an IMAP account sends mail through its own SMTP
transport, saves and sends drafts, files Sent copies, and reports each step on
the `SendReceipt`. The SMTP side (envelope conversion, per-recipient lanes,
DSN) is in [smtp.md](../smtp.md) and its pages; the MIME renderer and header parsing are in
[mime.md](../mime.md); APPEND on the wire is on
[connection.md](connection.md#append).

## Configuration

`ImapAccountConfig::with_submission(SmtpSubmissionConfig)` makes the account
own a `bifrost-smtp` transport (`submission.rs`, `SubmissionTransport`), built
at open. `build_capabilities(.., submission_configured)` sets `send_message`
and `draft_send` together with the implementations; without it both are
`Unsupported`. `attachment_upload` stays false. `bifrost-imap` depends on
`bifrost-smtp` (feature `tokio`), and SMTP has no path back, so this is
acyclic.

Composition delegates TLS modes, credentials, envelope conversion, HOLD and
recipient receipt projection to `bifrost_smtp::submission`; the IMAP wrapper
keeps its configuration fields, credential inheritance, account budget and
meter, default From and save-to-Sent policy.

- **`SmtpSubmissionConfig`**: host, `SubmissionTls` (Implicit 465, StartTls
  587, None 587, the RFC 6409 submission defaults from
  `default_submission_port` rather than relay port 25), optional port,
  timeout and pool, default From, `save_to_sent_default`, optional
  `SubmissionCredentials`, and an optional `native_tls::TlsConnector`
  (`with_tls_connector`, mirroring `ImapConfig`). A custom connector replaces
  the default TLS parameters but keeps the mode: Implicit stays a TLS wrapper
  and StartTls stays required, with the configured host still naming the peer,
  so a consumer can trust an extra root without weakening verification or
  falling back to plaintext; with `None` it is unused. `Clone`, not `Eq` or
  serde. `TlsMode`,
  `ManageSieveTlsMode`, `SubmissionTls` and SMTP `PortTls` name one net type,
  whose `TlsService` port table keeps 993 and 143 for IMAP, 4190 for
  ManageSieve and 465 and 587 for submission.
- **Deadlines**: `with_submission_deadline` and `with_sent_filing_deadline`
  are optional overall budgets for the two phases of a send. Without them
  only the per-command timeouts apply, and pool admission on either protocol
  waits indefinitely. A caller holding a hard deadline on a send sets both
  so that their sum fits it, rather than racing the call: an outer timeout
  drops the future and with it the evidence of how far the send got.
  - The submission budget starts when `send_message`, `send_raw_message` or
    `draft_send` is called. It covers `draft_send`'s draft retrieval (dropped
    on expiry, reported as an unsent `DraftSend` timeout) and the whole SMTP
    leg through `Submission::submit_before` (see
    [smtp/timeouts.md "Send ceiling"](../smtp/timeouts.md#send-ceiling)). An
    expiry before the message went out is a retryable unsent timeout. After
    the body went out it keeps `Reconcile`.
  - The Sent-filing budget starts at SMTP acceptance and covers the Sent
    folder refresh, IMAP pool checkout and the APPEND, whose command timeout
    is shortened to what is left. The send is already `Ok`, so an expiry is
    never an error (see "Sent copy").
  - `draft_send`'s post-send draft discard shares the Sent-filing budget:
    one post-acceptance cleanup window, not reset between filing and the
    discard. Only waits that send nothing are dropped on expiry (IMAP pool
    checkout, a retained selection's mutation turn). Every discard command
    (SELECT, STORE, `UID EXPUNGE`, or the guarded SEARCH, EXPUNGE and probe)
    instead runs with its command timeout shortened to what is left, and a
    spent budget sends nothing, so the guarded fallback never sends an
    EXPUNGE its SEARCH did not answer for. An expiry is never an error: it
    is the receipt's `DraftDiscardFailure` like any failed discard, a
    `DraftDiscard` timeout whose follow-up is `draft_discard`, carrying the
    MarkedDeleted record when the STORE had landed.
- **Credentials**: with `credentials` unset, SMTP uses the IMAP `Credentials`
  cloned (the zeroizing password, or the OAuth identity with the same
  `Arc<dyn TokenSource>`); `SubmissionCredentials` is the same type, so no
  plaintext is extracted. An override supplies explicit submission auth.

## Sending

The send path stays in `bifrost_types::Address` space; the only conversion to
SMTP addresses is in `Submission::submit`, using the checked parser. An
invalid reverse path refuses the send locally; invalid recipients are failed
locally, excluded from RCPT, and kept on a successful partial receipt. It
drives `send_raw_batch_with_options` and returns SMTP's translated error,
whose protocol stays SMTP; restamping changes only the enclosing `Send` or
`DraftSend` operation, so a relay 5xx refusal stays `ProviderRefused` and
stops automatic retries.

SMTP answers per recipient in three lanes. When any recipient was accepted the
send is `Ok`, and every failed or uncertain recipient is on
`SendReceipt::recipients_not_accepted`, never resent. `Err` is returned only
when no recipient acknowledged acceptance; then an uncertain recipient's
error (`InFlight`) outranks a failed one's, since a refusal's recovery could
advise resending and duplicate the recipient that may have the message. That
error has a partial-commit record with one target-local leg per recipient
(`ErrorScope::Recipient`) and projects `Reconcile` with `AfterObservation`
([smtp/errors.md "Submission status"](../smtp/errors.md#submission-status));
restamping keeps it. On that
`Err` the Sent APPEND and the draft discard are skipped: the message may not
have gone, and discarding the draft would destroy the user's only copy.

- **Scheduled send**: one-shot SMTP FUTURERELEASE. `SendRequest::scheduled`
  becomes `SendOptions::hold_until(rfc3339(t))`, absolute, never racing
  `now()`. Instants outside the formatter's range are refused locally before
  dialing as `Request(Malformed)`. The relay's EHLO at send time decides:
  without FUTURERELEASE `Unsupported(Send)`; a HOLD over the advertised
  maximum `Request(Malformed)`. RFC 4865 has no recall, so
  `cancel_scheduled_send` and `reschedule_send` are `Unsupported`.
- **Send-as**: `pim_methods.send_as` is false, so a `Some(send_as)` request is
  `Unsupported(Send)` with `SendAsUnavailable` (the rule is on
  `SendRequest::send_as`).
- **Rendering**: `send_message` uses the shared `bifrost-mime` serializer
  (`send_request_to_rfc5322`), with a controlled-domain `Message-ID` (sender
  domain, never the host name) and a UTC `Date` first. A caller-chosen
  `SendRequest::message_id` (validated by
  `bifrost_types::message_id::validate_message_id`) replaces the minted id
  verbatim in both bodies, so the receipt's `imapmsgid1:` correlation names
  it and a journaling sender can look for exactly that message after a
  `Reconcile` ending. One instant goes into
  the SMTP body and the Sent copy: `SendRequest::origination_date` (the moment
  the user pressed Send, so an offline outbox's message keeps it, as Outlook
  does) or the submission second.
- **References**: `send_message` and `draft_create` refuse an entry that is
  not one structurally recoverable id (blank, only brackets, whitespace, a
  control character, a lone bracket, or `<>()"\` inside) before I/O, as
  `InvalidArgument` field `references` (`bifrost_types::message_id`), since
  the renderer joins entries and readers split on whitespace.

### Receipt id

The `SendReceipt::id` of `send_message`, `send_raw_message` and `draft_send`
is, in order:

1. `SubmissionRef::Message` of the APPENDUID-derived id of the Sent APPEND,
   when UIDPLUS yields one
2. `SubmissionRef::Correlation` of `imapmsgid1:<id>` when the submitted bytes
   have a structural `Message-ID` or a lone bare dot-atom id
3. `imaplocal1:<fresh>`, a token unique to the send that matches no message
   (a raw send without an id, which is never given one, or a DKIM-signed
   draft without one)

Neither of the last two names an IMAP object, and a relay may still add or
replace the id. `Ok` means SMTP accepted the submission; nothing after it
turns into `Err`. All three sends take a per-call `save_to_sent`, falling back
to the configured default.

### Sent copy

After a committed send, a Sent APPEND failure is non-fatal (SMTP is never
re-driven) and is reported in `SendReceipt::sent_copy`
(`append_to_sent_or_fallback`):

| Result | When |
|---|---|
| `Filed { id }` | tagged OK; `id: None` without a usable APPENDUID |
| `NotRequested` | `save_to_sent = false` |
| `NotFiled { NoSentFolder, NoConnection, AppendFailed }` | the copy was not stored |
| `NotFiled { DeadlineExpired }` | the Sent-filing deadline expired before an APPEND was sent |
| `Uncertain` | the APPEND error's `Application::from_leaf` is `Uncertain`, so appending again may duplicate it (including an APPEND cut short by the filing deadline after it went out) |

The Sent-leg detail is a `Warning`, not an `AccountError`, since an error
stamped `Send` on a success would advise re-sending. The SMTP body strips
`Bcc` but the Sent copy keeps it: `send_message` uses the assembler's
`sent_copy` variant (only when the request has a Bcc), and `draft_send`
APPENDs the saved draft's octets.

## Raw sends

`send_raw_message` never restamps: caller bytes are sent as given, less the
blind-copy stripping below, and APPENDed to Sent verbatim.

Draft and raw submission split with `bifrost_mime::split_header_block` and
read headers through `HeaderMap::parse`, with shared address-list parsing.
`HeaderMap::submission_envelope` validates From, Sender, To, Cc and Bcc; any
rejected item is `Request(Malformed)` before SMTP. Raw and draft sends are
also `Request(Malformed)` for invalid UTF-8 in a Message-ID field or for
distinct ids in or across fields, bare dot-atom values included; repeated
structural ids that agree keep their identity. An Outlook user expects the
receipt, Sent copy and replies to refer to one message, so a sender must
correct competing ids before SMTP. Correlation uses the structural id or a
lone bare dot-atom id, whose spelling raw sends keep
(`HeaderMap::submission_message_id`).

Reverse path: a single From wins over Sender, so a shared mailbox receives
its own bounces; without From, Sender, then the configured default. Multiple
authors need a single Sender, used as the reverse path. Repeated recipient
headers keep wire order.

### Resends

`send_raw_message` treats any of the seven RFC 5322 section 3.6.6 resent
fields as a request to submit a prepared resend, resolved by
`HeaderMap::resent_submission_envelope`. The newest resent set alone routes
it: Resent-From as MAIL FROM, or, when Resent-From names several authors,
the single Resent-Sender; Resent-To, Cc and Bcc as RCPT TO. The original From, To, Cc and Bcc are
history and are neither routed nor validated (the Message-ID check still
applies). These are `Request(Malformed)`, never a fallback to the original
recipients:

- two sets with no trace field between them
- an older trace-separated set lacking its own `Resent-Date` or `Resent-From`
- a missing `Resent-Date` or no `Resent-From`
- an unparsable routed address, or a set naming nobody

There is no default author. A caller replaying a fetched message must strip
its resent history first. An enterprise user resending a message expects it
to reach the people it is resent to, never the original recipients again.
`draft_send` ignores resent fields: a draft's resent fields cannot be told
from history an edit-as-new kept, and the user pressing Send expects the
To, Cc and Bcc they edited.

### Read receipts

A read receipt, raw (without resent fields) or saved as a draft, is
recognized before the original-envelope resolution by
`HeaderMap::read_receipt_recipients`: a top-level `multipart/report` whose
`report-type` is `disposition-notification` or
`global-disposition-notification`. It is submitted with the null reverse path
(`MAIL FROM:<>`, RFC 8098 section 3), so a receipt never bounces to someone
who did not ask for mail, and RCPT TO from its own To, Cc and Bcc, one per
mailbox, first spelling kept; From and Sender are not consulted. More than one
`report-type`, one in encoded-word form (read from the resolved value, so
quoted-pairs and RFC 2231 cannot hide it), a second Content-Type, a malformed
header line, or recipients that do not parse or name nobody are
`Request(Malformed)`. A relay refusing the null path fails the send and is
never retried with the account's address. Resend recognition runs first, and
a receipt with resent fields is refused. JMAP's raw lane applies the same
rule.

### Blind copies and signatures

The SMTP copy of every draft and raw send has `Bcc` and `Resent-Bcc`
stripped, even when a DKIM signature's `h=` covers them, which breaks that
signature. Also dropped from the SMTP copy, since each would disclose the same
addresses:

- every `DKIM-Signature` whose `z=` copies a `Bcc` or `Resent-Bcc` field, or a
  `DKIM-Signature` or `ARC-Message-Signature`
- the whole ARC chain when any `ARC-Message-Signature` copies one of those in
  `z=` or signs in `h=` a field the strip removed: a broken chain evaluates
  `cv=fail` (RFC 8617), worse than none, while a broken DKIM signature counts
  as no signature

Other signatures are kept byte for byte, and the Sent copy keeps everything.
An enterprise user expects blind recipients to stay blind; every alternative
(sending the field, a separate intact copy for blind recipients, or refusing
the send) discloses them or stops a message over a signer defect the user
cannot see.

## Drafts

`draft_create` APPENDs to the Drafts role folder with `\Draft`, rendered by
`bifrost-mime` (`render_rfc5322`: inline attachments supported,
uploaded-attachment handles refused as `AttachmentUpload`), keeping `Bcc`,
with its save time as a provisional `Date`. It returns the APPENDUID-derived
id when the server sends a usable one, with or without UIDPLUS. A tagged OK
without a usable APPENDUID (RFC 4315 requires that for a `UIDNOTSTICKY`
mailbox) is still a saved draft: `Created` with no id and a
`CreatedWithoutIdentity` warning with no error leaf, and no partial-commit
record. A present APPENDUID is withheld the same way, with its own
diagnostic, when it may not name the draft: the Drafts name and entry are
resolved together (`FolderRegistry::role_entry`), and the id is dropped when
that entry was replaced during the save or was last selected `UIDNOTSTICKY`.
An unchanged entry is the last observation, not an incarnation guarantee.
Without a Drafts folder, `draft_create` is `Unsupported` with
`MissingMailboxRole`.

`draft_send` and `draft_discard` require the handle's folder to have the
Drafts role, by the registry's SPECIAL-USE or name classification (shared
folders included) or the resolved Drafts folder. Other handles get
`Request(Malformed)` before fetch, submission or deletion, and the `\Draft`
flag alone is not enough: an enterprise user expects draft actions never to
send and delete an ordinary message passed as a draft. `draft_discard` uses
the shared removal path ([mail.md](mail.md#removal-and-the-plain-expunge-fallback)).

### Draft send

`draft_send` is fetch, send and discard. A one-shot raw `BODY[]` fetch,
bounded by `DRAFT_FETCH_BUDGET` (64 MiB) through `FetchLimit`, recovers the
verbatim octets; split responses for the UID are folded and a whole-message
body is required, never a partial chunk. The headers build the envelope, and
`Bcc` is folded into RCPT and stripped from the body.

Drafts discovery, selection and retrieval are submission preflight: failures
keep their read classification and report `Unsent` for `DraftSend`, so an
interrupted draft read allows a transport retry of the same send. A
successful FETCH with no row for the UID is `NotFound(Message)` scoped to the
submitted id; a row without the complete body is `Protocol(MissingField)`.
Both report `DraftSend` with `Unsent`. An enterprise user expects to tell a
vanished draft from a provider response that prevented the send.

`finalize_draft` sets `Date` and `Message-ID` before submission:

- Every `Date` field (folds included; `Resent-Date` and `X-Date` kept) is
  dropped, and one with the caller's origination instant or the submission
  second goes first.
- A structural `Message-ID` is kept as written; a lone bare
  `dot-atom-text@dot-atom-text` (`HeaderMap::bare_message_id`) is wrapped in
  angle brackets and kept, since a reader may have recorded it; otherwise
  every `Message-ID` is replaced by one from the single From mailbox's domain,
  else the configured default, placed second. An Outlook user expects a sent
  message to have one identity, shared by the recipients' copies, the Sent
  copy and the receipt's `imapmsgid1:` token, so replies thread to it; an id
  left to the relay is one the account never learns.
- A draft with `DKIM-Signature` is left verbatim, keeping its `Date` and
  `Message-ID` (or their absence), since rewriting would break the signature.
- A header block that opens with a continuation line, a malformed header line
  (which the rewrite could otherwise drop and so hide from submission's own
  refusal), or a `Message-ID` with invalid UTF-8 is `Request(Malformed)`.

The SMTP body and the Sent copy derive from the finalized bytes.

A failed post-send discard is not fatal: it is on `SendReceipt::draft_discard`
as the handle plus the discard's own error, built as `draft_discard` builds it
(`AccountOperation::DraftDiscard`, `folder_progress_error`, so a
MarkedDeleted step survives a failed EXPUNGE). The failure is attributed to
the cleanup; its follow-up is `draft_discard`, never a re-driven send. The
draft is discarded even when the Sent copy was not filed, since a submitted
message left in Drafts invites a duplicate send from any client. The discard
does not read `pim_methods.draft_discard`: on a server without UIDPLUS it runs
the guarded fallback, so it never knowingly expunges another `\Deleted`
message, and skipping it would leave the sent message live in Drafts.
