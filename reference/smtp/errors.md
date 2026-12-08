# SMTP errors, evidence and submission outcomes

This page covers the SMTP error types, the command phase and transmission
evidence they have, the translation into the shared `AccountError`, the
per-recipient batch lanes and the account submission facade. The shared
contract they map onto is [error-model.md](../error-model.md); the
transaction rules that produce each outcome are on
[protocol.md](protocol.md).

## Direct and batch error contracts

Direct SMTP and LMTP sends return the wire-level `Error`; batch submission
returns shared `AccountError` values at the batch and recipient boundaries.
This is a product choice: a transport integrator needs full SMTP replies
and a stable direct error type even without `account-error`, while an
enterprise Outlook user expects successful recipients to stay sent and
failed or uncertain recipients to keep their own recovery information. A
send queue uses batch submission and `submission_status`, keeping the lanes
on the receipt; the direct contracts serve callers implementing their own
wire-level policy.

## Wire error type

`Error` is an opaque struct with private fields, and `Error::kind()` returns
`&ErrorKind` (`#[non_exhaustive]`). Reply failures are `Transient(Response)`
or `Permanent(Response)`, so callers can read the full server reply through
`smtp_response()`, `status()` and `enhanced_status_code()`. The other kinds:

- **`Parse`**: malformed, oversized or non-UTF-8 replies and protocol
  violations
- **`Authentication`**, **`Connection`**, **`Network`**, **`Timeout`**,
  **`Tls`**, **`TransportShutdown`**, **`ServerUnavailable`**
- **`InvalidInput`**: local configuration and input faults
- **`FeatureUnsupported`** / **`ParameterOverLimit`**: missing extension
  support versus an exceeded advertised limit (missing FUTURERELEASE versus
  HOLDFOR over its maximum), kept apart from `InvalidInput` so the account
  mapping can tell scheduled-send-unsupported from a malformed parameter
- **`Policy`**: local refusals such as plaintext AUTH
- **`LocalRuntime`**: local facility failures such as SCRAM nonce entropy
- **`Internal`**: broken local invariants, returned rather than panicked

The message builder has its own `error::Error`, locally aliased
`MessageError`, also `#[non_exhaustive]`. `TooManyFrom` is still produced
for multiple authors without Sender; multiple authors with one Sender are
valid. Header-derived envelope conversion returns `InvalidInput` for
invalid author and Sender combinations.

## Command phase

Every wire error from a send driver has an `SmtpCommandPhase`, attached with
`with_phase` on `Error::Inner`, for transport failures and server rejections
alike. Its variants are the wire boundaries the driver crosses: `Connect`,
`Greeting`, `Hello`, `StartTls`, `Auth`, `MailFrom`, `RcptTo`,
`DataCommand` (the `DATA` command write and reply), `DataBody` (body
upload), `DataFinal` (the reply after the terminator), `BdatBody`,
`LmtpFinalStatus`, `Noop`, `Vrfy`, `Expn` and `Rset`.

Phases feed `classify_response`, including the recipient-lane split. An
undecorated rejection would make the pipelined path classify a relay
rejection differently from the non-pipelined path for the same wire
exchange. The phase matters most for a bare 550 with no enhanced code,
classified by status alone, where `RcptTo` is what separates
`NotFound(Mailbox)` from `Authorization(PermissionDenied)`; enhanced-code
rejections such as `5.1.1` classify the same in every phase. `DataBody` and
`BdatBody` change the reported phase and diagnostics, not the recovery
class.

`Auth` alone has a payload, `Auth { mechanism: Option<Mechanism> }`. The
name sits on the variant rather than on `Error` so stamping the AUTH phase
forces a decision about which rung was in play, the same reason the phase
lives on the value rather than on `SmtpErrorContext`. `Some` comes from the
session's selected authentication, bound once per exchange, so a `-PLUS`
rung cannot desync from the AUTH line that framed it; OAuth token
resolution happens after selection, so token-source failures name the
mechanism too. `None` is for refusals before a mechanism is chosen:
declining to pick one, refusing plaintext AUTH, or nonce generation during
SCRAM preparation.

`or_phase` is set-if-absent with one exception: an unnamed `Auth` stamp
accepts the mechanism from a named one. Otherwise the inner
`From<SaslError>` stamp would outrank the driver's named outer stamp, and
the SCRAM `e=` path would lose the name.

Batch error translation has one phase authority. `SmtpErrorContext` cannot
have a command phase, so a batch site converting a low-level `Error` uses
the phase already on that value. Per-recipient negative replies, which are
a `Response` rather than an `Error`, pass one explicit phase directly to the
response classifier.

## Transmission evidence

An error may also have an `SmtpTransmissionState` (`Unsent`, `InFlight` or
`Acknowledged`), attached with `with_attempt`, which must match what crossed
the wire. The batch paths stamp a definitive server refusal `Acknowledged`
(a `MAIL FROM` refusal, a refused `DATA`, a refused end of data); some
direct status errors have no transmission state. For
transport failures, where the server gave no answer:

- **Envelope transport failures** (`MAIL FROM`, `RCPT TO`, including a
  failed write of a later PIPELINING window) are `Unsent` and resolve through
  `SendProgress::mark_unresolved_unsent`: `DATA` was not issued, so no
  content reached the peer. RCPT rejections already given are kept;
  accepted and unanswered recipients both become `failed` lanes that derive
  `Retry(SameRequest)`, since an accepted RCPT with no `DATA` would
  otherwise resolve as a delivery that never happened.
- **The `DATA` command** is still pre-body: a failed `DATA` write or a lost
  reply to it is `Unsent` / `DataCommand`, and `SendPhase::DataIssued`
  counts as pre-body in `SendProgress::resolve`, because no content is
  offered until `354` starts the body write.
- **From the body write onward** (`DataBody`, `BdatBody`, `DataFinal`,
  `LmtpFinalStatus`) a transport failure is `InFlight`.

`SendProgress` resolution classifies still-pending or accepted recipients
before body admission as failed with `Unsent` evidence, even when an exit
forgot to mark them. Once a body write is issued, a missing final reply
stays uncertain. An Outlook user can then retry an unsent message without
risking a duplicate after an ambiguous upload.

The send core requires exactly 354 before writing a DATA body, and 2yz
completion replies at envelope, reset and final-completion boundaries.
`Code` and `Response` expose `is_completion` and `is_intermediate` beside
`is_positive`, which authentication still uses. A 3yz final reply never
proves delivery: batch resolution returns uncertain lanes, and direct SMTP
and LMTP abort with a parse error with in-flight evidence. LMTP batches keep
earlier definitive statuses and mark unresolved recipients uncertain before
aborting on an intermediate final status.

## Batch lanes

`SendProgress::resolve` in `batch.rs` is the per-recipient lane resolver,
and the dividing line for a batch is whether the body has left. A
batch-level `Err((error, progress))` means no message body was offered, so
resending the whole request cannot duplicate delivery; the classified error
decides whether a resend is appropriate. Once `set_body_started` or `set_body_finished`
has run, that claim is false, and the machine finishes `Ok(progress)` with
per-recipient lanes even for a transport failure. A failed LMTP reply-group
open after the body therefore marks the accepted recipients uncertain
(`InFlight` / `LmtpFinalStatus`), with no abort since the stream's own
`verify()` already failed.

`BatchTransaction`'s `WindowOpened` and `WindowClosing` stages are before
`DATA` and keep the batch-level `Err`, returning their error without a
second abort. Both transports discard its
`progress` half, so RCPT answers already collected in earlier windows,
550s included, fold into one `Unsent` batch-level error, and a caller that
resends relearns them. Returning per-recipient lanes for a request whose
body was never offered would be a worse lie than the lost diagnostics.

Lane resolution follows these rules:

- **`DATA` refused**: recorded through `set_data_refused`; accepted
  recipients become `Failed` lanes classified under `DataCommand`, never a
  batch-level `Err` that would let the engine resend a refused,
  non-idempotent send.
- **End of data refused**: recorded through `set_final_reply`, tagged
  `DataFinal` (`BdatBody` over BDAT). An SMTP 5xx is RFC 5321's permanent
  negative completion, and `derive_server` reads the error's `protocol`
  field, which the translator stamps SMTP or LMTP, so a 554 at the
  terminator derives `ProviderRefused` (see [error-model.md "Central
  derivation"](../error-model.md#central-derivation)).
- **LMTP `Accepted` with no `Final` after the body started**: a programming
  bug, caught by `debug_assert!` in debug builds, falling back to an
  `Uncertain` lane in release.

Every failed and uncertain lane has the envelope recipient as
`DiagnosticText::support_only` text, so support exports keep per-recipient
correlation when several lanes share one reply text.

### Absence evidence

Every SMTP `NotFound(Mailbox)` reads to the user as an unreachable
recipient, but only `X.1.1` (the mailbox does not exist) has `Unqualified`
absence evidence. These are `AbsenceEvidence::Ambiguous`:

- a bare recipient 550 (RFC 5321: not found, no access, or policy)
- 551 (user not local)
- `X.1.2` (bad destination system)
- `X.1.6` (mailbox moved)
- a permanent recipient `X.4.4` (routing)

## Account error translation

`crates/smtp/src/transport/smtp/account_error.rs` is the single translation
boundary into `AccountError`. It funnels through
`AccountErrorBuilder::try_build`, reads command phase only from
`error.phase()`, and classifies local failures by their explicit kind:

| Source | `AccountError` kind |
|---|---|
| `Policy` (negotiation, channel-binding policy) | `Authorization(PolicyBlocked)` |
| `Parse` (unusable peer certificate, unexpected PLAIN or extra LOGIN challenge, exhausted challenge budget) | `Protocol(ParseFailed)` |
| `InvalidInput` (unsupported blocking token resolution, invalid credentials), any phase | `Request(Malformed)` |
| `LocalRuntime` (nonce entropy) | `Internal(RuntimeFailure)`, on the AUTH lane too |
| `FeatureUnsupported` | `Unsupported(AccountOperation::Send)` |
| `ParameterOverLimit` | `Request(Malformed)` |

An enterprise Outlook user expects policy repair for incompatible
authentication settings, configuration repair for the wrong token-source
transport, and a server protocol error for malformed challenges; none of
them should demand a replacement password. `FeatureUnsupported` gives the
IMAP layer a stable `Unsupported(Send)` when a relay lacks FUTURERELEASE.
`message_error_to_account_error(MessageError, Protocol)` is the boundary for
builder-side validation failures; every variant maps to `Request(Malformed)`
with `MessageError::Display` for both diagnostic copies.

On the AUTH lane (`is_auth_lane`) reply codes change meaning:

- **`504` and `504 5.5.4`** become `Authorization(PolicyBlocked)`, not
  `Unsupported(Send)` or `Request(Malformed)`. A server refusing a SASL
  mechanism says nothing about whether it can send mail, and refused before
  any credential crossed the wire, so `Authentication(_)` would send the
  user to re-enter credentials never presented. The local half of the same
  condition produces the same kind.
- **`454` and `4.7.0`** become `Authentication(RefreshTransient)`, RFC
  4954's temporary authentication failure and the only kind meaning retry
  but refresh first.

Off the AUTH lane all four keep their RFC 5321 meanings. Where the phase
names a mechanism, both auth lanes fold it into `DiagnosticText::support_only`
text; classification never reads it, and the support tier is the only tier
that can hold free-form text.

### Context and scope

`SmtpErrorContext` has only the dialect: operation is always `Send`,
idempotency always false, provider decoration is kept from a preclassified
source, and transmission evidence comes only from the low-level error.
Every construction goes through `SmtpErrorContext::send`. Unsupported
classifications, from local refusal helpers and from SMTP and LMTP final
assembly, use `AccountError::unsupported` through the shared funnel, keeping
provider, scope, diagnostics, protocol and transmission evidence.

No SMTP `AccountError` has an `ErrorScope`, structurally: the context has no
scope field. `ErrorScope::Account` would claim an account-wide fault for one
transaction on one connection, and the id-bearing variants take typed
account-surface ids, none of which is an SMTP envelope address. Batch lanes
correlate through their `BatchItemId` and support-only recipient text.

SMTP reply classifications of `RateLimited` or `QuotaExhausted` have
`ThrottleScope::Account`. Enhanced status components are kept as
`EnhancedStatusCode::components: Option<(u8, u16, u16)>` (class, subject,
detail), so machine consumers need no text parsing; the constructor derives
the dotted diagnostic spelling from them. Fallback prose hints live in
`RATE_HINTS`, `QUOTA_HINTS` and `POLICY_HINTS`, matching first-line ASCII
case-insensitive substrings, and apply only after recognized enhanced codes.

### Token-source failures

Token-source failures use the direct `Connection` class with and without
`account-error`: an enterprise Outlook user expects a token endpoint outage
to retry, not to be reported as invalid input or a demand for a new
password. Unsupported synchronous resolution stays local `InvalidInput`.

With `account-error`, the low-level error also has bifrost-net-core's
already-built `AccountError` projection, because net-core owns the line
between terminal credential loss (`AuthLost`) and transient refresh failure
(`RefreshTransient`), and typed SASL errors do not replace it. The SMTP
boundary reapplies its SMTP or LMTP protocol and fixed send operation and
idempotency while keeping the source kind and cause chain, so batch
recovery retries a transient refresh instead of asking for a password. The
conversion passes no throttle scope, having no transaction scope to name.
Without `account-error`, the original token-source error is in the
connection error's source chain. Local auth classification reads typed
kinds; source Display text is support diagnostics only.

## Submission status

`submission_status(&BatchOutcome<(), K>)` owns submission interpretation and
borrows the outcome without consuming its lanes:

- **`Committed`**: at least one recipient acknowledged delivery, even if
  others failed or are uncertain. An enterprise Outlook user expects that
  message to stay sent, with the other recipients reported on its receipt;
  retrying the whole message would duplicate delivery.
- **`AcceptanceUncertain(&AccountError)`**: none acknowledged; the first
  uncertain error.
- **`Rejected(&AccountError)`**: none acknowledged and none uncertain; the
  first failed error.
- **`Empty`**: a batch without outcomes.

The helper leaves the `Result` projection to its caller. Direct batch
callers other than the facade keep their own UI and retry policy.

SMTP and LMTP submission is one transaction, and post-DATA per-recipient
effects are fully represented by the succeeded, failed and uncertain lanes
in `batch.rs` and `partial_completion_error`; no partial-commit record is
needed above those lanes except the facade's uncertain projection below.

## Account submission facade

With `tokio` and `account-error`, `submission::Submission` owns checked
shared `SubmissionEnvelope` address conversion, absolute HOLDUNTIL
formatting and three-lane recipient projection. An envelope whose `from` is
`None` goes out as `MAIL FROM:<>`, the null reverse path a read receipt
uses. `SubmissionConfig::new(host, SubmissionTls)` selects submission ports
and TLS; its public `transport` builder keeps every SMTP option, including
credentials, pool, timeout, meter, shared bandwidth budget and scripted
connector. `SubmissionCredentials` keeps rotating token sources. IMAP keeps
credential inheritance, default From and Sent-folder policy.

`submit` returns `SubmissionReceipt::recipients_not_accepted` after any
recipient commits, which keeps an enterprise send queue from duplicating
mail to accepted recipients. When none commits:

- **One or more uncertain**: `Err` whose leaf is the first uncertain
  recipient's error, with a partial-commit record holding one target-local
  leg per recipient, each on `ErrorScope::Recipient`: every uncertain lane
  (`Submitted`, `Blocking`, `Uncertain`), every refused lane (`NotApplied`)
  and every address refused locally before the transaction (effectless).
  The headline recovery is `Reconcile` with an `AfterObservation` plan,
  never a refused recipient's permission or auth advice and never terminal
  for a malformed final reply, and each recipient keeps its own error. A
  send of unknown acceptance is `Err` on every provider, because the user
  must reconcile before retrying and a "maybe sent" success would read as
  sent.
- **Every recipient refused**: the first refusal unchanged. No effect is in
  doubt, and no record shape summarises mixed refusals without letting
  recipient order choose the advice.

The facade stamps its own malformed-envelope and HOLDUNTIL failures with
`Protocol::Smtp`, since SMTP owns those validations even in an
IMAP-composed account. With `tracing`, committed partial submissions emit a
warning with delivered, failed and uncertain counts and no addresses.

Recipient batches can keep caller payloads with
`send_raw_batch_with_payload`: inputs are `BatchItem<(Address, I)>` and
outcome keys are `BatchItem<I>` in all three lanes. Caller ids are
validated before sending, and the closed ledger attaches payloads without
parsing those ids. The facade carries the original shared `Address`,
display name included, so failed and uncertain recipients are returned
directly even when LMTP skips RCPT refusals in its final-status drain:
enterprise users see the intended recipient on each failure receipt rather
than one inferred from lane position.
