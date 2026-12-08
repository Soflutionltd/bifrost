# Drive attachment hosting

This page covers `host_attachment` in `account/cloud.rs`: the Drive resumable
upload, session URL admission, refusal classification, session cleanup and the
partial-commit record. Window arithmetic, Content-Range encoding, resume-offset
admission, final-window detection and redirect classification belong to the
shared `bifrost_net::resumable` driver, which also serves OneDrive and neither
dispatches requests nor follows URLs (see
[Page walks and resumable uploads](../net/request.md#page-walks-and-resumable-uploads)).
Drive supplies header decoding and `NoProgress::LocalLimit`; provider errors, chunk
acknowledgement counts, cancellation and partial-commit records stay in
`cloud.rs`.

## Upload sequence

One call performs the whole hosting:

1. Derive the sharing permission body, and so the account domain, from the
   profile address. The address must have a nonempty dot-atom local part and
   DNS-shaped domain labels; repeated at-signs, whitespace, empty labels and
   bad label characters are refused. This check is separate from the
   [mailbox identity](account.md#mailbox-identity) comparison: enterprise users
   expect a malformed address to prevent sharing rather than select a possibly
   unrelated organization.
2. POST the session through the raw `account_net()` builder, which can set
   `X-Upload-Content-*`.
3. PUT the chunks pre-authenticated, resuming on 308 from `Range: bytes=0-N`.
4. POST the permission (`type: anyone`, or `type: domain` with the account
   domain), then GET `webViewLink`.

Pre-authenticated sends use `AccountNet::session_request(method,
&SessionUrl)`, which suppresses the account bearer, redacts URL diagnostics
and disables redirects together. Users expect upload credentials and payloads
to stay on the admitted destination.

## Session URL admission

The session response's `Location` is admitted only on the configured Drive
origin's `/upload/drive/v3/files` path or its descendants, with matching
scheme, host and port and no userinfo; by default that is HTTPS
`www.googleapis.com` on port 443. Chunk PUTs and the cancel check the URL again
before dispatch, so a session response can't authorize sending to Gmail,
Calendar, People or another host. No session URL enters error scopes, and the
transport passes failures of `credential_url()` sends through
`bifrost_net::Error::redact_request_text`, so no export carries the URL,
whether as the primary error or a compensation.

## Progress and redirects

Each 3xx reaches the module as a plain response. Drive's 308 has a `Range`
and no `Location` and is progress:

- A 308 never advances by the bytes just sent, so it can't skip a gap.
- An absent `Range` is Google's "no bytes received yet" and reads as offset 0;
  the progress check then refuses it as no progress or a regression.
- Completion counts only after the submitted chunk reaches the full payload
  length; a premature success is a contract violation, because users expect a
  successful upload to contain every byte.
- The driver bounds chunk attempts to the expected chunk count plus eight, so
  tiny progress can't hold the caller forever.

Any other 3xx, or a 308 with a `Location`, is a redirect the protocol never
uses: `Protocol(ContractViolation)`, without echoing the `Location`.

## Refusal classification

Only refusals raised before any request blame the caller:

| Refusal | Kind | Attempt cause |
|---|---|---|
| Declared size mismatch, empty payload | `Request(Malformed)`, no session to cancel | None |
| Profile address with no usable domain | `Protocol(ParseFailed)` (`ProviderValueUnusable`) | `Unsent` |
| 2xx session answer with no `Location` | `Protocol(MissingField)` | `Acknowledged` |
| `Location` not visible ASCII, or not an absolute http(s) URL with a host | `Protocol(ParseFailed)` | `Acknowledged` |
| `Location` outside the Drive upload surface | `Protocol(ContractViolation)`, nothing sent to it | `Acknowledged` |
| Unparseable 308 `Range` | `Protocol(ParseFailed)` | `Acknowledged` |
| 308 claiming unsent bytes, fewer bytes than before, or every byte without completing | `Protocol(ContractViolation)` | `Acknowledged` |
| No progress, chunk-attempt budget exhausted | `Internal(LimitExceeded)`, terminal `InternalFailure` | `Acknowledged` |
| Misaligned chunk size or empty payload in the loop, loop ending with no outcome | `Internal(InvariantViolated)` | None |

The domain refusal is raised before the session POST rather than after the
upload, which would leave a file nothing shares. A no-progress chunk is legal
(Drive documents resending from its offset), so refusing it is this crate's
limit, like the attempt budget.

## Session cleanup

Drive keeps a resumable session for about a week, so any failure of the
upload leg cancels its own session on the way out, with one un-retried
`DELETE` bounded by `GDRIVE_CANCEL_TIMEOUT`. Its outcome is a typed
compensation of the session step and never replaces the primary error:

- 499, 404 and 410 confirm cancellation.
- An unfollowed redirect is a Failed compensation with its response error.
- An unadmitted URL sends no cancel and records no compensation.
- A successful session status without a usable `Location` raises the
  application to Uncertain, because the session may exist.

Account shutdown interrupts the chunk loop and awaits cleanup. Session
creation may finish, so its answer can supply the cleanup URI, and a completed
upload finishes its sharing leg. A dropped future can't await cancellation and
spawns no detached cleanup.

## Partial commits

Session creation, accepted chunks, the completed file and the permission are
separate effects:

- A failed non-final chunk updates the `UploadSession` effect.
- A failed final chunk creates an incompletely identified `CloudFile`.
- A successful permission POST followed by a failed `webViewLink` GET has an
  effectless primary and a committed permission.

These effects are Repeatable relative to hosting: replay may leave expiring
sessions or unlinked files, so recovery follows the failed leg.
