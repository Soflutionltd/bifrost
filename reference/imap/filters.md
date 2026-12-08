# ManageSieve filters

This page covers the ManageSieve client (`crate::sieve`) and the account's
filter adapter (`account/sieve.rs`): connection and authentication, response
framing and bounds, response-code classification, CHECKSCRIPT verdicts, and
how create and update write scripts. Without
`ImapAccountConfig::with_manage_sieve(ManageSieveConfig)` the filter flags
stay false and calls return `Unsupported` attributed to `Protocol::Imap`,
since no filter leg exists to name.

## Client

With ManageSieve configured, IMAP advertises `filter_rule_shape: Scripts` and
all five filter flags, and maps scripts to `FilterScript { language: Sieve }`.
The client speaks ManageSieve over implicit TLS, STARTTLS or plaintext and
reuses the account credentials with shared SASL: SCRAM (both hashes, channel
binding), PLAIN, XOAUTH2 or OAUTHBEARER, preferring OAUTHBEARER. OAuth field
validation and error-continuation handling are IMAP's
([protocol.md](protocol.md#sasl-exchange)). Challenges arrive as quoted or
literal base64 and client replies are quoted. SCRAM server-final can arrive
as a challenge or in `OK (SASL string)` data (quoted or literal; a `SASL` code
without exactly one string is a parse error), and success requires shared
verification either way. Binding resolution keeps a present but unusable
certificate as a hard error.

Each operation's I/O goes through `MeteredStream` against the account
bandwidth budget ([account.md](account.md#bandwidth)), with a cumulative
peer-read allowance covering one line or literal; explicit command deadlines
bound the whole operation. The per-operation client is dropped on any error,
so nothing reads past a refusal.

## Framing

Every status line (`OK`, `NO`, `BYE`, in `read_response` and the SASL loop)
is read as a whole record by `read_status`: any string in it, the message or a
code argument, may be a literal (`{n}` CRLF, n octets), and the code ends at
the `)` that balances its `(`, outside quoted strings, so nested extension
data and quoted parens do not cut it short. A single-line record keeps two
tolerances (an unbalanced `(` is message text; an unquoted message is trimmed
raw text); once a literal is read, malformed structure is refused. An
oversized or unparseable literal count is `Error::Parse`.

Data responses (`CAPABILITY`, `LISTSCRIPTS`, `GETSCRIPT`) are framed whole
before anything classifies them: a line ending in a `{n}` marker pulls in n
octets and the next line continues the record, so literal octets are never
read as a line or status, and a literal script name with its ` ACTIVE` is one
entry. Data records get no tolerances:

- a data line ending in `}` is a literal marker (a 32-bit count without
  leading zeros, after SP or opening the record; `{n+}` is client-only) or a
  refusal
- tokens are separated by exactly one SP
- quoted strings admit only `\"` and `\\` escapes, decoded as UTF-8 once
- a capability is a string with an optional string value; a `LISTSCRIPTS`
  entry a non-empty name with an optional `ACTIVE`, at most one active per
  response; a `GETSCRIPT` answer one string, literal or quoted, possibly empty

Every bound is charged before the bytes it covers are read or allocated. A
line's first byte picks its bound: a data record opens with a string,
anything else gets the status bound, and a non-status line not opening with a
string is refused.

| Bound | Limit |
|---|---|
| status record (lines and literals together) | 64 KiB |
| data record, each literal | 64 KiB |
| data records of one response, together | 1 MiB and 10,000 records (the terminating status has its own allowance) |
| `GETSCRIPT` | exactly one record; its script literal up to 16 MiB (`SCRIPT_BODY_LIMIT`), with `SCRIPT_BODY_LIMIT` plus 1024 octets for the record and framing |

## Response codes

ManageSieve codes (RFC 5804 section 1.3) parse into `SieveResponseCode` and
surface as `sieve::Error::Sieve { code, message }`, never folded into the
IMAP `ResponseCode`, since recording a code the server never sent would
corrupt the evidence support exports preserve. The code is the error's
`native_code`. `split_response_code` lifts the parenthesized code off the
status line before the human-readable string, as RFC 5804 specifies; left in
the message, every rejection would fall to the terminal default. Unrecognized
hierarchical detail is read as its longest recognized ancestor by whole
slash-delimited segments (`QUOTA/MAXFROB` is `QUOTA`, `QUOTA/MAXSIZE/X` is
`QUOTA/MAXSIZE`); `native_code` keeps the received spelling.

`account::error::sieve_account_error` maps the error at the account boundary.
The sieve error enum keeps transport, token lookup, SASL and mechanism
evidence; the IMAP root error has no ManageSieve status. The shared finalizer
applies the same context and attempt rules to both protocols, with
`Protocol::ManageSieve` (`ImapErrorContext::sieve`), so a filter failure is
never attributed to the mail session. Token lookup shares IMAP's
`oauth_token_error` ([errors.md](errors.md#oauth-token-lookup)).

`classify_sieve` overrides the terminal default only where it is wrong:

| Code | Kind | Reason |
|---|---|---|
| `TRYLATER` | `Server(Unavailable)` | it asks to be retried |
| `QUOTA`, `QUOTA/MAXSCRIPTS` | `Server(QuotaExhausted)`, account throttle | stored-script capacity; succeeds once a script is deleted, like IMAP `OVERQUOTA` |
| `QUOTA/MAXSIZE` | `Request(PayloadTooLarge)` | a per-script limit the unchanged script never passes, like `TOOBIG` |
| `NONEXISTENT` | `NotFound(Filter)` | |
| `ALREADYEXISTS` | `Request(PreconditionFailed)` | a name collision refreshing does not resolve: the user expects "choose another name" |
| `ACTIVE` | `Request(PreconditionFailed)` | deactivate first; terminal, not a caller bug |
| `AUTH-TOO-WEAK`, `ENCRYPT-NEEDED` | `Authorization(PolicyBlocked)` | |
| `TRANSITION-NEEDED`, `SASL` | `Authentication(ReauthorizationRequired)` | |
| `REFERRAL` | `Unsupported(op)` | |

An absent, advisory (`WARNINGS`, `TAG`) or unmodelled code keeps the terminal
default, "the server refused and did not say why", and `Other(_)` keeps the
raw spelling.

## Validation

CHECKSCRIPT is the one path where a `NO` is normally not an error: it is the
verdict, so it becomes `FilterValidation` diagnostics. `validation_outcome`
keeps that reading only for a `NO` with no code, an advisory code or an
unknown one. A `NO` whose resolved code names an operational condition
(`TRYLATER`, any `QUOTA` form, since RFC 5804 section 2.12 forbids
CHECKSCRIPT from checking quota, authentication, `REFERRAL`, `NONEXISTENT`,
`ALREADYEXISTS`, `ACTIVE`) and every `BYE` is an error classified as above:
the server did not judge the script, and reporting it invalid would tell the
user something false. `SieveResponseCode::is_verdict` is an exhaustive match,
so a new code must be placed.

An `OK` whose code resolves to `WARNINGS` is a valid script the server still
comments on (RFC 5804 section 2.12): an enterprise user checking a rule
expects to see those warnings, so the text becomes one `Warning`-severity
diagnostic (whole, since server text is not a structured list; a generic text
when none was sent), and `is_valid()` stays true. Other `OK` text is dropped.

## Writing scripts

`filter_create` never replaces a script of the same name, which a plain
`PUTSCRIPT` would do silently (RFC 5804 section 2.6).

On a server advertising `VERSION`, it uploads under a unique
`bifrost-staging-<hex>` name and moves it into place with `RENAMESCRIPT`,
which the server refuses atomically with `ALREADYEXISTS` when the name is
taken:

| Outcome | Result |
|---|---|
| rename refused | staging script deletion attempted; refusal with a record: primary `Created` `Blocking`, committed staging `Created` `Repeatable`, a `Deleted` compensation with its outcome |
| rename unconfirmed | uncertain primary, never compensated, since the staging script may already be the filter |
| staging upload unconfirmed | uncertain `Created` primary marked `Repeatable`: the named filter was never written |

Each leg names its scripts as complete `ErrorScope::Filter` targets (a script
name is its filter id): the upload, committed staging step and cleanup name
the staging script as `Subject`; the rename names it as `Source` and the
requested name as `Destination`. Limits: a staging script left by a lost
connection stays listed until deleted, and another client could activate it
just before the rename, so `Created` for an inactive create cannot certify
the script was inactive when installed.

Without `VERSION` (no `RENAMESCRIPT`), the name is checked with `LISTSCRIPTS`
and then written directly: a listed name is refused before any write, and a
script another client creates between the two is overwritten.

Then `SETACTIVE` when the script is active. Once the script is stored under
its name the answer is `Ok(Created)` whatever activation does: an enterprise
user whose rule was saved expects "saved", never a failure that invites
saving again. Activation trouble adds a `WarningKind::FilterActivationIncomplete`
warning with the activation leg's classified `AccountError`:

| Activation | Warning says | Attached evidence |
|---|---|---|
| `NO` | the server refused activation | `Acknowledged` |
| refused locally before sending | activation was refused | none (a local refusal) |
| `BYE`, lost or timed-out connection, unreadable answer | activation could not be confirmed | `InFlight` |

Neither claims the script is inactive (a replaced script may keep its earlier
status). The account passes `InFlight` through
`ImapErrorContext::with_transmission_state`, and `sieve_account_error` lets
it override the `Acknowledged` a tagged `BYE` would read as; the same evidence
is on every unconfirmed `PUTSCRIPT`, `RENAMESCRIPT` and `SETACTIVE`
(`sieve::WriteOutcome`). An `OK (WARNINGS)` on `PUTSCRIPT` or `SETACTIVE` adds
a `WarningKind::ServerAdvisory`: a user-safe local summary, with the server's
text as user-safe `protocol_detail` when it sent any, the same compiler output
`filter_validate` would show the user about their own script. Warnings keep
wire order.

`filter_update` returns `Updated`. An empty patch returns before any I/O.
Otherwise the target is listed first and an unlisted one is
`NotFound(Filter)` with nothing written, so an update never recreates a
script observed absent (one deleted between the listing and the write is
still recreated, since ManageSieve has no conditional `PUTSCRIPT`).
`is_active: false` is `SETACTIVE ""`, which deactivates whichever script is
active, so it is sent only when a listing taken just before shows the target
active; another script activated in between is still turned off. Once the
body is stored the answer is `Ok(Updated)` with the same activation and
advisory warnings as create; an activation-only patch whose `SETACTIVE` fails
returns the error.
