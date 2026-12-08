# Push: Cloud Pub/Sub

This page covers Gmail push: subscription and its handle, the renewal lane,
unsubscribe, the process-wide mailbox watch registry, and what `close()` does
to the remote watch. Push is out of process. The crate owns only the
`users.watch` lifecycle; the consumer subscribes to the Pub/Sub topic, decodes
the notification and feeds the hint into the engine's `InvalidationSink`.

## Subscribing

`PubSubConfig` has a `topic` and an optional `label_ids` filter. Push is
opt-in: without `with_pubsub_config`, `push_subscribe` is
`AccountError::Unsupported`.

`push_subscribe` sends a command to the watch actor, which calls `users.watch`
and enters `Watched { history_id, expiration }` atomically. The handle is a
JSON envelope `{ topic, history_id, expiration, handle_id }`. Gmail can return
the same watch state to several subscribers on a quiet mailbox, so `handle_id`
is a process-local monotonic id that keeps each subscription removable on its
own.

Only `CursorScope::Account` can be pushed:

| Request | Answer |
|---|---|
| At least one account scope | One watch; every account entry succeeds, every other scope fails `Unsupported(PushSubscribe)` correlated to its scope |
| No account scope | `Ok` with no handle and no watch, every scope on the failed lane |
| Empty request, closed account, no topic configured | `Err`, before any scope is judged |
| `users.watch` fails | `Err`, so no scope is claimed |

An enterprise user expects unsupported folders shown as polled, not the
account's push reported broken. A deleted or expired Pub/Sub registration is
retryable and does not invalidate the history cursor (see
[errors.md](errors.md#translation-rules)).

## Handles

The handle keeps its JSON payload, and the actor keys live registrations by
the complete serialized value, not by `handle_id` alone. Handles are never
reserialized during removal. Envelopes without `handle_id` are still readable
for unsubscribe. The watch metadata also distinguishes registrations across
process-local counter reuse.

## Renewal lane

The account exposes one Registration lane when Pub/Sub is configured. The
actor owns handles, mailbox ownership and every server effect, but no timer or
failure damper: it publishes a due-time watch and accepts `Renew` commands.
The session waits for the due time, checks the engine's `PushGate`, asks the
actor to renew, and reports `Healthy` on success or ends `Failed` on any
classified error. The engine applies the five-minute failure backoff; a new
session scans immediately. Renewal is due one day before expiry, or after six days
when the watch has no expiry, with a five-minute floor.

- A terminal renewal error moves the actor to Unwatched. Retry, Reconcile and
  Engine errors keep the previous watch and keep it due now. Nothing is
  retried locally.
- The actor never races a watch request against shutdown or session stop:
  the request completes and `commit_watched` installs it or retires it with a
  best-effort stop. Dropping a session can't cancel that effect.
- Renewal compares the previous expiry with completion wall time; a gap is
  committed with the watch and drained as one account invalidation.
- After a terminal failure, a later subscribe compares the lapsed expiry,
  records any gap and sets `fresh`, so its next session reports `Healthy`
  without waiting days for renewal. An initial subscribe has neither signal.
- Sessions enforce one driver with `LaneLease`, report `Established` once
  coverage exists, and end `Stopped` on stop or shutdown. Health is engine
  state: the actor has no broadcast ring or replay latch.

## Unsubscribing

Subscribe, renewal, unsubscribe and close are actor messages or actor-owned
transitions, so no lifecycle state is assembled from separately locked fields.
A renewal can't recreate a watch after a successful stop, and teardown can't
stop a concurrent subscribe.

`push_unsubscribe` decodes the handle and:

| State | Effect |
|---|---|
| `Retired` (after close) | `Ok(())`, no wire call; `Retired` is absorbing |
| Other known handles remain | Removes the handle, no wire call |
| Unknown handle, known handles remain | No-op |
| Set empty, including a fresh process given a persisted handle | `users.stop`, through the registry |
| Stop fails for the last known handle | Handle re-inserted, `Watched` kept, so the engine can retry |
| Stop succeeds | `Unwatched` |

Several subscribers share one watch through the active-handle set; correctness
after restart doesn't depend on that set surviving.

## Mailbox watch registry

A Gmail watch belongs to the mailbox, not the instance that made it:
`users.watch` replaces any existing watch and `users.stop` stops whatever watch
the mailbox has. Two live instances for one mailbox share one remote watch,
and the engine's reopen creates exactly that pair. Uncoordinated, the old
instance's teardown would kill the replacement's watch and push would stay
dead until the next renewal, up to six days.

A process-wide `MailboxWatch`, found through a registry keyed by the profile
`MailboxAddress` and holding weak references (dead entries are pruned on
lookup), coordinates instances:

- **`holders`** counts actors in this process that own a live watch. An
  actor's `WatchOwnership` claims right after a successful `users.watch`
  (idempotently, so renewal re-enters harmlessly) and releases when the actor
  leaves `Watched` or `Renewing`, when a stop completes or is deferred, and on
  drop.
- **`exchange`**, an async mutex, serializes every `users.watch` and
  `users.stop` for the mailbox, and the claim is taken inside it, so a stop
  decided on a zero count can't reach Gmail after a watch the count missed.
- **`stop_exclusive`** is the only teardown path (unsubscribe, close, the
  refused-commit stop in `commit_watched`, handle-encode rollback). It sends
  `users.stop` only when no other holder exists; otherwise it skips the call
  and the claim passes to the other holder. An instance with no watch of its
  own defers to a live holder.

A watch nobody stops is cheap: it expires, and an unheard notification is
dropped. A watch stopped under a live listener silently kills push. Every
ambiguity, such as a late release or a second consumer in the process on
another topic, errs toward skipping the stop.

The registry is process-wide, not per `Net`. Hold and concurrency registries
are per `Net` because they model local policy, but the watch models remote
state: two accounts for one mailbox on different Nets are not independent at
Gmail, and a Net-scoped coordinator would let one stop the other's live watch.
The key is the address alone, so two mock backends reporting the same address
share a coordinator, which errs toward a skipped stop. If backend isolation
becomes a requirement, the key gains a remote-authority component.

The registry has two limits no scoping fixes:

- Instances in other processes are invisible, and `users.stop` can't name a
  watch, so cross-process teardown can stop a live watch until its next
  renewal.
- Two instances with different topics or label filters still replace each
  other's watch configuration.

## Close and the remote watch

`close()` makes a best-effort `users.stop` for a locally active watch, through
`stop_exclusive`, then clears the watch state; the local teardown is on
[account.md](account.md#closing-an-account). A stop failure is classified and
logged but can't keep a closing account alive. The stop needs the transport
that the detach releases, so it runs inside the close future, and a close
future dropped mid-stop leaves the Gmail watch running until it expires, up to
seven days; it can't be retried after a cancelled close.
