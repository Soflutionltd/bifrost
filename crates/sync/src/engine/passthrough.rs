//! Direct hydration and PIM calls with incarnation-attributed scope recovery.

use super::*;
use bifrost_types::AccountConveniences;
use tracing::Instrument as _;

/// Construct a passthrough operation as Interactive work. The engine's
/// account handle runs everything else as live work; a consumer calling
/// through this door is a user waiting, and the operation keeps that class in
/// `bifrost-net`'s admission ahead of the engine's own sync and backfill.
fn interactive<R>(construct: impl FnOnce() -> R) -> R {
    let _class = bifrost_types::WorkClass::Interactive.enter();
    construct()
}

/// Run one forwarded call on an already-resolved slot's current
/// incarnation, dispatching a failure's recovery advice to that same slot
/// under the generation that ran the call.
async fn call_on_slot<T>(
    slot: &AccountSlot,
    operation: &'static str,
    call: impl FnOnce(Arc<crate::types::Incarnation>) -> AccountFuture<Result<T, AccountError>>,
) -> Result<T, Error> {
    let incarnation = slot.current.load_full();
    let generation = incarnation.generation();
    async {
        let result = interactive(|| call(incarnation)).await;
        if let Some(error) = result.as_ref().err().cloned() {
            dispatch_direct_error(
                &slot.reopen_tx,
                &slot.shutdown,
                &slot.cursors,
                generation,
                &error,
            );
        }
        result.map_err(Error::Account)
    }
    .instrument(call_span(slot, operation))
    .await
}

impl SyncEngine {
    // ---------- hydration passthrough ----------
    //
    // The changes the engine publishes are projection-only: a live
    // `Change` carries `{ id, kind }`, and a walk page's
    // `Change::Inventory` carries the inventory projection (memberships,
    // fingerprint, threading headers), never message content. A consumer
    // that turns those signals into real rows therefore has to fetch
    // content out-of-band. The `Account` handle that can do
    // so lives behind the slot's `ArcSwap` and is otherwise private, so
    // the engine exposes this read-only passthrough cluster as the
    // consumer's single door to hydration.
    //
    // This is the consumer's direct door, not background sync work. Pausing
    // synchronization must still let an enterprise user open a message or send
    // a composed reply. Keep engine pause, admission and holds out of this path;
    // the caller owns retries and the provider transport still enforces limits.
    //
    // Two deliberate properties:
    //
    // - Every method resolves the handle through the current incarnation, i.e.
    //   `ArcSwap::load_full`, so a hydrate issued after a reopen runs
    //   against the freshly-installed connection, never a stale snapshot
    //   the consumer cached. This is the same discipline the spawned
    //   workers follow on their hot paths.
    // - Hydration is read-only, but the sibling direct passthroughs also
    //   expose writes. Those calls bypass the bulk mutation pipeline,
    //   engine pause, scheduler admission and engine throttle holds; the
    //   protocol client's transport controls still apply. Cursor and push
    //   driving stay engine-owned rather than exposing a raw account handle.
    //
    // The forwarded methods return `'static` streams / futures that
    // capture their own internal `Arc` clones, so they outlive the
    // short-lived handle resolved per call.

    // Opening a stale folder must schedule its repair immediately, just as
    // background sync does: enterprise users expect opening mail to refresh
    // the folder too. Preserve the original error and never replay the call.
    async fn direct_call<T>(
        &self,
        account_id: &AccountId,
        operation_name: &'static str,
        call: impl FnOnce(Arc<crate::types::Incarnation>) -> AccountFuture<Result<T, AccountError>>,
    ) -> Result<T, Error> {
        let slot = self.slot(account_id)?;
        call_on_slot(&slot, operation_name, call).await
    }

    /// A forwarded call that answers with a [`bifrost_types::Page`]: run it
    /// like [`Self::direct_call`] and announce a non-exhaustive page on the
    /// change stream of the attachment that SERVED the call.
    ///
    /// The slot is resolved once, before the provider await, and the warning
    /// is published through that same slot's delivery. Looking the slot up
    /// again by `AccountId` after the await would find a different attachment
    /// if the account was detached and attached anew meanwhile, and the
    /// replacement's stream would report a query it never ran. When the
    /// serving attachment's delivery has been closed by detach, the warning
    /// is dropped: it describes an attachment that is gone, and the returned
    /// `Page` still carries every signal. An in-slot `reattach` keeps the
    /// slot and its delivery, so a page from the retiring incarnation still
    /// warns on the account's (unchanged) stream, which is right: it is an
    /// incomplete page of that attachment.
    async fn direct_page<T>(
        &self,
        account_id: &AccountId,
        method: &'static str,
        call: impl FnOnce(
            Arc<crate::types::Incarnation>,
        ) -> AccountFuture<Result<bifrost_types::Page<T>, AccountError>>,
    ) -> Result<bifrost_types::Page<T>, Error> {
        let slot = self.slot(account_id)?;
        let page = call_on_slot(&slot, method, call).await?;
        Self::announce_page_loss(&slot.delivery, method, &page);
        Ok(page)
    }

    async fn direct_hydration<T: Send + 'static>(
        &self,
        account_id: &AccountId,
        operation_name: &'static str,
        operation: bifrost_types::AccountOperation,
        call: impl FnOnce(&dyn Account) -> AccountFuture<Result<T, AccountError>>,
    ) -> Result<T, Error> {
        self.direct_call(account_id, operation_name, |account| {
            let fence = account.hydration_fence();
            let protocol = account.protocol();
            let result = call(account.as_ref().as_ref());
            Box::pin(async move {
                tokio::select! {
                    biased;
                    () = fence.cancelled() => Err(AccountError::account_closed(operation, protocol)),
                    result = result => result,
                }
            })
        })
        .await
    }

    fn direct_stream<T: Send + 'static>(
        &self,
        account_id: &AccountId,
        operation_name: &'static str,
        call: impl FnOnce(Arc<crate::types::Incarnation>) -> AccountStream<SyncEvent<T>>,
        item_error: fn(&T) -> Option<&AccountError>,
    ) -> Result<AccountStream<SyncEvent<T>>, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let incarnation = slot.current.load_full();
        let generation = incarnation.generation();
        let span = call_span(&slot, operation_name);
        let stream = span.in_scope(|| interactive(|| call(incarnation)));
        // A retained consumer stream must not retain attachment resources after
        // detach. Upgrade only while dispatching synchronous best-effort advice.
        let slot = Arc::downgrade(&slot);
        let mut stream = stream.map(move |event| {
            if let Some(slot) = slot.upgrade() {
                match &event {
                    SyncEvent::Terminated(error) => {
                        dispatch_direct_error(
                            &slot.reopen_tx,
                            &slot.shutdown,
                            &slot.cursors,
                            generation,
                            error,
                        );
                    }
                    SyncEvent::Batch(batch) => {
                        for error in batch.items.iter().filter_map(item_error) {
                            dispatch_direct_error(
                                &slot.reopen_tx,
                                &slot.shutdown,
                                &slot.cursors,
                                generation,
                                error,
                            );
                        }
                    }
                    _ => {}
                }
            }
            event
        });
        Ok(Box::pin(futures::stream::poll_fn(move |cx| {
            let _entered = span.enter();
            stream.poll_next_unpin(cx)
        })))
    }

    /// Announce that a forwarded page came back non-exhaustive - a
    /// non-empty loss lane or `Page::truncated` - on the account's normal
    /// warning channel.
    ///
    /// `truncated` joins the guard for the same reason the lanes are in
    /// it: a result limit (a CardDAV gateway's 507 or overflow past the
    /// caller's limit) otherwise reads as an ordinary end of results, and
    /// an enterprise Outlook user searching the directory expects "there
    /// may be more results", not a silently short list. It warns even
    /// beside a `next_cursor`: the cut part has no continuation.
    ///
    /// This surfaces nothing the caller does not already hold - every
    /// signal rides out in the returned `Page`, and that copy stays the
    /// actionable one (it names the scopes and carries their classified
    /// errors). What it fixes is an asymmetry: an open-time skip is
    /// announced (`open_skipped_scopes` plus a log line) while a
    /// page-time skip was entirely silent, so a consumer had to know to
    /// look. A warning gives them a reason to.
    ///
    /// Deliberately an event rather than engine state. A page lane is
    /// true of ONE walk at ONE moment: there is no later point at which
    /// it can be said to have healed, so accumulating it would need an
    /// invented expiry, an invented dedupe key, and a cap. It would also
    /// be systematically incomplete - `search`, `search_messages` and
    /// `contacts_search` are not exposed by the engine at all, so an accessor that looked authoritative
    /// would report "no skips" while a direct `Account` call had just
    /// quarantined three scopes. A warning stream carries no such claim.
    ///
    /// The message counts; it never names ids. `failed_ids` holds native
    /// provider identifiers, which are not user-safe text.
    ///
    /// The target is the serving attachment's delivery, captured by
    /// [`SyncEngine::direct_page`]; never a fresh lookup by account id.
    fn announce_page_loss<T>(
        delivery: &crate::delivery::ChangeDelivery,
        method: &'static str,
        page: &bifrost_types::Page<T>,
    ) {
        if page.failed_ids.is_empty() && page.skipped_scopes.is_empty() && !page.truncated {
            return;
        }
        let mut parts = Vec::new();
        let mut actions = Vec::new();
        // Worded for any forwarded read, not only a search: a scheduled-send
        // listing can fail partway through an owner it did query, and a
        // skipped scope says nothing about whether it held any items.
        if !page.skipped_scopes.is_empty() {
            parts.push(format!(
                "could not fully read {} scope(s)",
                page.skipped_scopes.len()
            ));
            actions.push(
                "check Page::skipped_scopes for the affected scopes and their errors; \
                 keep previously known items for those scopes until a complete read \
                 confirms their absence",
            );
        }
        if !page.failed_ids.is_empty() {
            parts.push(format!(
                "{} resource(s) the provider could not return",
                page.failed_ids.len()
            ));
            actions.push("check Page::failed_ids for the resources that could not be returned");
        }
        if page.truncated {
            parts.push("a result limit was reached, so there may be more matches".to_owned());
            actions.push("Page::truncated is set; narrow the search to see what the limit cut");
        }
        let message = format!("{method} returned an incomplete page: {}", parts.join("; "));
        let next_action = actions.join("; ");
        let warning = bifrost_types::Warning::user_safe(
            bifrost_types::WarningKind::Engine(bifrost_types::EngineNotice::IncompletePage {
                skipped_scopes: page.skipped_scopes.len(),
                failed_ids: page.failed_ids.len(),
                truncated: page.truncated,
            }),
            message,
        )
        .with_next_action(bifrost_types::DiagnosticText::user_safe(next_action));
        delivery.publish_warning(EventScope::Account, warning);
    }

    /// Classify the membership and identity generation `id` was minted under.
    ///
    /// Forwards to [`Account::identity_generation`] on the current
    /// incarnation. Pure and synchronous: the classification comes from the
    /// id's own spelling, so a consumer can apply a
    /// [`bifrost_types::MembershipGeneration`] to rows it already holds, and
    /// check an edge write against the predicate it installed, without a
    /// provider round trip.
    pub fn identity_generation(
        &self,
        account_id: &AccountId,
        id: &bifrost_types::ObjectId,
    ) -> Result<
        Option<(
            bifrost_types::MembershipScope,
            bifrost_types::IdentityGeneration,
        )>,
        Error,
    > {
        let slot = self
            .accounts
            .get(account_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let incarnation = slot.current.load_full();
        let account: &dyn Account = incarnation.as_ref().as_ref();
        Ok(account.identity_generation(id))
    }

    /// Hydrate a stream of known ids at a chosen projection.
    ///
    /// Forwards to [`Account::get_stream`]. The input ids are streamed
    /// so a long fetch pass backpressures cleanly; per-item results flow
    /// through `ItemOutcome<HydratedObject>` (`Succeeded` / `Failed` /
    /// `Uncertain`) on the returned stream. This is the primary entry
    /// for turning a broadcast `Change` into real content.
    pub fn get_stream(
        &self,
        account_id: &AccountId,
        ids: AccountStream<bifrost_types::ObjectId>,
        projection: bifrost_types::Projection,
    ) -> Result<AccountStream<SyncEvent<ItemOutcome<bifrost_types::HydratedObject>>>, Error> {
        self.direct_stream(
            account_id,
            "get_stream",
            |account| {
                let fence = account.hydration_fence();
                let protocol = account.protocol();
                let stream = account.get_stream(ids, projection);
                Box::pin(futures::stream::unfold(
                    Some((stream, fence)),
                    move |state| async move {
                        let (mut stream, fence) = state?;
                        tokio::select! {
                            biased;
                            () = fence.cancelled() => Some((SyncEvent::Terminated(
                                AccountError::account_closed(
                                    bifrost_types::AccountOperation::Hydrate, protocol,
                                ),
                            ), None)),
                            event = stream.next() => event.map(|event| (event, Some((stream, fence)))),
                        }
                    },
                ))
            },
            |item| match item {
                ItemOutcome::Failed(failure) => Some(&failure.error),
                ItemOutcome::Uncertain(failure) => Some(&failure.error),
                ItemOutcome::Succeeded(_) => None,
            },
        )
    }

    /// Hydrate a single message at a specific projection level.
    ///
    /// Forwards to [`Account::message_hydrate`]. Prefer this over a
    /// one-id `get_stream` when the consumer wants a parsed `Message`
    /// rather than the raw projection envelope. Protocol errors surface
    /// as `Error::Account`; an unattached account yields
    /// `AccountNotAttached`.
    pub async fn message_hydrate(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
        projection: bifrost_types::HydrationProjection,
    ) -> Result<bifrost_types::Message, Error> {
        self.direct_hydration(
            account_id,
            "message_hydrate",
            bifrost_types::AccountOperation::HydrateMessage,
            |account| account.message_hydrate(message, projection),
        )
        .await
    }

    /// Hydrate every message in a thread.
    ///
    /// Forwards to [`Account::thread_hydrate`]. The protocol crate picks
    /// the threading primitive for its backend (JMAP `Thread/get`, IMAP
    /// `THREAD REFERENCES`, Gmail `threads.get`, Graph conversation API).
    pub async fn thread_hydrate(
        &self,
        account_id: &AccountId,
        thread: bifrost_types::ThreadId,
    ) -> Result<bifrost_types::ThreadHydration, Error> {
        self.direct_hydration(
            account_id,
            "thread_hydrate",
            bifrost_types::AccountOperation::HydrateThread,
            |account| account.thread_hydrate(thread),
        )
        .await
    }

    /// Open a message's assembled RFC822 octets for streaming download.
    ///
    /// Forwards to [`Account::open_raw_rfc822`]. Yields the verbatim
    /// server-assembled MIME bytes (never re-encoded), gated by
    /// `capabilities().pim_methods.open_raw_rfc822`; an account whose
    /// flag is false terminates the stream with `Unsupported`.
    pub fn open_raw_rfc822(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
    ) -> Result<AccountStream<SyncEvent<bytes::Bytes>>, Error> {
        self.direct_stream(
            account_id,
            "open_raw_rfc822",
            |account| account.open_raw_rfc822(message),
            |_| None,
        )
    }

    /// Open a blob for streaming download.
    ///
    /// Forwards to [`Account::open_blob`]. Used to pull attachment or
    /// inline-part bytes referenced by a hydrated object's `blobs`.
    pub fn open_blob(
        &self,
        account_id: &AccountId,
        handle: bifrost_types::BlobHandle,
    ) -> Result<AccountStream<SyncEvent<bytes::Bytes>>, Error> {
        self.direct_stream(
            account_id,
            "open_blob",
            |account| account.open_blob(handle),
            |_| None,
        )
    }

    /// Open a byte range of a blob for streaming download.
    ///
    /// Forwards to [`Account::open_blob_range`]. Errors with
    /// `Unsupported(OpenBlobRange)` on the stream where the blob's
    /// capability flag is false.
    pub fn open_blob_range(
        &self,
        account_id: &AccountId,
        handle: bifrost_types::BlobHandle,
        range: bifrost_types::ByteRange,
    ) -> Result<AccountStream<SyncEvent<bytes::Bytes>>, Error> {
        self.direct_stream(
            account_id,
            "open_blob_range",
            |account| account.open_blob_range(handle, range),
            |_| None,
        )
    }

    /// Host an over-limit attachment in the account's cloud drive and
    /// return a shareable link, in one call.
    ///
    /// Forwards to [`Account::host_attachment`]. Gated by
    /// `capabilities().pim_methods.host_attachment`; an account whose
    /// flag is false resolves the future with
    /// `Unsupported(HostAttachment)`. The synchronous incarnation
    /// resolution surfaces `AccountNotAttached` here, while the returned
    /// `AccountFuture` surfaces the trait's `AccountError` when awaited.
    pub fn host_attachment(
        &self,
        account_id: &AccountId,
        bytes: bytes::Bytes,
        meta: bifrost_types::CloudUploadMeta,
    ) -> Result<AccountFuture<Result<bifrost_types::HostedAttachment, AccountError>>, Error> {
        let slot = self
            .accounts
            .get(account_id)
            .map(|entry| Arc::clone(entry.value()))
            .ok_or_else(|| Error::AccountNotAttached(account_id.clone()))?;
        let incarnation = slot.current.load_full();
        let generation = incarnation.generation();
        let span = call_span(&slot, "host_attachment");
        let future = span.in_scope(|| interactive(|| incarnation.host_attachment(bytes, meta)));
        // A retained consumer future must not retain attachment resources
        // after detach, exactly as `direct_stream` does not.
        let slot = Arc::downgrade(&slot);
        Ok(Box::pin(
            async move {
                let result = future.await;
                if let (Some(error), Some(slot)) = (result.as_ref().err(), slot.upgrade()) {
                    dispatch_direct_error(
                        &slot.reopen_tx,
                        &slot.shutdown,
                        &slot.cursors,
                        generation,
                        error,
                    );
                }
                result
            }
            .instrument(span),
        ))
    }

    // ---------- mutation passthrough (direct) ----------
    //
    // The write-side companion to the read-only hydration cluster above:
    // the single-object conveniences, membership primitives, and
    // container CRUD a consumer needs to drive object-level mutations
    // against the live attached connection without holding the
    // engine-private `Arc<dyn Account>`. Like the read cluster, every
    // method resolves through the current incarnation (so a mutation issued after
    // a reopen runs against the freshly-installed connection, never a
    // stale snapshot the consumer cached) and forwards to the matching
    // `Account` method 1:1, dispatching scope restart advice without replay.
    //
    // These forward direct Account calls and deliberately bypass the
    // idempotency and read-back pipeline. RestartScope advice is sent to the
    // supervisor with the failing incarnation, while the error stays intact. The forwarded error's
    // recovery() describes the operation; leg_recovery() and partial_commit()
    // retain the failed leg and historical effects. That pipeline guards
    // the *volume* mutations (`bulk_set_flags`, `bulk_move`,
    // `bulk_destroy`), where a partial-apply replay across a retry would
    // corrupt state and the read-back guard earns its keep. A
    // single-object convenience carries no batch idempotency key and is
    // cheap to reissue, so routing it through the pipeline would buy
    // nothing. An unattached account yields `Error::AccountNotAttached`
    // up front; the forwarded `Account` future is `'static` and captures
    // its own `Arc` clones, so it outlives the short-lived handle
    // resolved per call.

    /// Toggle the starred / flagged bit on `target`. Forwards to
    /// [`AccountConveniences::set_starred`].
    pub async fn set_starred(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        starred: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_starred", |account| {
            account.set_starred(target, starred)
        })
        .await
    }

    /// Set or clear `target`'s read state. Forwards to
    /// [`AccountConveniences::set_read`].
    pub async fn set_read(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        is_read: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_read", |account| {
            account.set_read(target, is_read)
        })
        .await
    }

    /// Apply `label` to `target`. Forwards to [`AccountConveniences::apply_label`],
    /// which dispatches by `label.provenance` to the right primitive.
    pub async fn apply_label(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        label: bifrost_types::Label,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "apply_label", |account| {
            account.apply_label(target, label)
        })
        .await
    }

    /// Remove `label` from `target`. Forwards to
    /// [`AccountConveniences::remove_label`].
    pub async fn remove_label(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        label: bifrost_types::Label,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "remove_label", |account| {
            account.remove_label(target, label)
        })
        .await
    }

    /// Mark `message` as replied. Forwards to [`AccountConveniences::mark_replied`].
    pub async fn mark_replied(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "mark_replied", |account| {
            account.mark_replied(message)
        })
        .await
    }

    /// Mark `message` as forwarded. Forwards to
    /// [`AccountConveniences::mark_forwarded`].
    pub async fn mark_forwarded(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "mark_forwarded", |account| {
            account.mark_forwarded(message)
        })
        .await
    }

    /// Persist that an MDN (read receipt) was dispatched for `message`.
    /// Forwards to [`AccountConveniences::mark_mdn_sent`].
    pub async fn mark_mdn_sent(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "mark_mdn_sent", |account| {
            account.mark_mdn_sent(message)
        })
        .await
    }

    /// Move a thread between containers. Forwards to
    /// [`AccountConveniences::move_thread`]; the protocol crate composes the
    /// add-then-remove pair against its own `Arc`-shaped handle.
    pub async fn move_thread(
        &self,
        account_id: &AccountId,
        thread: bifrost_types::ThreadId,
        target: bifrost_types::ContainerId,
        source: Option<bifrost_types::ContainerId>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "move_thread", |account| {
            account.move_thread(thread, target, source)
        })
        .await
    }

    /// Move a thread to Trash, or delete-permanently if already in Trash.
    /// Forwards to [`AccountConveniences::delete_thread`].
    pub async fn delete_thread(
        &self,
        account_id: &AccountId,
        thread: bifrost_types::ThreadId,
        current: Option<bifrost_types::ContainerId>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "delete_thread", |account| {
            account.delete_thread(thread, current)
        })
        .await
    }

    /// Add `target` to `container`. Forwards to
    /// [`Account::add_to_container`].
    pub async fn add_to_container(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        container: bifrost_types::ContainerId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "add_to_container", |account| {
            account.add_to_container(target, container)
        })
        .await
    }

    /// Remove `target` from `container`. Forwards to
    /// [`Account::remove_from_container`]. Providers without a symmetric
    /// remove (Graph) surface `Unsupported(RemoveFromContainer)`.
    pub async fn remove_from_container(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        container: bifrost_types::ContainerId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "remove_from_container", |account| {
            account.remove_from_container(target, container)
        })
        .await
    }

    /// Set or clear `target`'s read state. The membership-primitive
    /// spelling; forwards to [`Account::set_is_read`].
    pub async fn set_is_read(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        is_read: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_is_read", |account| {
            account.set_is_read(target, is_read)
        })
        .await
    }

    /// Set or clear a single IMAP / JMAP keyword on `target`. Forwards to
    /// [`Account::set_keyword`].
    pub async fn set_keyword(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        keyword: bifrost_types::Flag,
        value: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_keyword", |account| {
            account.set_keyword(target, keyword, value)
        })
        .await
    }

    /// Set or clear membership in a Gmail-style label. Forwards to
    /// [`Account::set_label_membership`].
    pub async fn set_label_membership(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        label: bifrost_types::ContainerId,
        value: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_label_membership", |account| {
            account.set_label_membership(target, label, value)
        })
        .await
    }

    /// Set or clear a Graph category on `target`. Forwards to
    /// [`Account::set_category`].
    pub async fn set_category(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        category: String,
        value: bool,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_category", |account| {
            account.set_category(target, category, value)
        })
        .await
    }

    /// Set `target`'s importance to exactly `level`. Forwards to
    /// [`Account::set_importance`].
    pub async fn set_importance(
        &self,
        account_id: &AccountId,
        target: bifrost_types::MutationTarget,
        level: bifrost_types::Importance,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "set_importance", |account| {
            account.set_importance(target, level)
        })
        .await
    }

    /// Enumerate an account's containers (folders, labels, mailboxes).
    /// Forwards 1:1 to [`Account::containers_list`].
    ///
    /// The read companion to the container-mutation cluster below: like
    /// every passthrough it resolves through the current incarnation so a list
    /// issued after a `RestartAccount` reopen runs against the freshly
    /// installed connection, and yields `Error::AccountNotAttached` up
    /// front when no live slot exists. Read-only, so it does not pass
    /// through the idempotency / read-back pipeline.
    pub async fn containers_list(
        &self,
        account_id: &AccountId,
    ) -> Result<bifrost_types::ContainerList, Error> {
        self.direct_call(account_id, "containers_list", |account| {
            account.containers_list()
        })
        .await
    }

    /// Forwards to the account's provider category-definition surface.
    pub async fn category_definitions_list(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<bifrost_types::CategoryDefinition>, Error> {
        self.direct_call(account_id, "category_definitions_list", |account| {
            account.category_definitions_list()
        })
        .await
    }

    /// Forwards to the account's provider reaction-read surface.
    pub async fn message_reactions(
        &self,
        account_id: &AccountId,
        ids: &[bifrost_types::ObjectId],
    ) -> Result<
        bifrost_types::BatchOutcome<bifrost_types::MessageReactionState, bifrost_types::ObjectId>,
        Error,
    > {
        self.direct_call(account_id, "message_reactions", |account| {
            account.message_reactions(ids)
        })
        .await
    }

    /// Create a new container of `kind` named `name` under `parent`.
    /// Forwards to [`Account::container_create`]; returns the
    /// engine-facing id when the server identified the container. `style` carries an optional initial color
    /// (Gmail labels only; ignored by folder-shaped protocols).
    pub async fn container_create(
        &self,
        account_id: &AccountId,
        kind: bifrost_types::ContainerKind,
        name: String,
        parent: Option<bifrost_types::ContainerId>,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> Result<bifrost_types::Created<bifrost_types::ContainerId>, Error> {
        self.direct_call(account_id, "container_create", |account| {
            account.container_create(kind, name, parent, style)
        })
        .await
    }

    /// Rename a container. Forwards to [`Account::container_rename`].
    /// `style`, when `Some`, also recolors the container (Gmail labels
    /// only; ignored by folder-shaped protocols).
    pub async fn container_rename(
        &self,
        account_id: &AccountId,
        container: bifrost_types::ContainerId,
        name: String,
        style: Option<bifrost_types::ContainerStyle>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "container_rename", |account| {
            account.container_rename(container, name, style)
        })
        .await
    }

    /// Move a container under a new parent. Forwards to
    /// [`Account::container_move`].
    pub async fn container_move(
        &self,
        account_id: &AccountId,
        container: bifrost_types::ContainerId,
        new_parent: Option<bifrost_types::ContainerId>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "container_move", |account| {
            account.container_move(container, new_parent)
        })
        .await
    }

    /// Delete a container. Forwards to [`Account::container_delete`].
    pub async fn container_delete(
        &self,
        account_id: &AccountId,
        container: bifrost_types::ContainerId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "container_delete", |account| {
            account.container_delete(container)
        })
        .await
    }

    // ---------- compose passthrough (direct) ----------
    //
    // The send / draft / scheduled-send companion to the mutation
    // passthrough cluster above. Same discipline: every method resolves
    // through the current incarnation (so a compose issued after a reopen runs
    // against the freshly-installed connection), forwards 1:1 to the
    // matching `Account` method, invents no new semantics, and bails
    // `AccountNotAttached` up front. The forwarded `Account` future is
    // `'static` and captures its own `Arc` clones, so it outlives the
    // short-lived handle resolved per call. Capability refusals
    // (`scheduled_send` on `SendRequest::scheduled`, `send_as`) stay in the protocol crate exactly as the direct
    // call would; a consumer reads `account_capabilities` below to decide
    // whether to dispatch before paying the round trip. The doors over a
    // send already queued (cancel, reschedule, the listing) map to no flag:
    // they answer for the account that queued the send.

    /// Send an RFC 5322 message. Forwards to [`Account::send_message`].
    pub async fn send_message(
        &self,
        account_id: &AccountId,
        request: bifrost_types::SendRequest,
    ) -> Result<bifrost_types::SendReceipt, Error> {
        self.direct_call(account_id, "send_message", |account| {
            account.send_message(request)
        })
        .await
    }

    /// Send pre-assembled RFC 5322 / RFC 8098 octets verbatim. Forwards to
    /// [`Account::send_raw_message`]; the MDN submission lane.
    pub async fn send_raw_message(
        &self,
        account_id: &AccountId,
        raw: bytes::Bytes,
        save_to_sent: Option<bool>,
    ) -> Result<bifrost_types::SendReceipt, Error> {
        self.direct_call(account_id, "send_raw_message", |account| {
            account.send_raw_message(raw, save_to_sent)
        })
        .await
    }

    /// Create a new draft. Forwards to [`Account::draft_create`].
    pub async fn draft_create(
        &self,
        account_id: &AccountId,
        patch: bifrost_types::DraftPatch,
    ) -> Result<bifrost_types::Created<bifrost_types::DraftHandle>, Error> {
        self.direct_call(account_id, "draft_create", |account| {
            account.draft_create(patch)
        })
        .await
    }

    /// Update an existing draft. Forwards to [`Account::draft_update`]; the
    /// caller adopts the returned handle before touching the draft again.
    pub async fn draft_update(
        &self,
        account_id: &AccountId,
        draft: bifrost_types::DraftHandle,
        edit: bifrost_types::DraftEdit,
    ) -> Result<bifrost_types::DraftUpdated, Error> {
        self.direct_call(account_id, "draft_update", |account| {
            account.draft_update(draft, edit)
        })
        .await
    }

    /// Discard (delete) a draft without sending. Forwards to
    /// [`Account::draft_discard`].
    pub async fn draft_discard(
        &self,
        account_id: &AccountId,
        draft: bifrost_types::DraftHandle,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "draft_discard", |account| {
            account.draft_discard(draft)
        })
        .await
    }

    /// Convert a draft into a sent message. Forwards to
    /// [`Account::draft_send`].
    pub async fn draft_send(
        &self,
        account_id: &AccountId,
        draft: bifrost_types::DraftHandle,
        save_to_sent: Option<bool>,
        scheduled: Option<std::time::SystemTime>,
        origination_date: Option<std::time::SystemTime>,
    ) -> Result<bifrost_types::SendReceipt, Error> {
        self.direct_call(account_id, "draft_send", |account| {
            account.draft_send(draft, save_to_sent, scheduled, origination_date)
        })
        .await
    }

    /// Cancel a previously scheduled send. Forwards to
    /// [`Account::cancel_scheduled_send`]. Not gated by
    /// `capabilities().pim_methods.scheduled_send`.
    pub async fn cancel_scheduled_send(
        &self,
        account_id: &AccountId,
        handle: bifrost_types::ScheduledSendHandle,
    ) -> Result<bifrost_types::CancelSendReceipt, Error> {
        self.direct_call(account_id, "cancel_scheduled_send", |account| {
            account.cancel_scheduled_send(handle)
        })
        .await
    }

    /// Release a scheduled-send claim after the user accepts the unknown send
    /// outcome. Forwards to [`Account::abandon_scheduled_send_claim`].
    pub async fn abandon_scheduled_send_claim(
        &self,
        account_id: &AccountId,
        message: bifrost_types::ObjectId,
    ) -> Result<bool, Error> {
        self.direct_call(account_id, "abandon_scheduled_send_claim", |account| {
            account.abandon_scheduled_send_claim(message)
        })
        .await
    }

    /// Reschedule a previously scheduled send to a new instant. Forwards
    /// to [`Account::reschedule_send`]; returns the (possibly new)
    /// scheduled-send handle.
    pub async fn reschedule_send(
        &self,
        account_id: &AccountId,
        handle: bifrost_types::ScheduledSendHandle,
        scheduled: std::time::SystemTime,
    ) -> Result<bifrost_types::ScheduledSendHandle, Error> {
        self.direct_call(account_id, "reschedule_send", |account| {
            account.reschedule_send(handle, scheduled)
        })
        .await
    }

    /// List the sends the account still holds queued, with the handles
    /// [`Self::cancel_scheduled_send`] and [`Self::reschedule_send`] accept.
    /// Forwards to [`Account::scheduled_sends_list`]; a provider with no
    /// listing answers `Unsupported(ScheduledSendsList)`.
    ///
    /// A page with a skipped owner (a shared mailbox whose queue could not
    /// be read) warns on the change stream like every forwarded page: an
    /// Outlook user looking at the outbox expects to be told it is partial,
    /// and the consumer keeps the sends it knew for that owner rather than
    /// clearing them.
    pub async fn scheduled_sends_list(
        &self,
        account_id: &AccountId,
    ) -> Result<bifrost_types::Page<bifrost_types::ScheduledSend>, Error> {
        self.direct_page(account_id, "scheduled_sends_list", |account| {
            account.scheduled_sends_list()
        })
        .await
    }

    // ---------- contact passthrough (direct) ----------
    //
    // The contact companion to the container / compose passthrough
    // clusters above. Same discipline: every method resolves through
    // the current incarnation (so a call issued after a `RestartAccount` reopen
    // runs against the freshly-installed connection, never a stale
    // snapshot the consumer cached), forwards to the matching
    // `Account` method, dispatches scope restart advice, and yields
    // `Error::AccountNotAttached` up front when no live slot exists. The
    // forwarded `Account` future is `'static` and captures its own `Arc`
    // clones, so it outlives the short-lived handle resolved per call.
    // The address-book / contact reads are read-only, and the single
    // contact mutations are forwarded direct account operations, so - like the
    // container / compose clusters - they deliberately bypass the
    // idempotency / read-back / recovery pipeline that guards the volume
    // mutations. The forwarded error's recovery() describes the operation;
    // leg_recovery() and partial_commit() retain its leaf and effects.
    // Capability gating (`pim_methods.directory_search`, etc.)
    // stays in the protocol crate; a consumer reads `account_capabilities`
    // to decide whether to dispatch before paying the round trip.

    /// List an account's address books / contact folders. Forwards 1:1 to
    /// [`Account::address_books_list`].
    pub async fn address_books_list(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<bifrost_types::AddressBook>, Error> {
        self.direct_call(account_id, "address_books_list", |account| {
            account.address_books_list()
        })
        .await
    }

    /// List contacts, optionally scoped to one address book, resuming from
    /// a prior `Page::next_cursor`. Forwards to [`Account::contacts_list`].
    pub async fn contacts_list(
        &self,
        account_id: &AccountId,
        address_book: Option<bifrost_types::AddressBookId>,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> Result<bifrost_types::Page<bifrost_types::ContactCard>, Error> {
        self.direct_page(account_id, "contacts_list", |account| {
            account.contacts_list(address_book, page_cursor)
        })
        .await
    }

    /// Fetch one contact card by engine-facing id. Forwards to
    /// [`Account::contact_get`].
    pub async fn contact_get(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactId,
    ) -> Result<bifrost_types::ContactCard, Error> {
        self.direct_call(account_id, "contact_get", |account| {
            account.contact_get(contact)
        })
        .await
    }

    /// Create one contact card. Forwards to [`Account::contact_create`].
    pub async fn contact_create(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactCreate,
    ) -> Result<bifrost_types::Created<bifrost_types::ContactId>, Error> {
        self.direct_call(account_id, "contact_create", |account| {
            account.contact_create(contact)
        })
        .await
    }

    /// Preview a contact create without writing. Forwards to
    /// [`Account::contact_create_preflight`].
    pub async fn contact_create_preflight(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactCreate,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "contact_create_preflight", |account| {
            account.contact_create_preflight(contact)
        })
        .await
    }

    /// Partially update one contact card. Forwards to
    /// [`Account::contact_update`].
    pub async fn contact_update(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactId,
        patch: bifrost_types::ContactPatch,
    ) -> Result<bifrost_types::ContactUpdated, Error> {
        self.direct_call(account_id, "contact_update", |account| {
            account.contact_update(contact, patch)
        })
        .await
    }

    /// Delete one contact card. Forwards to [`Account::contact_delete`].
    pub async fn contact_delete(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "contact_delete", |account| {
            account.contact_delete(contact)
        })
        .await
    }

    /// Delete with the caller's optional version, forwarded unchanged.
    pub async fn contact_delete_if_version(
        &self,
        account_id: &AccountId,
        contact: bifrost_types::ContactId,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "contact_delete_if_version", |account| {
            account.contact_delete_if_version(contact, expected_version)
        })
        .await
    }

    /// List an account's calendars. Forwards 1:1 to
    /// [`Account::calendars_list`].
    pub async fn calendars_list(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<bifrost_types::Calendar>, Error> {
        self.direct_call(account_id, "calendars_list", |account| {
            account.calendars_list()
        })
        .await
    }

    /// List events in a provider-side time range. Forwards to
    /// [`Account::events_in_range`].
    pub async fn events_in_range(
        &self,
        account_id: &AccountId,
        range: bifrost_types::EventRange,
    ) -> Result<bifrost_types::Page<bifrost_types::CalendarEvent>, Error> {
        self.direct_page(account_id, "events_in_range", |account| {
            account.events_in_range(range)
        })
        .await
    }

    /// Fetch one event by engine-facing id. Forwards to
    /// [`Account::event_get`].
    pub async fn event_get(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
    ) -> Result<bifrost_types::CalendarEvent, Error> {
        self.direct_call(account_id, "event_get", |account| account.event_get(event))
            .await
    }

    /// Create one event. Forwards to [`Account::event_create`].
    pub async fn event_create(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventCreate,
    ) -> Result<bifrost_types::Created<bifrost_types::EventId>, Error> {
        self.direct_call(account_id, "event_create", |account| {
            account.event_create(event)
        })
        .await
    }

    /// Partially update one event. Forwards to [`Account::event_update`].
    pub async fn event_update(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
        patch: bifrost_types::EventPatch,
    ) -> Result<bifrost_types::EventUpdated, Error> {
        self.direct_call(account_id, "event_update", |account| {
            account.event_update(event, patch)
        })
        .await
    }

    /// Respond to an invitation. Forwards to [`Account::event_rsvp`].
    pub async fn event_rsvp(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
        status: bifrost_types::RsvpStatus,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "event_rsvp", |account| {
            account.event_rsvp(event, status)
        })
        .await
    }

    /// Respond with the caller's optional version, forwarded unchanged.
    pub async fn event_rsvp_if_version(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
        status: bifrost_types::RsvpStatus,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "event_rsvp_if_version", |account| {
            account.event_rsvp_if_version(event, status, expected_version)
        })
        .await
    }

    /// Search events. Forwards to [`Account::event_search`].
    pub async fn event_search(
        &self,
        account_id: &AccountId,
        request: bifrost_types::EventSearchRequest,
    ) -> Result<bifrost_types::Page<bifrost_types::CalendarEvent>, Error> {
        self.direct_page(account_id, "event_search", |account| {
            account.event_search(request)
        })
        .await
    }

    /// Delete one calendar event. Forwards to [`Account::event_delete`].
    pub async fn event_delete(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "event_delete", |account| {
            account.event_delete(event)
        })
        .await
    }

    /// Delete with the caller's optional version, forwarded unchanged.
    pub async fn event_delete_if_version(
        &self,
        account_id: &AccountId,
        event: bifrost_types::EventId,
        expected_version: Option<bifrost_types::ServerVersion>,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "event_delete_if_version", |account| {
            account.event_delete_if_version(event, expected_version)
        })
        .await
    }

    /// Search the organization directory (Global Address List). Forwards
    /// to [`Account::directory_search`]; gated by
    /// `capabilities().pim_methods.directory_search` at the protocol layer.
    /// The argument order mirrors the trait: `(query, limit, page_cursor)`.
    pub async fn directory_search(
        &self,
        account_id: &AccountId,
        query: String,
        limit: Option<u32>,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> Result<bifrost_types::Page<bifrost_types::DirectoryCard>, Error> {
        self.direct_page(account_id, "directory_search", |account| {
            account.directory_search(query, limit, page_cursor)
        })
        .await
    }

    /// List the mail-enabled organization-directory groups the account's
    /// mailbox belongs to. Forwards 1:1 to
    /// [`Account::directory_groups_list`]; gated by
    /// `capabilities().pim_methods.directory_groups_list` at the protocol
    /// layer.
    pub async fn directory_groups_list(
        &self,
        account_id: &AccountId,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> Result<bifrost_types::Page<bifrost_types::DirectoryGroup>, Error> {
        self.direct_page(account_id, "directory_groups_list", |account| {
            account.directory_groups_list(page_cursor)
        })
        .await
    }

    /// Expand one directory group to its user members (transitive,
    /// provider-side). Forwards 1:1 to
    /// [`Account::directory_group_expand`]; gated by
    /// `capabilities().pim_methods.directory_group_expand` at the
    /// protocol layer.
    pub async fn directory_group_expand(
        &self,
        account_id: &AccountId,
        group: bifrost_types::DirectoryGroupId,
        page_cursor: Option<bifrost_types::PageCursor>,
    ) -> Result<bifrost_types::Page<bifrost_types::DirectoryGroupMember>, Error> {
        self.direct_page(account_id, "directory_group_expand", |account| {
            account.directory_group_expand(group, page_cursor)
        })
        .await
    }

    /// List an account's server-side filter rules or scripts. Forwards
    /// 1:1 to [`Account::filters_list`]; the supported model is
    /// advertised through `capabilities().filter_rule_shape` and
    /// per-method support through `capabilities().pim_methods`.
    pub async fn filters_list(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<bifrost_types::ServerFilter>, Error> {
        self.direct_call(account_id, "filters_list", |account| account.filters_list())
            .await
    }

    /// Create one server-side filter rule or script. Forwards to
    /// [`Account::filter_create`].
    pub async fn filter_create(
        &self,
        account_id: &AccountId,
        filter: bifrost_types::ServerFilterCreate,
    ) -> Result<bifrost_types::Created<bifrost_types::ServerFilterId>, Error> {
        self.direct_call(account_id, "filter_create", |account| {
            account.filter_create(filter)
        })
        .await
    }

    /// Partially update one server-side filter rule or script. Forwards
    /// to [`Account::filter_update`].
    pub async fn filter_update(
        &self,
        account_id: &AccountId,
        filter: bifrost_types::ServerFilterId,
        patch: bifrost_types::ServerFilterPatch,
    ) -> Result<bifrost_types::Updated, Error> {
        self.direct_call(account_id, "filter_update", |account| {
            account.filter_update(filter, patch)
        })
        .await
    }

    /// Delete one server-side filter rule or script. Forwards to
    /// [`Account::filter_delete`].
    pub async fn filter_delete(
        &self,
        account_id: &AccountId,
        filter: bifrost_types::ServerFilterId,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "filter_delete", |account| {
            account.filter_delete(filter)
        })
        .await
    }

    /// Validate a server-side filter payload without storing it. Forwards
    /// to [`Account::filter_validate`].
    pub async fn filter_validate(
        &self,
        account_id: &AccountId,
        filter: bifrost_types::ServerFilterCreate,
    ) -> Result<bifrost_types::FilterValidation, Error> {
        self.direct_call(account_id, "filter_validate", |account| {
            account.filter_validate(filter)
        })
        .await
    }

    /// List the account's sending identities. Forwards 1:1 to
    /// [`Account::identities_list`]; per-method support is advertised
    /// through `capabilities().pim_methods`.
    pub async fn identities_list(
        &self,
        account_id: &AccountId,
    ) -> Result<Vec<bifrost_types::Identity>, Error> {
        self.direct_call(account_id, "identities_list", |account| {
            account.identities_list()
        })
        .await
    }

    /// Partially update one sending identity. Forwards to
    /// [`Account::identity_update`].
    pub async fn identity_update(
        &self,
        account_id: &AccountId,
        identity: bifrost_types::IdentityId,
        patch: bifrost_types::IdentityPatch,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "identity_update", |account| {
            account.identity_update(identity, patch)
        })
        .await
    }

    /// Read the vacation responder config, when supported. Forwards to
    /// [`Account::vacation_get`].
    pub async fn vacation_get(
        &self,
        account_id: &AccountId,
    ) -> Result<Option<bifrost_types::VacationConfig>, Error> {
        self.direct_call(account_id, "vacation_get", |account| account.vacation_get())
            .await
    }

    /// Replace the vacation responder config. Forwards to
    /// [`Account::vacation_set`].
    pub async fn vacation_set(
        &self,
        account_id: &AccountId,
        config: bifrost_types::VacationConfig,
    ) -> Result<(), Error> {
        self.direct_call(account_id, "vacation_set", |account| {
            account.vacation_set(config)
        })
        .await
    }

    /// Read the storage quota readout, when supported. Forwards to
    /// [`Account::quota_get`].
    pub async fn quota_get(
        &self,
        account_id: &AccountId,
    ) -> Result<Option<bifrost_types::QuotaInfo>, Error> {
        self.direct_call(account_id, "quota_get", |account| account.quota_get())
            .await
    }
}

fn dispatch_direct_error(
    requests: &mpsc::Sender<SupervisorRequest>,
    shutdown: &CancellationToken,
    cursors: &crate::cursor::CursorRegistry,
    generation: crate::types::AccountGeneration,
    error: &AccountError,
) {
    if let RecoveryClass::Engine(EngineDirective::RestartScope(scope)) = error.recovery() {
        let request = ReopenRequest::Recovery {
            scope: Some(scope.clone()),
            error: error.clone(),
            stamp: Stamp::at_receipt(generation, cursors, Some(scope), error),
        };
        if !shutdown.is_cancelled() {
            // Opening mail must return its error even when recovery is busy.
            // A folder that restarted while this advice queued keeps its cursor.
            // Advice is best-effort: the sync lane observes the same stale
            // scope and requests recovery if this bounded channel is full.
            let _ = requests.try_send(request.into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn restored_scope_direct_restart_advice_carries_the_cursor_seen_on_receipt() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
            bifrost_types::StateCause::CursorInvalid {
                scope: scope.clone(),
            },
        ))
        .try_build()
        .expect("cursor invalid error");
        let generation = crate::types::Incarnation::initial_generation();
        let (tx, mut rx) = mpsc::channel(1);
        let shutdown = CancellationToken::new();
        let cursors = crate::cursor::CursorRegistry::new();
        assert!(cursors.put(crate::test_common::cursor_for(&scope, b"old")));
        let received = Stamp::at_receipt(generation, &cursors, Some(&scope), &error);
        dispatch_direct_error(&tx, &shutdown, &cursors, generation, &error);
        cursors.delete(&scope);
        assert!(cursors.put(crate::test_common::cursor_for(&scope, b"new")));
        let request = rx.try_recv().expect("immediate scope recovery");
        let SupervisorRequest::Worker(ReopenRequest::Recovery {
            scope: found,
            stamp,
            error: found_error,
        }) = request
        else {
            panic!("scope recovery request");
        };
        assert_eq!(found.as_ref(), Some(&scope));
        assert!(matches!(stamp, Stamp::Scope { .. }));
        assert_eq!(stamp, received);
        assert_ne!(
            stamp,
            Stamp::at_receipt(generation, &cursors, Some(&scope), &error)
        );
        assert_eq!(found_error.recovery(), error.recovery());
        shutdown.cancel();
        dispatch_direct_error(&tx, &shutdown, &cursors, generation, &error);
        assert!(rx.try_recv().is_err(), "detach cancels advice delivery");
    }

    #[tokio::test]
    async fn direct_restart_advice_does_not_wait_for_a_full_channel() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
            bifrost_types::StateCause::CursorInvalid {
                scope: scope.clone(),
            },
        ))
        .try_build()
        .expect("cursor invalid error");
        let generation = crate::types::Incarnation::initial_generation();
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(ReopenRequest::ScopeCreated { scope }.into())
            .expect("fill channel");
        let shutdown = CancellationToken::new();
        let cursors = crate::cursor::CursorRegistry::new();
        dispatch_direct_error(&tx, &shutdown, &cursors, generation, &error);
        assert!(matches!(
            rx.try_recv(),
            Ok(SupervisorRequest::Worker(
                ReopenRequest::ScopeCreated { .. }
            ))
        ));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn retained_direct_stream_keeps_call_span_and_releases_detached_slot() {
        // With only one registered dispatcher, tracing registers new callsites
        // against the calling thread's default. Keep a second dispatcher alive
        // so parallel tests without a subscriber cannot cache a disabled span.
        let _other_dispatch = tracing::Dispatch::new(tracing_subscriber::registry());
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
        let account = Arc::new(crate::test_common::StubAccount::new(Vec::new()));
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let account_id = AccountId("retained-stream".into());
        let factory = Arc::new(crate::test_common::StubFactory::queue(vec![account]));
        engine
            .attach(account_id.clone(), factory)
            .await
            .expect("attach");
        let weak = {
            let slot = engine.accounts.get(&account_id).expect("attached slot");
            Arc::downgrade(slot.value())
        };
        let consumer = tracing::info_span!("consumer");
        let mut stream = consumer.in_scope(|| {
            engine
                .direct_stream::<u8>(
                    &account_id,
                    "get_stream",
                    |_| {
                        let call = tracing::Span::current();
                        assert_eq!(
                            call.metadata().expect("provider construction span").name(),
                            "bifrost.sync.call"
                        );
                        Box::pin(futures::stream::poll_fn(move |_| {
                            assert_eq!(tracing::Span::current().id(), call.id());
                            std::task::Poll::Pending
                        }))
                    },
                    |_| None,
                )
                .expect("direct stream")
        });
        assert!(futures::poll!(stream.next()).is_pending());
        assert!(tracing::Span::current().id().is_none());
        engine.detach(&account_id).await.expect("detach");
        assert!(
            weak.upgrade().is_none(),
            "consumer stream must release the slot"
        );
        drop(stream);
    }

    #[tokio::test]
    async fn event_delete_forwards_account_error() {
        let account = Arc::new(crate::test_common::StubAccount::new(Vec::new()));
        let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine");
        let account_id = AccountId("event-delete".to_owned());
        let factory = Arc::new(crate::test_common::StubFactory::queue(vec![Arc::clone(
            &account,
        )]));
        engine
            .attach(account_id.clone(), factory)
            .await
            .expect("attach");

        let error = engine
            .event_delete(&account_id, bifrost_types::EventId("event".to_owned()))
            .await
            .expect_err("stub event delete is unsupported");
        let Error::Account(error) = error else {
            panic!("expected the account error to be forwarded");
        };
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(
                bifrost_types::AccountOperation::EventDelete
            )
        );

        engine.detach(&account_id).await.expect("detach");
    }
}
