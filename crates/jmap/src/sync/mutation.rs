use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use bifrost_types::{
    AccountOperation, AccountStream, Batch, BatchFailure, BatchSuccess, BulkMutationOutcome,
    BulkMutationStream, ErrorScope, FlagOp, ItemOutcome, MembershipScope, MutationSuccess,
    ObjectId, PageBoundary, SyncEvent,
};
use futures::StreamExt;

use crate::email::{EmailId, EmailPatch, EmailSet};
use crate::mailbox::MailboxId;

use super::mail_set::{BulkDispatch, Eligibility, EligibilityEvent, classify_set_response};

type MailAccount = super::registry::Slot;

pub(crate) fn set_flags(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    targets: AccountStream<ObjectId>,
    bulk: BulkDispatch,
    op: FlagOp,
) -> BulkMutationStream {
    if let Err(error) = op.validate_for_account(bifrost_types::Protocol::Jmap) {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    if let Some(error) = super::mail_set::reserved_flag_refusal(&op, AccountOperation::UpdateFlags)
    {
        return Box::pin(futures::stream::once(async move {
            SyncEvent::Terminated(error)
        }));
    }
    // `validate_for_account` has already rejected every empty additive,
    // subtractive, and wholly empty patch operation, so no no-op flag
    // mutation reaches the routing match below.
    match &op {
        FlagOp::Add(_) | FlagOp::Remove(_) | FlagOp::Set(_) | FlagOp::Patch { .. } => {
            mutation_stream(foreign_mail, targets, bulk, MutationKind::Flags(op))
        }
        _ => Box::pin(async_stream::stream! {
            yield super::error::terminated_unsupported(
                AccountOperation::UpdateFlags,
                None,
                bifrost_types::UnsupportedReason::FlagOperation,
                "JMAP does not support this FlagOp variant",
            );
        }),
    }
}

pub(crate) fn move_to(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    targets: AccountStream<ObjectId>,
    bulk: BulkDispatch,
    destination: MembershipScope,
) -> BulkMutationStream {
    let kind = match destination {
        MembershipScope::Mailbox(mailbox) => MutationKind::Move(MailboxId::new(mailbox.0)),
        _ => {
            return Box::pin(async_stream::stream! {
                yield super::error::terminated(super::error::unsupported_error(
                    bifrost_types::AccountOperation::BulkMove,
                    None,
                    bifrost_types::UnsupportedReason::RequestShape,
                    "JMAP bulk_move only supports MembershipScope::Mailbox",
                ));
            });
        }
    };
    mutation_stream(foreign_mail, targets, bulk, kind)
}

pub(crate) fn destroy(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    targets: AccountStream<ObjectId>,
    bulk: BulkDispatch,
) -> BulkMutationStream {
    mutation_stream(foreign_mail, targets, bulk, MutationKind::Destroy)
}

// RFC 8620 Section 5.3 requires a mismatching ifInState to reject the
// entire /set without changes. The token is for (accountId, object type),
// not an object's ETag or a queryState. Never refresh a caller's token.
// https://www.rfc-editor.org/rfc/rfc8620.html#section-5.3
// RFC 9610 Section 3.5 (ContactCard/set) and calendars draft-26 Section
// 5.9 (CalendarEvent/set) explicitly adopt this standard /set contract:
// https://www.rfc-editor.org/rfc/rfc9610.html#section-3.5
// https://datatracker.ietf.org/doc/html/draft-ietf-jmap-calendars-26#section-5.9
pub(super) fn caller_state<'a>(
    version: Option<&'a bifrost_types::ServerVersion>,
    operation: AccountOperation,
    account_id: &str,
) -> Result<Option<&'a str>, bifrost_types::AccountError> {
    version
        .map(|version| version.expected_jmap_state(account_id, operation))
        .transpose()
}

pub(super) fn versioned_stream(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    targets: AccountStream<bifrost_types::MailMutationTarget>,
    bulk: BulkDispatch,
    kind: MutationKind,
) -> BulkMutationStream {
    let mail = foreign_mail.primary.clone();
    let limits = mail.limits;

    Box::pin(async_stream::stream! {
        // RFC 8620 Section 5.3 guards the entire Email/set. Submitting each
        // target separately would let the first success invalidate siblings
        // carrying the same caller state. Group by owner AND caller state,
        // within the advertised object limit, without advancing caller tokens.
        // ready_chunks flushes when input is pending, so a live producer does
        // not have to fill the limit before seeing a result.
        let mut chunks = std::pin::pin!(targets.take_until(bulk.stop.stopped()).ready_chunks(super::capabilities::set_batch_size(limits.max_objects_in_set.get())));
        while let Some(chunk) = chunks.next().await {
            if bulk.stop.is_stopped() {
                yield local_batch(chunk.into_iter().map(|target| BulkMutationOutcome::StoppedBeforeDispatch(target.id)).collect());
                break;
            }
            let mut groups: Vec<(String, Option<String>, Vec<ObjectId>)> = Vec::new();
            let mut rejected = Vec::new();
            for target in chunk {
                let Some(owner) = foreign_mail.object(&target.id.0).map(|slot| slot.id_str().to_owned()) else {
                    rejected.push(departed_outcome(&kind, target.id));
                    continue;
                };
                let validation = if let MutationKind::Flags(op) = &kind {
                    op.validate_for_account(bifrost_types::Protocol::Jmap).and_then(|()| {
                        super::mail_set::reserved_flag_refusal(op, AccountOperation::UpdateFlags)
                            .map_or(Ok(()), Err)
                    })
                } else {
                    Ok(())
                };
                let expected = validation.and_then(|()| {
                    caller_state(target.expected_version.as_ref(), operation_for_kind(&kind), &owner)
                        .map(|state| state.map(str::to_owned))
                });
                let expected = match expected {
                    Ok(expected) => expected,
                    Err(error) => {
                        rejected.push(ItemOutcome::Failed(BatchFailure::new(
                            target.id, error,
                        )));
                        continue;
                    }
                };
                if let Some(outcome) = destination_rejection(&kind, &target.id) {
                    rejected.push(outcome);
                    continue;
                }
                if let Some((_, _, ids)) = groups.iter_mut().find(|(account, state, _)| {
                    account == &owner && state == &expected
                }) {
                    ids.push(target.id);
                } else {
                    groups.push((owner, expected, vec![target.id]));
                }
            }
            if !rejected.is_empty() {
                yield local_batch(rejected.into_iter().map(BulkMutationOutcome::Outcome).collect());
            }
            let mut groups = groups.into_iter();
            while let Some((account_id, expected, ids)) = groups.next() {
                let owner = foreign_mail.slot_by_id(&crate::core::id::AccountId::new(&account_id)).expect("buffered account is registered");
                let mut events = apply_batch_stream(owner, &kind, ids, expected.as_deref(), &bulk);
                while let Some(event) = events.next().await {
                    if matches!(event, SyncEvent::Terminated(_)) {
                        if bulk.stop.is_stopped() {
                            let stopped = groups.flat_map(|(_, _, ids)| ids).map(BulkMutationOutcome::StoppedBeforeDispatch).collect::<Vec<_>>();
                            if !stopped.is_empty() {
                                yield local_batch(stopped);
                            }
                        }
                        yield event;
                        return;
                    }
                    yield event;
                }
            }
        }
        yield SyncEvent::Done(None);
    })
}

#[derive(Clone)]
pub(super) enum MutationKind {
    Flags(FlagOp),
    Move(MailboxId),
    Destroy,
}

fn operation_for_kind(kind: &MutationKind) -> AccountOperation {
    match kind {
        MutationKind::Flags(_) => AccountOperation::UpdateFlags,
        MutationKind::Move(_) => AccountOperation::BulkMove,
        MutationKind::Destroy => AccountOperation::BulkDestroy,
    }
}

/// One owner account's pending work, held between flushes.
///
/// `last_touch` is the input position at which this route last received a
/// target. It is what bounds a partial batch's wait: without it a route that
/// fell one target short of `batch_size` would sit in the map until the whole
/// input stream ended, so an owner that trickles could be starved
/// indefinitely by an owner that streams.
#[derive(Default)]
struct PendingRoute {
    /// Targets bound for this account's `Email/set`, in arrival order.
    items: Vec<ObjectId>,
    /// Input position of the most recent target routed here.
    last_touch: usize,
}

/// Per-owner batching for one bulk mutation stream.
///
/// The fairness bound counts incoming targets. Hydration needs its own
/// elapsed-time batching policy while input is pending.
///
/// Two properties the flat `HashMap` + `Vec<String>` it replaced did not
/// have, both of which only bite on multi-account (shared-mailbox) input:
///
/// * `order` holds each owner exactly ONCE. Draining empties a route in
///   place instead of removing it, so a re-fed owner does not append a
///   second entry. Removing the entry made `order` grow by one `String` per
///   input target whenever `batch_size` was 1, i.e. unbounded in the input.
/// * A partial batch is flushed once `batch_size` further targets have gone
///   to other owners. Waiting for end-of-input instead let one owner's
///   stream hold another owner's short batch for the entire run.
struct RouteBuffers {
    batch_size: usize,
    /// Count of targets accepted so far; the clock `last_touch` is read on.
    seen: usize,
    /// Distinct owners in first-arrival order.
    order: Vec<String>,
    pending: HashMap<String, PendingRoute>,
}

impl RouteBuffers {
    fn new(batch_size: usize) -> Self {
        Self {
            batch_size,
            seen: 0,
            order: Vec::new(),
            pending: HashMap::new(),
        }
    }

    /// Record one routed target and report the owners due for flush now:
    /// this owner if its batch just filled, plus any owner sitting on a
    /// partial batch that has gone `batch_size` inputs without being fed.
    fn push(&mut self, account_id: String, target: ObjectId) -> Vec<String> {
        let order = &mut self.order;
        let route = self.pending.entry(account_id.clone()).or_insert_with(|| {
            order.push(account_id.clone());
            PendingRoute::default()
        });
        route.last_touch = self.seen + 1;
        route.items.push(target);
        let full = route.items.len() >= self.batch_size;
        self.advance(full.then_some(account_id))
    }

    fn advance(&mut self, full: Option<String>) -> Vec<String> {
        self.seen += 1;
        let mut due: Vec<String> = self
            .order
            .iter()
            .filter(|owner| {
                self.pending.get(*owner).is_some_and(|route| {
                    !route.items.is_empty()
                        && self.seen.saturating_sub(route.last_touch) >= self.batch_size
                })
            })
            .cloned()
            .collect();
        due.extend(full);
        due
    }

    /// Every owner still holding work, in first-arrival order. Used for the
    /// end-of-input drain.
    fn remaining(&self) -> Vec<String> {
        self.order.clone()
    }

    /// Take one owner's pending work, leaving its route in place so the
    /// owner is never re-registered in `order`.
    fn drain(&mut self, account_id: &str) -> Vec<ObjectId> {
        self.pending
            .get_mut(account_id)
            .map_or_else(Vec::new, |route| std::mem::take(&mut route.items))
    }

    fn stopped(&mut self) -> Vec<BulkMutationOutcome> {
        self.order
            .iter()
            .flat_map(|owner| {
                std::mem::take(&mut self.pending.get_mut(owner).expect("registered owner").items)
            })
            .map(BulkMutationOutcome::StoppedBeforeDispatch)
            .collect()
    }
}

fn local_batch(items: Vec<BulkMutationOutcome>) -> SyncEvent<BulkMutationOutcome> {
    batch_event(items, std::time::Duration::ZERO, 0)
}

fn batch_event(
    items: Vec<BulkMutationOutcome>,
    server_latency: std::time::Duration,
    bytes_in: u64,
) -> SyncEvent<BulkMutationOutcome> {
    SyncEvent::Batch(Batch {
        items,
        page_boundary: PageBoundary::Page,
        server_latency,
        bytes_in,
        checkpoint: None,
    })
}

fn mutation_stream(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    mut targets: AccountStream<ObjectId>,
    bulk: BulkDispatch,
    kind: MutationKind,
) -> BulkMutationStream {
    let limits = foreign_mail.primary.limits;

    Box::pin(async_stream::stream! {
        let batch_size = super::capabilities::set_batch_size(limits.max_objects_in_set.get());
        let mut buffers = RouteBuffers::new(batch_size);

        loop {
            let target = tokio::select! {
                biased;
                () = bulk.stop.stopped() => None,
                target = targets.next() => target,
            };
            let at_end = target.is_none();
            let due = if let Some(target) = target {
                if bulk.stop.is_stopped() {
                    yield local_batch(vec![BulkMutationOutcome::StoppedBeforeDispatch(target)]);
                    buffers.remaining()
                } else if let Some(slot) = foreign_mail.object(&target.0) {
                    if let Some(outcome) = destination_rejection(&kind, &target) {
                        yield local_batch(vec![BulkMutationOutcome::Outcome(outcome)]);
                        buffers.advance(None)
                    } else {
                        buffers.push(slot.id_str().to_owned(), target)
                    }
                } else {
                    yield local_batch(vec![BulkMutationOutcome::Outcome(departed_outcome(&kind, target))]);
                    Vec::new()
                }
            } else {
                buffers.remaining()
            };

            for account_id in due {
                let ids = buffers.drain(&account_id);
                if ids.is_empty() {
                    continue;
                }
                let owner = foreign_mail.slot_by_id(&crate::core::id::AccountId::new(&account_id)).expect("buffered account is registered");
                let mut events = apply_batch_stream(owner, &kind, ids, None, &bulk);
                while let Some(event) = events.next().await {
                    if matches!(event, SyncEvent::Terminated(_)) {
                        if bulk.stop.is_stopped() {
                            let stopped = buffers.stopped();
                            if !stopped.is_empty() {
                                yield local_batch(stopped);
                            }
                        }
                        yield event;
                        return;
                    }
                    yield event;
                }
            }

            if at_end {
                break;
            }
        }

        yield SyncEvent::Done(None);
    })
}

/// The item-lane answer for a target with no usable route in this session.
/// A local `NotFound`, never `Skipped`: the absent-target skip needs the
/// server to confirm the message is gone, and nobody asked a server.
fn departed_outcome(kind: &MutationKind, target: ObjectId) -> ItemOutcome<MutationSuccess> {
    let error = super::error::no_route(
        operation_for_kind(kind),
        bifrost_types::ResourceKind::Message,
        &target.0,
        ErrorScope::Message { id: target.clone() },
    );
    ItemOutcome::Failed(BatchFailure::new(target, error))
}

/// Reject a target whose owner disagrees with the move destination's owner
/// before it can reach the wire.
///
/// The destination is one `MembershipScope` for the whole call while targets
/// are routed per owner, so the two can disagree per target. `Email/set`
/// resolves both operands inside the routed `accountId`, which makes the
/// disagreement silent rather than loud: one account's mailbox id sent
/// against another resolves to whatever mailbox that account has under that
/// id. Fail the individual target, not the stream - the caller's
/// other targets may be perfectly expressible.
fn destination_rejection(
    kind: &MutationKind,
    target: &ObjectId,
) -> Option<ItemOutcome<MutationSuccess>> {
    let MutationKind::Move(destination) = kind else {
        return None;
    };
    let target_ref = super::foreign::JmapRef::parse(&target.0);
    let destination_ref = super::foreign::JmapRef::parse(destination.as_str());
    let target_owner = target_ref.owner.account();
    let destination_owner = destination_ref.owner.account();
    if target_ref.same_owner(destination_ref) {
        return None;
    }
    if destination_ref.is_legacy() {
        // An unqualified destination has no known owner: it is not another
        // account's folder, it is a folder id that needs refreshing.
        return Some(ItemOutcome::Failed(BatchFailure::new(
            target.clone(),
            super::error::no_route(
                AccountOperation::BulkMove,
                bifrost_types::ResourceKind::Mailbox,
                destination.as_str(),
                ErrorScope::Mailbox {
                    id: destination.as_str().to_owned().into(),
                },
            ),
        )));
    }
    Some(ItemOutcome::Failed(BatchFailure::new(
        target.clone(),
        super::error::cross_account_destination(
            AccountOperation::BulkMove,
            &target.0,
            target_owner,
            destination.as_str(),
            destination_owner,
        ),
    )))
}

type BatchStream<'a> =
    std::pin::Pin<Box<dyn futures::Stream<Item = SyncEvent<BulkMutationOutcome>> + Send + 'a>>;

fn apply_batch_stream<'a>(
    mail: &'a MailAccount,
    kind: &'a MutationKind,
    ids: Vec<ObjectId>,
    expected: Option<&'a str>,
    bulk: &'a BulkDispatch,
) -> BatchStream<'a> {
    Box::pin(async_stream::stream! {
        if bulk.stop.is_stopped() {
            yield local_batch(ids.into_iter().map(BulkMutationOutcome::StoppedBeforeDispatch).collect());
            return;
        }
        let mut started = Instant::now();
        let (mail, tally) = mail.metered();
        let mail = &mail;
        let operation = operation_for_kind(kind);
        let expected = expected.map(crate::core::id::ObjectState::<crate::email::Email>::new);
        let wire_ids: Vec<_> = ids.iter().map(|id| wire_email_id(id, mail.id_str())).collect();
        if reads_eligibility(kind) {
            let mut writes = super::mail_set::eligible_writes(
                mail, &wire_ids, operation, expected.as_ref(), None, Some(bulk),
                |ready| build_eligible_email_set(kind, ready, mail.id_str()),
            );
            let mut published = false;
            while let Some(event) = writes.next().await {
                let items = match event {
                    EligibilityEvent::Retry => unreachable!("bulk publishes final decisions across retries"),
                    EligibilityEvent::Decided(index, decision) => {
                        let id = ids[index].clone();
                        let outcome = match decision {
                            Eligibility::Skip => BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(
                                BatchSuccess::new(id, MutationSuccess::Skipped),
                            )),
                            Eligibility::Refused(error) => BulkMutationOutcome::Outcome(
                                ItemOutcome::Failed(BatchFailure::new(id, error)),
                            ),
                            Eligibility::Stopped => BulkMutationOutcome::StoppedBeforeDispatch(id),
                            Eligibility::Ready(_) => unreachable!("ready targets await a write"),
                        };
                        vec![outcome]
                    }
                    EligibilityEvent::Written(indices, response) => match *response {
                        Ok(mut response) => indices.into_iter().map(|index| {
                            let raw = set_answer(&mut response, kind, &wire_ids[index]);
                            BulkMutationOutcome::Outcome(classify_set_response(raw, ids[index].clone(), operation))
                        }).collect(),
                        Err(error) => {
                            if !published && !super::error::is_state_mismatch(&error) {
                                yield super::error::terminated_from_jmap(
                                    error, super::error::JmapErrorContext::new(operation),
                                );
                                return;
                            }
                            let error = super::error::into_account_error(
                                error, super::error::JmapErrorContext::new(operation),
                            );
                            indices.into_iter().map(|index| {
                                scoped_write_failure(error.clone(), ids[index].clone())
                            }).collect()
                        }
                    },
                };
                published = true;
                yield batch_event(items, started.elapsed(), tally.take());
                started = Instant::now();
            }
            return;
        }

        let guard = match expected.as_ref() {
            Some(state) => super::mail_set::Guard::Exact(state),
            None => super::mail_set::Guard::Unconditional,
        };
        let response = super::mail_set::execute_guarded(mail, guard, Some(bulk), || {
            build_email_set(None, &ids, kind, mail.id_str())
        }).await;
        let items = match response {
            Some(Ok(mut response)) => ids.into_iter().zip(wire_ids).map(|(id, wire_id)| {
                let raw = set_answer(&mut response, kind, &wire_id);
                BulkMutationOutcome::Outcome(classify_set_response(raw, id, operation))
            }).collect(),
            Some(Err(error)) if guard.is_guarded() && super::error::is_state_mismatch(&error) => {
                let error = super::error::into_account_error(
                    error, super::error::JmapErrorContext::new(operation),
                );
                ids.into_iter().map(|id| scoped_write_failure(error.clone(), id)).collect()
            }
            Some(Err(error)) => {
                yield super::error::terminated_from_jmap(
                    error, super::error::JmapErrorContext::new(operation),
                );
                return;
            }
            None => ids.into_iter().map(BulkMutationOutcome::StoppedBeforeDispatch).collect(),
        };
        yield batch_event(items, started.elapsed(), tally.take());
    })
}

fn set_answer(
    response: &mut crate::core::set::SetResponse<crate::email::Email>,
    kind: &MutationKind,
    id: &EmailId,
) -> crate::Result<()> {
    if matches!(kind, MutationKind::Destroy) {
        response.destroyed(id)
    } else {
        response.updated(id).map(|_| ())
    }
}

fn scoped_write_failure(error: bifrost_types::AccountError, id: ObjectId) -> BulkMutationOutcome {
    let error = error
        .into_builder()
        .scope(ErrorScope::Message { id: id.clone() })
        .try_build()
        .expect("valid message-scoped write failure");
    BulkMutationOutcome::Outcome(ItemOutcome::Failed(BatchFailure::new(id, error)))
}

fn build_email_set(
    state: Option<&str>,
    ids: &[ObjectId],
    kind: &MutationKind,
    owner: &str,
) -> crate::Result<EmailSet> {
    let targets: Vec<_> = ids
        .iter()
        .map(|id| (wire_email_id(id, owner), &[][..]))
        .collect();
    let set = build_eligible_email_set(kind, &targets, owner)?;
    Ok(match state {
        Some(state) => set.if_in_state(state.to_owned()),
        None => set,
    })
}

fn reads_eligibility(kind: &MutationKind) -> bool {
    match kind {
        MutationKind::Flags(FlagOp::Add(flags) | FlagOp::Patch { add: flags, .. }) => {
            flags.iter().any(|flag| {
                flag.as_str()
                    .eq_ignore_ascii_case(crate::email::DRAFT_KEYWORD)
            })
        }
        MutationKind::Flags(op) => matches!(op, FlagOp::Set(_)),
        MutationKind::Move(_) | MutationKind::Destroy => true,
    }
}

fn build_eligible_email_set(
    kind: &MutationKind,
    targets: &[(EmailId, &[crate::email::keyword::Keyword])],
    owner: &str,
) -> crate::Result<EmailSet> {
    let mut set = EmailSet::new();
    match kind {
        MutationKind::Destroy => set = set.destroy(targets.iter().map(|(id, _)| id.clone())),
        MutationKind::Move(mailbox) => {
            for (id, _) in targets {
                set.update(id.clone())
                    .mailbox_ids([wire_mailbox_id(mailbox, owner)]);
            }
        }
        MutationKind::Flags(op) => {
            for (id, reserved) in targets {
                apply_flags(set.update(id.clone()), op, reserved)?;
            }
        }
    }
    Ok(set)
}

/// Convert a routed object back to the native id JMAP accepts on the
/// selected account. Every id in the batch was routed here by its declared
/// owner, so this only strips the qualification.
fn wire_email_id(id: &ObjectId, owner: &str) -> EmailId {
    EmailId::new(super::foreign::JmapRef::parse(&id.0).wire(owner))
}

/// The native form of the move destination for the routed account.
/// `destination_rejection` has already established that the destination and
/// every target in this batch name the same owner, so the only work left is
/// stripping the qualification.
fn wire_mailbox_id(id: &MailboxId, owner: &str) -> MailboxId {
    MailboxId::new(super::foreign::JmapRef::parse(id.as_str()).wire(owner))
}

fn apply_flags(
    patch: &mut EmailPatch,
    op: &FlagOp,
    reserved: &[crate::email::keyword::Keyword],
) -> crate::Result<()> {
    match op {
        FlagOp::Add(flags) => {
            for flag in flags {
                patch.keyword(&crate::email::keyword::Keyword::parse(flag)?, true);
            }
        }
        FlagOp::Remove(flags) => {
            for flag in flags {
                patch.keyword(&crate::email::keyword::Keyword::parse(flag)?, false);
            }
        }
        FlagOp::Set(flags) => {
            let mut keywords = flags
                .iter()
                .map(crate::email::keyword::Keyword::parse)
                .collect::<crate::Result<Vec<_>>>()?;
            keywords.extend_from_slice(reserved);
            patch.keywords(keywords);
        }
        FlagOp::Patch { add, remove } => {
            for flag in add {
                patch.keyword(&crate::email::keyword::Keyword::parse(flag)?, true);
            }
            for flag in remove {
                patch.keyword(&crate::email::keyword::Keyword::parse(flag)?, false);
            }
        }
        // `set_flags` refuses unknown variants before building the
        // mutation stream. Retain a second refusal here so a future internal
        // caller cannot turn an unhandled operation into a successful no-op.
        _ => {
            return Err(crate::Error::UnsupportedFlagOperation(
                "JMAP flag patch received an unsupported FlagOp variant",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    fn test_bulk() -> BulkDispatch {
        BulkDispatch::new(bifrost_types::BulkStop::default(), Arc::default())
    }

    async fn apply_batch(
        mail: &MailAccount,
        kind: &MutationKind,
        ids: Vec<ObjectId>,
    ) -> Result<Batch<ItemOutcome<MutationSuccess>>, bifrost_types::AccountError> {
        apply_batch_with_version(mail, kind, ids, None).await
    }

    async fn apply_batch_with_version(
        mail: &MailAccount,
        kind: &MutationKind,
        ids: Vec<ObjectId>,
        expected: Option<&str>,
    ) -> Result<Batch<ItemOutcome<MutationSuccess>>, bifrost_types::AccountError> {
        let bulk = test_bulk();
        let mut stream = apply_batch_stream(mail, kind, ids, expected, &bulk);
        let mut all = Batch {
            items: Vec::new(),
            page_boundary: PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: None,
        };
        while let Some(event) = stream.next().await {
            match event {
                SyncEvent::Batch(batch) => {
                    all.bytes_in += batch.bytes_in;
                    all.items
                        .extend(batch.items.into_iter().map(|outcome| match outcome {
                            BulkMutationOutcome::Outcome(item) => item,
                            other => panic!("unexpected {other:?}"),
                        }));
                }
                SyncEvent::Terminated(error) => return Err(error),
                other => panic!("unexpected {other:?}"),
            }
        }
        Ok(all)
    }

    use super::*;
    use crate::sync::capabilities::ObjectLimits;
    use bifrost_types::{AccountErrorKind, RecoveryClass};
    use futures::StreamExt;
    use std::sync::Mutex as StdMutex;

    /// An id of the `primary` test account as every door mints it.
    fn pq(native: &str) -> String {
        super::super::foreign::encode_object("primary", native)
    }

    /// Serialize the exact builder used by the shared executor, so a request-shape
    /// regression cannot pass against a parallel test-only implementation.
    fn set_body(kind: &MutationKind, ids: &[&str], state: Option<&str>) -> serde_json::Value {
        let ids = ids
            .iter()
            .map(|id| ObjectId((*id).to_string()))
            .collect::<Vec<_>>();
        serde_json::to_value(
            build_email_set(state, &ids, kind, "primary")
                .expect("supported mutation builds an Email/set"),
        )
        .expect("Email/set serializes")
    }

    fn flags(values: &[&str]) -> bifrost_types::FlagSet {
        values.iter().map(|value| String::from(*value)).collect()
    }

    #[derive(Clone)]
    struct FailingSetTransport;

    // A double's `expect` asserts what the client sent; it is not an error path.
    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for FailingSetTransport {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: serde_json::Value =
                serde_json::from_slice(&body).expect("request is JSON");
            let calls = request["methodCalls"].as_array().expect("method calls");
            assert_eq!(calls.len(), 1);
            if calls[0][0] == "Email/get" {
                return Ok(eligibility_reply(&calls[0], "primary-state", |_| {
                    serde_json::json!({})
                }));
            }
            assert_eq!(calls[0][0], "Email/set");
            let call_id = calls[0][2].clone();
            Ok(bytes::Bytes::from(
                serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [["error", {"type": "forbidden"}, call_id]]
                })
                .to_string(),
            ))
        }
    }

    #[derive(Clone)]
    struct SuccessfulSetTransport {
        requests: Arc<StdMutex<Vec<serde_json::Value>>>,
    }

    // A double's `expect` asserts what the client sent; it is not an error path.
    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for SuccessfulSetTransport {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: serde_json::Value =
                serde_json::from_slice(&body).expect("request is JSON");
            self.requests
                .lock()
                .expect("request log lock")
                .push(request.clone());
            let calls = request["methodCalls"].as_array().expect("method calls");
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0][0], "Email/set");
            let call_id = calls[0][2].clone();
            Ok(bytes::Bytes::from(
                serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [["Email/set", {
                        "accountId": "primary",
                        "oldState": "state-7",
                        "newState": "state-8",
                        "updated": {"m1": {}}
                    }, call_id]]
                })
                .to_string(),
            ))
        }
    }

    fn mutation_accounts(
        transport: impl Into<crate::transport_reqwest::ReqwestTransport>,
    ) -> (
        MailAccount,
        Arc<HashMap<crate::core::id::AccountId, MailAccount>>,
    ) {
        mutation_accounts_with_submission(transport, false)
    }

    fn mutation_accounts_with_submission(
        transport: impl Into<crate::transport_reqwest::ReqwestTransport>,
        submission: bool,
    ) -> (
        MailAccount,
        Arc<HashMap<crate::core::id::AccountId, MailAccount>>,
    ) {
        let mut session = serde_json::json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {}
            },
            "accounts": {
                "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}},
                "shared": {"name": "Shared", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
            },
            "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        });
        if submission {
            let uri = "urn:ietf:params:jmap:submission";
            session["capabilities"][uri] = serde_json::json!({});
            session["accounts"]["primary"]["accountCapabilities"][uri] =
                serde_json::json!({"maxDelayedSend": 3600, "submissionExtensions": {}});
        }
        let session = serde_json::from_value(session).expect("test session parses");
        let client = crate::client::Client::with_transport(
            transport,
            session,
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        let primary = crate::sync::registry::Slot::new(client.clone(), "primary");
        let shared = crate::sync::registry::Slot::new(client, "shared");
        (
            primary,
            Arc::new(HashMap::from([("shared".into(), shared)])),
        )
    }

    #[test]
    fn dotted_flag_patches_and_destroy_omit_account_wide_if_in_state() {
        let add = set_body(
            &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            &["m1"],
            None,
        );
        let destroy = set_body(&MutationKind::Destroy, &["m1"], None);

        assert!(add.get("ifInState").is_none());
        assert!(destroy.get("ifInState").is_none());
        assert_eq!(destroy["destroy"], serde_json::json!(["m1"]));
    }

    #[test]
    fn whole_property_replacements_keep_if_in_state() {
        let set_flags = set_body(
            &MutationKind::Flags(FlagOp::Set(flags(&["$seen"]))),
            &["m1"],
            Some("state-7"),
        );
        let move_message = set_body(
            &MutationKind::Move(MailboxId::new("mbx-target")),
            &["m1"],
            Some("state-7"),
        );

        assert_eq!(set_flags["ifInState"], serde_json::json!("state-7"));
        assert_eq!(move_message["ifInState"], serde_json::json!("state-7"));
    }

    fn eligibility_reply(
        call: &serde_json::Value,
        state: &str,
        keywords: impl Fn(&str) -> serde_json::Value,
    ) -> bytes::Bytes {
        let list: Vec<_> = call[1]["ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| serde_json::json!({"id": id, "keywords": keywords(id.as_str().unwrap())}))
            .collect();
        bytes::Bytes::from(
            serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [["Email/get", {
                    "accountId": call[1]["accountId"], "state": state, "list": list,
                }, call[2]]]
            })
            .to_string(),
        )
    }

    #[derive(Clone, Default)]
    struct HeldMutationTransport {
        conflict: bool,
        calls: Arc<StdMutex<Vec<serde_json::Value>>>,
    }

    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for HeldMutationTransport {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let call = &request["methodCalls"][0];
            let mut calls = self.calls.lock().unwrap();
            let retry = self.conflict && calls.len() >= 2;
            let state = if retry { "fresh" } else { "initial" };
            calls.push(call.clone());
            if call[0] == "Email/get" {
                return Ok(eligibility_reply(call, state, |id| {
                    if id == "held" && (!self.conflict || retry) {
                        serde_json::json!({"$bifrost-held": true, "$draft": true})
                    } else {
                        serde_json::json!({"$seen": true, "$bifrost-sent-for-ab": true})
                    }
                }));
            }
            assert_eq!(call[0], "Email/set");
            let (name, answer) = if self.conflict && !retry {
                ("error", serde_json::json!({"type": "stateMismatch"}))
            } else {
                (
                    "Email/set",
                    serde_json::json!({
                        "accountId": "primary", "oldState": state, "newState": "next",
                        "updated": {"sibling": null}, "destroyed": ["sibling"]
                    }),
                )
            };
            Ok(bytes::Bytes::from(
                serde_json::json!({
                    "sessionState": "session-1", "methodResponses": [[name, answer, call[2]]]
                })
                .to_string(),
            ))
        }
    }

    fn held_registry(transport: HeldMutationTransport) -> Arc<crate::sync::registry::Registry> {
        let (primary, foreign) = mutation_accounts(transport);
        Arc::new(crate::sync::registry::Registry::from_test_states(
            primary,
            foreign,
            ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(10).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
            },
            crate::sync::state_cache::seeded(HashMap::new()),
        ))
    }

    fn assert_held_and_applied(
        events: &[SyncEvent<ItemOutcome<MutationSuccess>>],
        operation: AccountOperation,
    ) {
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events else {
            panic!("{events:?}");
        };
        let [ItemOutcome::Failed(held), ItemOutcome::Succeeded(sibling)] = batch.items.as_slice()
        else {
            panic!("{batch:?}");
        };
        assert_eq!(held.error.kind(), &AccountErrorKind::Unsupported(operation));
        assert_eq!(
            held.error.scope(),
            Some(&ErrorScope::Message {
                id: ObjectId(pq("held"))
            })
        );
        assert_eq!(sibling.item, ObjectId(pq("sibling")));
        assert!(matches!(sibling.output, MutationSuccess::Applied));
    }

    fn assert_bulk_held_and_applied(
        events: &[SyncEvent<BulkMutationOutcome>],
        operation: AccountOperation,
    ) {
        let [
            SyncEvent::Batch(first),
            SyncEvent::Batch(second),
            SyncEvent::Done(None),
        ] = events
        else {
            panic!("{events:?}");
        };
        let [BulkMutationOutcome::Outcome(ItemOutcome::Failed(held))] = first.items.as_slice()
        else {
            panic!("{first:?}");
        };
        let [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(sibling))] =
            second.items.as_slice()
        else {
            panic!("{second:?}");
        };
        assert_eq!(held.error.kind(), &AccountErrorKind::Unsupported(operation));
        assert_eq!(held.item, ObjectId(pq("held")));
        assert_eq!(sibling.item, ObjectId(pq("sibling")));
        assert!(matches!(sibling.output, MutationSuccess::Applied));
    }

    async fn check_held_bulk(kind: MutationKind, versioned: bool) {
        let transport = HeldMutationTransport::default();
        let registry = held_registry(transport.clone());
        let ids = ["held", "sibling"].map(|id| ObjectId(pq(id)));
        let stream = if versioned {
            versioned_stream(
                registry,
                Box::pin(futures::stream::iter(ids.map(|id| {
                    bifrost_types::MailMutationTarget {
                        id,
                        expected_version: Some(bifrost_types::ServerVersion::jmap_state(
                            "primary",
                            bifrost_types::ObjectType::Email,
                            "initial",
                        )),
                    }
                }))),
                test_bulk(),
                kind.clone(),
            )
        } else {
            mutation_stream(
                registry,
                Box::pin(futures::stream::iter(ids)),
                test_bulk(),
                kind.clone(),
            )
        };
        let events = stream.collect::<Vec<_>>().await;
        assert_bulk_held_and_applied(&events, operation_for_kind(&kind));
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0][1]["properties"],
            serde_json::json!(["id", "keywords"])
        );
        let set = &calls[1][1];
        assert_eq!(set["ifInState"], "initial");
        if matches!(kind, MutationKind::Destroy) {
            assert_eq!(set["destroy"], serde_json::json!(["sibling"]));
        } else {
            assert!(set["update"].get("held").is_none());
        }
        if matches!(kind, MutationKind::Flags(FlagOp::Set(_))) {
            assert_eq!(
                set["update"]["sibling"]["keywords"],
                serde_json::json!({
                    "$flagged": true, "$bifrost-sent-for-ab": true
                })
            );
        }
    }

    macro_rules! held_bulk_cases {
        ($($plain:ident, $versioned:ident => $kind:expr);+ $(;)?) => {
            $(
                #[tokio::test]
                async fn $plain() {
                    check_held_bulk($kind, false).await;
                }

                #[tokio::test]
                async fn $versioned() {
                    check_held_bulk($kind, true).await;
                }
            )+
        };
    }

    held_bulk_cases! {
        held_generic_bulk_set, held_generic_versioned_set =>
            MutationKind::Flags(FlagOp::Set(flags(&["$flagged"])));
        held_generic_bulk_add, held_generic_versioned_add =>
            MutationKind::Flags(FlagOp::Add(flags(&["$DRAFT"])));
        held_generic_bulk_patch, held_generic_versioned_patch =>
            MutationKind::Flags(FlagOp::Patch { add: flags(&["$draft"]), remove: flags(&["$seen"]) });
        held_generic_bulk_move, held_generic_versioned_move =>
            MutationKind::Move(MailboxId::new(pq("archive")));
        held_generic_bulk_destroy, held_generic_versioned_destroy => MutationKind::Destroy;
    }

    #[tokio::test]
    async fn held_bulk_conflict_rebuilds_from_a_fresh_eligibility_read() {
        let transport = HeldMutationTransport {
            conflict: true,
            ..Default::default()
        };
        let events = mutation_stream(
            held_registry(transport.clone()),
            Box::pin(futures::stream::iter(
                ["held", "sibling"].map(|id| ObjectId(pq(id))),
            )),
            test_bulk(),
            MutationKind::Destroy,
        )
        .collect::<Vec<_>>()
        .await;
        assert_bulk_held_and_applied(&events, AccountOperation::BulkDestroy);
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(
            calls[1][1]["destroy"],
            serde_json::json!(["held", "sibling"])
        );
        assert_eq!(calls[2][0], "Email/get");
        assert_eq!(calls[3][1]["ifInState"], "fresh");
        assert_eq!(calls[3][1]["destroy"], serde_json::json!(["sibling"]));
    }

    #[tokio::test]
    async fn bulk_stop_flushes_a_route_waiting_on_input_without_dispatching() {
        let transport = HeldMutationTransport::default();
        let bulk = test_bulk();
        let stop = bulk.stop.clone();
        let id = ObjectId(pq("sibling"));
        let input = futures::stream::iter([id.clone()]).chain(futures::stream::pending());
        let mut stream = mutation_stream(
            held_registry(transport.clone()),
            Box::pin(input),
            bulk,
            MutationKind::Destroy,
        );
        assert!(futures::poll!(stream.next()).is_pending());
        stop.stop();
        let std::task::Poll::Ready(Some(event)) = futures::poll!(stream.next()) else {
            panic!("stop must wake the buffered route");
        };
        let mut events = vec![event];
        events.extend(stream.collect::<Vec<_>>().await);
        assert_stopped_bulk(&events, &id);
        assert!(transport.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn bulk_stop_fences_a_partial_ready_chunk() {
        let transport = HeldMutationTransport::default();
        let bulk = test_bulk();
        let stop = bulk.stop.clone();
        let id = ObjectId(pq("sibling"));
        let input = futures::stream::iter([bifrost_types::MailMutationTarget {
            id: id.clone(),
            expected_version: None,
        }])
        .chain(futures::stream::poll_fn(move |_| {
            stop.stop();
            std::task::Poll::Pending
        }));
        let events = versioned_stream(
            held_registry(transport.clone()),
            Box::pin(input),
            bulk,
            MutationKind::Destroy,
        )
        .collect::<Vec<_>>()
        .await;
        assert_stopped_bulk(&events, &id);
        assert!(transport.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn bulk_stop_after_a_decided_eligibility_verdict_blocks_the_write() {
        let transport = HeldMutationTransport::default();
        let bulk = test_bulk();
        let stop = bulk.stop.clone();
        let mut stream = mutation_stream(
            held_registry(transport.clone()),
            Box::pin(futures::stream::iter(
                ["held", "sibling"].map(|id| ObjectId(pq(id))),
            )),
            bulk,
            MutationKind::Destroy,
        );
        let Some(SyncEvent::Batch(batch)) = stream.next().await else {
            panic!("expected the held target's refusal");
        };
        assert!(matches!(batch.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))]
                if failure.item == ObjectId(pq("held"))));
        assert_eq!(transport.calls.lock().unwrap().len(), 1);
        stop.stop();
        let events = stream.collect::<Vec<_>>().await;
        assert_stopped_bulk(&events, &ObjectId(pq("sibling")));
        assert_eq!(transport.calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn bulk_close_fences_another_group_after_a_committed_verdict() {
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let (primary, foreign) = mutation_accounts(SuccessfulSetTransport {
            requests: Arc::clone(&calls),
        });
        let registry = Arc::new(crate::sync::registry::Registry::from_test_states(
            primary,
            foreign,
            ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::new(10).unwrap(),
                max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
            },
            crate::sync::state_cache::seeded(HashMap::new()),
        ));
        let sibling = ObjectId(super::super::foreign::encode_object("shared", "m2"));
        let input =
            [ObjectId(pq("m1")), sibling.clone()].map(|id| bifrost_types::MailMutationTarget {
                id,
                expected_version: None,
            });
        let gate = Arc::new(bifrost_types::BulkAdmissionGate::new());
        let mut stream = versioned_stream(
            registry,
            Box::pin(futures::stream::iter(input)),
            BulkDispatch::new(bifrost_types::BulkStop::default(), Arc::clone(&gate)),
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
        );
        let Some(SyncEvent::Batch(batch)) = stream.next().await else {
            panic!("expected the first group's committed verdict");
        };
        assert!(matches!(batch.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))]
                if success.item == ObjectId(pq("m1")) && matches!(success.output, MutationSuccess::Applied)));
        gate.close();
        let events = stream.collect::<Vec<_>>().await;
        assert_stopped_bulk(&events, &sibling);
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn bulk_close_keeps_the_inflight_reply_and_releases_a_transport_waiter() {
        let release = Arc::new(tokio::sync::Notify::new());
        let server = crate::test_wire::async_server({
            let release = Arc::clone(&release);
            move |request| {
                let release = Arc::clone(&release);
                async move {
                    let body: serde_json::Value =
                        serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
                    assert_eq!(body["methodCalls"][0][0], "Email/set");
                    assert!(body["methodCalls"][0][1]["update"]["m2"].is_null());
                    release.notified().await;
                    crate::test_wire::ok(bytes::Bytes::from_static(
                        br#"{"sessionState":"session-1","methodResponses":[["Email/set",{"accountId":"primary","oldState":"initial","newState":"next","updated":{"m1":null}},"s0"]]}"#,
                    ))
                }
            }
        });
        let transport = crate::test_wire::transport(&server);
        let (primary, foreign) = mutation_accounts(transport);
        primary.client().transport().set_api_concurrency(1);
        let registry = Arc::new(crate::sync::registry::Registry::from_test_states(
            primary,
            foreign,
            ObjectLimits {
                max_objects_in_get: std::num::NonZeroUsize::MIN,
                max_objects_in_set: std::num::NonZeroUsize::MIN,
            },
            crate::sync::state_cache::seeded(HashMap::new()),
        ));
        let gate = Arc::new(bifrost_types::BulkAdmissionGate::new());
        let submit = |id| {
            mutation_stream(
                Arc::clone(&registry),
                Box::pin(futures::stream::iter([ObjectId(pq(id))])),
                BulkDispatch::new(bifrost_types::BulkStop::default(), Arc::clone(&gate)),
                MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            )
        };
        let mut active = submit("m1");
        let mut waiting = submit("m2");
        assert!(futures::poll!(active.next()).is_pending());
        assert_eq!(server.requests().len(), 1);
        assert!(futures::poll!(waiting.next()).is_pending());
        assert_eq!(
            server.requests().len(),
            1,
            "the second request is waiting for capacity"
        );

        gate.close();
        let std::task::Poll::Ready(Some(event)) = futures::poll!(waiting.next()) else {
            panic!("close must release the request waiting for transport");
        };
        let mut events = vec![event];
        events.extend(waiting.collect::<Vec<_>>().await);
        assert_stopped_bulk(&events, &ObjectId(pq("m2")));
        release.notify_one();
        let events = active.collect::<Vec<_>>().await;
        assert!(
            matches!(events.as_slice(), [SyncEvent::Batch(batch), SyncEvent::Done(None)]
            if matches!(batch.items.as_slice(), [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))]
                if success.item == ObjectId(pq("m1")) && matches!(success.output, MutationSuccess::Applied)))
        );
        assert_eq!(server.requests().len(), 1);
    }

    fn assert_stopped_bulk(events: &[SyncEvent<BulkMutationOutcome>], id: &ObjectId) {
        assert!(
            matches!(events,
            [SyncEvent::Batch(batch), SyncEvent::Done(None)]
            if matches!(batch.items.as_slice(), [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == id)),
            "{events:?}"
        );
    }

    fn submission_lookup_reply(total: usize, list: serde_json::Value, vanished: bool) -> String {
        let ids = if vanished || list != serde_json::json!([]) {
            serde_json::json!(["submission"])
        } else {
            serde_json::json!([])
        };
        let not_found = if vanished {
            ids.clone()
        } else {
            serde_json::json!([])
        };
        serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [
                ["EmailSubmission/query", {
                    "accountId": "primary", "queryState": "queue", "canCalculateChanges": false,
                    "position": 0, "ids": ids, "total": total,
                }, "s0"],
                ["EmailSubmission/get", {
                    "accountId": "primary", "state": "submission-state",
                    "list": list, "notFound": not_found,
                }, "s1"],
            ],
        })
        .to_string()
    }

    async fn filed_schedule_case(
        kind: MutationKind,
        conflict: bool,
        overflow: bool,
        vanished: bool,
    ) {
        use bifrost_net::test_support::canned_owned;
        use serde_json::{Value, json};

        let reply = |name: &str, args: Value| {
            json!({
                "sessionState": "session-1", "methodResponses": [[name, args, "s0"]],
            })
            .to_string()
        };
        let get = |state: &str| {
            reply(
                "Email/get",
                json!({
                    "accountId": "primary", "state": state,
                    "list": [{"id": "held", "keywords": {}}, {"id": "sibling", "keywords": {}}],
                }),
            )
        };
        let pending = json!([{"id": "submission", "emailId": "held"}]);
        let empty = || submission_lookup_reply(0, json!([]), false);
        let flags = matches!(kind, MutationKind::Flags(_));
        let mut replies = vec![get("initial")];
        if conflict {
            replies.extend([
                empty(),
                reply("error", json!({"type": "stateMismatch"})),
                get("fresh"),
            ]);
        }
        if vanished {
            replies.extend((0..2).map(|_| submission_lookup_reply(1, json!([]), true)));
        } else if overflow {
            replies.extend([
                submission_lookup_reply(257, pending.clone(), false),
                submission_lookup_reply(257, pending.clone(), false),
                empty(),
            ]);
        } else if !flags {
            replies.push(submission_lookup_reply(1, pending, false));
        }
        if !vanished {
            replies.push(reply("Email/set", json!({
                "accountId": "primary", "oldState": if conflict { "fresh" } else { "initial" },
                "newState": "next", "destroyed": ["sibling"],
                "updated": if flags { json!({"held": null, "sibling": null}) } else { json!({"sibling": null}) },
            })));
        }
        let (transport, script) = replay_transport(
            replies
                .iter()
                .map(|body| canned_owned(reqwest::StatusCode::OK, body.clone()))
                .collect(),
        );
        let (mail, _) = mutation_accounts_with_submission(transport, true);
        let ids = ["held", "sibling"].map(|id| ObjectId(pq(id))).to_vec();
        let outcome = apply_batch(&mail, &kind, ids).await.unwrap();
        if flags {
            assert!(outcome.items.iter().all(|item| matches!(item,
                ItemOutcome::Succeeded(success) if matches!(success.output, MutationSuccess::Applied))));
        } else if vanished {
            for item in outcome.items {
                let ItemOutcome::Failed(failure) = item else {
                    panic!("{item:?}")
                };
                assert_eq!(
                    failure.error.kind(),
                    &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse)
                );
                assert!(failure.error.recovery().is_retryable());
            }
        } else {
            assert_held_and_applied(
                &[SyncEvent::Batch(outcome), SyncEvent::Done(None)],
                operation_for_kind(&kind),
            );
        }

        let requests: Vec<Value> = script
            .requests()
            .iter()
            .map(|request| serde_json::from_slice(request.body.as_ref().unwrap()).unwrap())
            .collect();
        assert_eq!(requests.len(), replies.len());
        if !flags {
            let calls = &requests[1]["methodCalls"];
            assert_eq!(calls[0][0], "EmailSubmission/query");
            assert_eq!(
                calls[0][1]["filter"],
                json!({"operator": "AND", "conditions": [
                    {"emailIds": ["held", "sibling"]}, {"undoStatus": "pending"}
                ]})
            );
            assert_eq!(calls[0][1]["limit"], 256);
            assert_eq!(calls[0][1]["calculateTotal"], true);
            assert_eq!(calls[1][0], "EmailSubmission/get");
            assert_eq!(
                calls[1][1]["#ids"],
                json!({
                    "resultOf": calls[0][2], "name": "EmailSubmission/query", "path": "/ids",
                })
            );
            assert_eq!(calls[1][1]["properties"], json!(["emailId"]));
        }
        if overflow {
            for (request, id) in requests[2..4].iter().zip(["held", "sibling"]) {
                let query = &request["methodCalls"][0][1];
                assert_eq!(query["limit"], 1);
                assert_eq!(query["filter"]["conditions"][0]["emailIds"], json!([id]));
            }
        }
        if conflict {
            let initial = &requests[2]["methodCalls"][0][1];
            assert_eq!(initial["destroy"], json!(["held", "sibling"]));
            assert_eq!(initial["ifInState"], "initial");
            assert_eq!(requests[3]["methodCalls"][0][0], "Email/get");
            assert_eq!(requests[4]["methodCalls"][0][0], "EmailSubmission/query");
        }
        if !vanished {
            let set = &requests.last().unwrap()["methodCalls"][0][1];
            assert_eq!(set["ifInState"], if conflict { "fresh" } else { "initial" });
            match kind {
                MutationKind::Destroy => assert_eq!(set["destroy"], json!(["sibling"])),
                MutationKind::Move(_) => {
                    assert!(set["update"].get("held").is_none());
                    assert_eq!(
                        set["update"]["sibling"]["mailboxIds"],
                        json!({"archive": true})
                    );
                }
                MutationKind::Flags(_) => {
                    assert_eq!(set["update"]["held"]["keywords"], json!({"$seen": true}));
                }
            }
        }
    }

    #[tokio::test]
    async fn filed_schedule_move_refuses_pending() {
        filed_schedule_case(
            MutationKind::Move(MailboxId::new(pq("archive"))),
            false,
            false,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn filed_schedule_destroy_refuses_pending() {
        filed_schedule_case(MutationKind::Destroy, false, false, false).await;
    }

    /// Between a filed reschedule's cancel and its replacement no pending
    /// row names the Email; its reschedule claim, read under the write's own
    /// guard, is what refuses the destroy. The sibling proceeds, and the
    /// pending lookup is asked about the sibling alone.
    #[tokio::test]
    async fn a_filed_schedule_mid_reschedule_refuses_a_destroy_without_a_pending_row() {
        use bifrost_net::test_support::canned_owned;
        use serde_json::{Value, json};
        let reply = |name: &str, args: Value| {
            json!({"sessionState": "session-1", "methodResponses": [[name, args, "s0"]]})
                .to_string()
        };
        let replies = [
            reply(
                "Email/get",
                json!({
                    "accountId": "primary", "state": "initial",
                    "list": [
                        {"id": "held", "keywords": {
                            "$seen": true,
                            "$bifrost-rescheduling": true,
                            "$bifrost-dispatching-0000000000000001": true,
                        }},
                        {"id": "sibling", "keywords": {}},
                    ],
                }),
            ),
            submission_lookup_reply(0, json!([]), false),
            reply(
                "Email/set",
                json!({"accountId": "primary", "oldState": "initial", "newState": "next",
                       "destroyed": ["sibling"]}),
            ),
        ];
        let (transport, script) = replay_transport(
            replies
                .iter()
                .map(|body| canned_owned(reqwest::StatusCode::OK, body.clone()))
                .collect(),
        );
        let (mail, _) = mutation_accounts_with_submission(transport, true);
        let ids = ["held", "sibling"].map(|id| ObjectId(pq(id))).to_vec();
        let outcome = apply_batch(&mail, &MutationKind::Destroy, ids)
            .await
            .unwrap();
        assert_held_and_applied(
            &[SyncEvent::Batch(outcome), SyncEvent::Done(None)],
            AccountOperation::BulkDestroy,
        );
        let requests: Vec<Value> = script
            .requests()
            .iter()
            .map(|request| serde_json::from_slice(request.body.as_ref().unwrap()).unwrap())
            .collect();
        assert_eq!(
            requests[1]["methodCalls"][0][1]["filter"]["conditions"][0]["emailIds"],
            json!(["sibling"])
        );
        let set = &requests[2]["methodCalls"][0][1];
        assert_eq!(set["destroy"], json!(["sibling"]));
        assert_eq!(set["ifInState"], "initial");
    }

    #[tokio::test]
    async fn filed_schedule_keyword_write_bypasses_pending_lookup() {
        filed_schedule_case(
            MutationKind::Flags(FlagOp::Set(flags(&["$seen"]))),
            false,
            false,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn filed_schedule_conflict_rechecks_pending() {
        filed_schedule_case(MutationKind::Destroy, true, false, false).await;
    }

    #[tokio::test]
    async fn filed_schedule_overflow_falls_back_by_email() {
        filed_schedule_case(MutationKind::Destroy, false, true, false).await;
    }

    #[tokio::test]
    async fn filed_schedule_twice_vanished_fails_closed() {
        filed_schedule_case(MutationKind::Destroy, false, false, true).await;
    }

    #[tokio::test]
    async fn eligibility_refuses_unreadable_rows_and_skips_declared_absence() {
        use bifrost_net::test_support::canned;
        let (transport, script) = replay_transport(vec![
            canned(reqwest::StatusCode::OK, br#"{"sessionState":"session-1","methodResponses":[["Email/get",{"accountId":"primary","state":"read","list":[{"id":"unreadable"},{"id":"ready","keywords":{}}],"notFound":["gone"]},"s0"]]}"#),
            canned(reqwest::StatusCode::OK, br#"{"sessionState":"session-1","methodResponses":[["Email/set",{"accountId":"primary","oldState":"read","newState":"next","destroyed":["ready"]},"s0"]]}"#),
        ]);
        let (mail, _) = mutation_accounts(transport);
        let ids = ["unreadable", "silent", "gone", "ready"]
            .map(|id| ObjectId(pq(id)))
            .to_vec();
        let result = apply_batch(&mail, &MutationKind::Destroy, ids)
            .await
            .unwrap();
        let [
            ItemOutcome::Failed(unreadable),
            ItemOutcome::Failed(silent),
            ItemOutcome::Succeeded(gone),
            ItemOutcome::Succeeded(ready),
        ] = result.items.as_slice()
        else {
            panic!("{:?}", result.items);
        };
        assert_eq!(
            unreadable.error.kind(),
            &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::MissingField)
        );
        assert_eq!(
            silent.error.kind(),
            &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse)
        );
        assert!(silent.error.recovery().is_retryable());
        assert!(matches!(gone.output, MutationSuccess::Skipped));
        assert!(matches!(ready.output, MutationSuccess::Applied));
        let requests = script.requests();
        let set: serde_json::Value =
            serde_json::from_slice(requests[1].body.as_ref().unwrap()).unwrap();
        assert_eq!(
            set["methodCalls"][0][1]["destroy"],
            serde_json::json!(["ready"])
        );
    }

    #[tokio::test]
    async fn eligibility_chunks_with_different_states_cannot_share_a_write() {
        use bifrost_net::test_support::canned;
        let first = br#"{"sessionState":"session-1","methodResponses":[["Email/get",{"accountId":"primary","state":"first","list":[{"id":"m1","keywords":{}}]},"s0"]]}"#;
        let second = br#"{"sessionState":"session-1","methodResponses":[["Email/get",{"accountId":"primary","state":"second","list":[{"id":"m2","keywords":{}}]},"s0"]]}"#;
        let (transport, script) = replay_transport(
            [
                first.as_slice(),
                second.as_slice(),
                first.as_slice(),
                second.as_slice(),
            ]
            .into_iter()
            .map(|body| canned(reqwest::StatusCode::OK, body))
            .collect(),
        );
        let (mut mail, _) = mutation_accounts(transport);
        mail.limits.max_objects_in_get = std::num::NonZeroUsize::MIN;
        let ids = ["m1", "m2"].map(|id| ObjectId(pq(id))).to_vec();
        let result = apply_batch(&mail, &MutationKind::Destroy, ids)
            .await
            .unwrap();
        assert_eq!(result.items.len(), 2);
        for item in result.items {
            assert!(matches!(item, ItemOutcome::Failed(failure)
                if failure.error.kind() == &AccountErrorKind::ConcurrencyConflict));
        }
        let requests = script.requests();
        assert_eq!(requests.len(), 4);
        for (request, id) in requests.iter().zip(["m1", "m2", "m1", "m2"]) {
            let body: serde_json::Value =
                serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
            assert_eq!(body["methodCalls"][0][0], "Email/get");
            assert_eq!(body["methodCalls"][0][1]["ids"], serde_json::json!([id]));
        }
    }

    #[derive(Clone)]
    struct CallerStateTransport {
        accept: bool,
        requests: Arc<StdMutex<Vec<serde_json::Value>>>,
    }

    // A double's `expect` asserts what the client sent; it is not an error path.
    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for CallerStateTransport {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            self.requests.lock().unwrap().push(request.clone());
            let call = &request["methodCalls"][0];
            if call[0] == "Email/get" {
                return Ok(eligibility_reply(
                    call,
                    if self.accept {
                        "caller-old"
                    } else {
                        "server-new"
                    },
                    |_| serde_json::json!({}),
                ));
            }
            assert_eq!(
                call[0], "Email/set",
                "caller preconditions need no state probe"
            );
            assert_eq!(
                call[1]["ifInState"], "caller-old",
                "never substitute a newer cached state"
            );
            if self.accept {
                return Ok(bytes::Bytes::from(
                    serde_json::json!({
                        "sessionState": "session-1",
                        "methodResponses": [["Email/set", {
                            "accountId": "primary", "oldState": "caller-old", "newState": "next",
                            "updated": {"m1": null, "m2": null}, "destroyed": ["m1", "m2"]
                        }, call[2]]]
                    })
                    .to_string(),
                ));
            }
            Ok(bytes::Bytes::from(
                serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [["error", {"type": "stateMismatch"}, call[2]]]
                })
                .to_string(),
            ))
        }
        fn download(&self, _url: &str) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn read_minted_mail_versions_refuse_other_types_and_owners_before_io() {
        use bifrost_types::{ObjectType, ServerVersion};
        for kind in [
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            MutationKind::Move(MailboxId::new(pq("archive"))),
            MutationKind::Destroy,
        ] {
            for (id, version) in [
                (
                    pq("m1"),
                    ServerVersion::jmap_state("primary", ObjectType::Mailbox, "caller-old"),
                ),
                (
                    pq("m1"),
                    ServerVersion::jmap_state("primary", ObjectType::Contact, "caller-old"),
                ),
                (
                    pq("m1"),
                    ServerVersion::jmap_state("shared", ObjectType::Email, "caller-old"),
                ),
                (
                    super::super::foreign::encode_object("shared", "m1"),
                    ServerVersion::jmap_state("primary", ObjectType::Email, "caller-old"),
                ),
            ] {
                let requests = Arc::new(StdMutex::new(Vec::new()));
                let (primary, foreign) = mutation_accounts(CallerStateTransport {
                    accept: true,
                    requests: Arc::clone(&requests),
                });
                let registry = crate::sync::registry::Registry::from_test_states(
                    primary,
                    foreign,
                    ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                    },
                    crate::sync::state_cache::seeded(std::collections::HashMap::new()),
                );
                let events = versioned_stream(
                    Arc::new(registry),
                    Box::pin(futures::stream::iter([bifrost_types::MailMutationTarget {
                        id: ObjectId(id),
                        expected_version: Some(version),
                    }])),
                    test_bulk(),
                    kind.clone(),
                )
                .collect::<Vec<_>>()
                .await;
                let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                    panic!("{events:?}");
                };
                let [BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))] =
                    batch.items.as_slice()
                else {
                    panic!("{batch:?}");
                };
                assert_eq!(
                    failure.error.kind(),
                    &bifrost_types::AccountErrorKind::Unsupported(operation_for_kind(&kind))
                );
                assert!(requests.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn caller_state_siblings_share_one_guarded_set() {
        for kind in [
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            MutationKind::Move(MailboxId::new(pq("archive"))),
            MutationKind::Destroy,
        ] {
            for accept in [true, false] {
                let requests = Arc::new(StdMutex::new(Vec::new()));
                let (primary, foreign) = mutation_accounts(CallerStateTransport {
                    accept,
                    requests: Arc::clone(&requests),
                });
                let events = versioned_stream(
                    std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                        primary,
                        foreign,
                        ObjectLimits {
                            max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                            max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                        },
                        crate::sync::state_cache::seeded(std::collections::HashMap::new()),
                    )),
                    Box::pin(futures::stream::iter(["m1", "m2"].map(|id| {
                        bifrost_types::MailMutationTarget {
                            id: ObjectId(pq(id)),
                            expected_version: Some(bifrost_types::ServerVersion::jmap_state(
                                "primary",
                                bifrost_types::ObjectType::Email,
                                "caller-old",
                            )),
                        }
                    }))),
                    test_bulk(),
                    kind.clone(),
                )
                .collect::<Vec<_>>()
                .await;
                assert!(matches!(events.last(), Some(SyncEvent::Done(None))));
                let items = events
                    .iter()
                    .filter_map(|event| match event {
                        SyncEvent::Batch(batch) => Some(&batch.items),
                        SyncEvent::Done(_) => None,
                        other => panic!("{other:?}"),
                    })
                    .flatten()
                    .collect::<Vec<_>>();
                assert_eq!(items.len(), 2);
                for item in items {
                    match item {
                        BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(_)) if accept => {}
                        BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure)) if !accept => {
                            assert_eq!(
                                *failure.error.kind(),
                                AccountErrorKind::ConcurrencyConflict
                            );
                        }
                        other => panic!("{other:?}"),
                    }
                }
                let calls = requests.lock().unwrap();
                if reads_eligibility(&kind) && !accept {
                    assert_eq!(calls.len(), 1);
                    assert_eq!(calls[0]["methodCalls"][0][0], "Email/get");
                    continue;
                }
                assert_eq!(calls.len(), 1 + usize::from(reads_eligibility(&kind)));
                let args = &calls.last().unwrap()["methodCalls"][0][1];
                if matches!(kind, MutationKind::Destroy) {
                    assert_eq!(args["destroy"].as_array().unwrap().len(), 2);
                } else {
                    assert_eq!(args["update"].as_object().unwrap().len(), 2);
                }
            }
        }
    }

    #[tokio::test]
    async fn caller_state_conflicts_once_for_every_bulk_mail_door() {
        for kind in [
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            MutationKind::Flags(FlagOp::Set(flags(&["$seen"]))),
            MutationKind::Move(MailboxId::new(pq("archive"))),
            MutationKind::Destroy,
        ] {
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let (primary, foreign) = mutation_accounts(CallerStateTransport {
                accept: false,
                requests: Arc::clone(&requests),
            });
            let states = crate::sync::state_cache::seeded(HashMap::from([(
                "primary".into(),
                Some("cache-new".into()),
            )]));
            let events = versioned_stream(
                std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                    primary,
                    foreign,
                    ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                    },
                    states,
                )),
                Box::pin(futures::stream::iter([bifrost_types::MailMutationTarget {
                    id: ObjectId(pq("m1")),
                    expected_version: Some(bifrost_types::ServerVersion::jmap_state(
                        "primary",
                        bifrost_types::ObjectType::Email,
                        "caller-old",
                    )),
                }])),
                test_bulk(),
                kind,
            )
            .collect::<Vec<_>>()
            .await;
            let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
                panic!("{events:?}");
            };
            let [BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))] =
                batch.items.as_slice()
            else {
                panic!("{batch:?}");
            };
            assert_eq!(
                failure.error.kind(),
                &bifrost_types::AccountErrorKind::ConcurrencyConflict
            );
            assert_eq!(
                requests.lock().unwrap().len(),
                1,
                "a caller mismatch must never refresh and retry"
            );
        }
    }

    #[tokio::test]
    async fn bulk_keyword_patch_avoids_state_probe_and_if_in_state() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let (primary, foreign) = mutation_accounts(SuccessfulSetTransport {
            requests: Arc::clone(&requests),
        });
        let states = crate::sync::state_cache::seeded(HashMap::from([(
            "primary".to_string(),
            Some("state-7".into()),
        )]));
        let input: AccountStream<ObjectId> =
            Box::pin(futures::stream::iter(vec![ObjectId(pq("m1"))]));

        let events = mutation_stream(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                foreign,
                ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                },
                states,
            )),
            input,
            test_bulk(),
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
        )
        .collect::<Vec<_>>()
        .await;

        assert!(matches!(
            events.as_slice(),
            [SyncEvent::Batch(_), SyncEvent::Done(_)]
        ));
        let requests = requests.lock().expect("request log lock");
        assert_eq!(requests.len(), 1, "a cached Email state needs no probe");
        let call = &requests[0]["methodCalls"][0];
        assert_eq!(call[0], "Email/set");
        let arguments = &call[1];
        assert!(arguments.get("ifInState").is_none());
        assert_eq!(
            arguments["update"]["m1"]["keywords/$seen"],
            serde_json::json!(true)
        );
    }

    /// A caller flag write naming a keyword in bifrost's reserved `$bifrost-`
    /// namespace (any case, any FlagOp shape) is refused before any request:
    /// it would forge or strip the hold of a scheduled send or a staging
    /// marker.
    #[tokio::test]
    async fn reserved_keywords_are_refused_before_any_request() {
        for op in [
            FlagOp::Add(flags(&["$bifrost-held"])),
            FlagOp::Remove(flags(&["$BIFROST-hold-ab"])),
            FlagOp::Set(flags(&["$seen", "$bifrost-sent-for-ab"])),
            FlagOp::Patch {
                add: flags(&["$seen"]),
                remove: flags(&["$Bifrost-held"]),
            },
        ] {
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let (primary, foreign) = mutation_accounts(SuccessfulSetTransport {
                requests: Arc::clone(&requests),
            });
            let input: AccountStream<ObjectId> =
                Box::pin(futures::stream::iter(vec![ObjectId(pq("m1"))]));
            let events = set_flags(
                std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                    primary,
                    foreign,
                    ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                    },
                    crate::sync::state_cache::seeded(HashMap::new()),
                )),
                input,
                test_bulk(),
                op,
            )
            .collect::<Vec<_>>()
            .await;
            assert!(
                matches!(events.as_slice(), [SyncEvent::Terminated(_)]),
                "{events:?}"
            );
            assert!(requests.lock().expect("request log lock").is_empty());
        }
    }

    /// BITES the local refusal of unroutable bulk targets: an id naming no
    /// account, or an account this session cannot reach, is answered
    /// `NotFound` on the item lane and never sent to any account, where a
    /// same-id message could be flagged, moved or destroyed. The refusal is
    /// never `Skipped`: nobody asked a server whether the message is gone.
    #[tokio::test]
    async fn unroutable_bulk_targets_are_refused_without_a_request() {
        for kind in [
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            MutationKind::Move(MailboxId::new(pq("archive"))),
            MutationKind::Destroy,
        ] {
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let (primary, foreign) = mutation_accounts(SuccessfulSetTransport {
                requests: Arc::clone(&requests),
            });
            let input: AccountStream<ObjectId> = Box::pin(futures::stream::iter(vec![
                ObjectId("m1".to_string()),
                ObjectId(super::super::foreign::encode_object("gone", "m1")),
            ]));
            let events = mutation_stream(
                std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                    primary,
                    foreign,
                    ObjectLimits {
                        max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                        max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                    },
                    crate::sync::state_cache::seeded(HashMap::new()),
                )),
                input,
                test_bulk(),
                kind,
            )
            .collect::<Vec<_>>()
            .await;
            let outcomes: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    SyncEvent::Batch(batch) => Some(batch.items.iter()),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(outcomes.len(), 2, "{events:?}");
            for outcome in outcomes {
                let BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure)) = outcome else {
                    panic!("an unroutable target is refused, never skipped: {outcome:?}");
                };
                assert_eq!(
                    failure.error.kind(),
                    &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
                );
            }
            assert!(
                requests.lock().unwrap().is_empty(),
                "nothing reaches the wire"
            );
        }
    }

    #[tokio::test]
    async fn absent_bulk_caller_state_keeps_the_unconditional_keyword_path() {
        let requests = Arc::new(StdMutex::new(Vec::new()));
        let (primary, foreign) = mutation_accounts(SuccessfulSetTransport {
            requests: Arc::clone(&requests),
        });
        let events = versioned_stream(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                foreign,
                ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(10).unwrap(),
                },
                crate::sync::state_cache::seeded(std::collections::HashMap::new()),
            )),
            Box::pin(futures::stream::iter([bifrost_types::MailMutationTarget {
                id: ObjectId(pq("m1")),
                expected_version: None,
            }])),
            test_bulk(),
            MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
        )
        .collect::<Vec<_>>()
        .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert!(matches!(
            batch.items.as_slice(),
            [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(_))]
        ));
        let calls = requests.lock().unwrap();
        assert_eq!(
            calls.len(),
            1,
            "absent state on a keyword patch needs no probe"
        );
        assert!(calls[0]["methodCalls"][0][1].get("ifInState").is_none());
    }

    #[test]
    fn flag_add_and_remove_use_dotted_keyword_paths() {
        // RFC 8620 s5.3: a PatchObject removes a key with `null`, never
        // with `false`. Add sets `true`, remove sets `null`, and both ride
        // dotted `keywords/<flag>` paths so unrelated keywords survive.
        let add = set_body(
            &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            &["m1"],
            None,
        );
        assert_eq!(
            add["update"]["m1"]["keywords/$seen"],
            serde_json::json!(true)
        );

        let remove = set_body(
            &MutationKind::Flags(FlagOp::Remove(flags(&["$seen"]))),
            &["m1"],
            None,
        );
        assert_eq!(
            remove["update"]["m1"].get("keywords/$seen"),
            Some(&serde_json::Value::Null),
            "removal must be an explicit null key, not false and not an omission"
        );
        // Neither form assigns the whole `keywords` map.
        assert!(add["update"]["m1"].get("keywords").is_none());
        assert!(remove["update"]["m1"].get("keywords").is_none());
    }

    #[test]
    fn flag_set_replaces_the_whole_keyword_map() {
        let body = set_body(
            &MutationKind::Flags(FlagOp::Set(flags(&["$seen"]))),
            &["m1"],
            Some("s1"),
        );
        assert_eq!(
            body["update"]["m1"]["keywords"],
            serde_json::json!({"$seen": true}),
            "FlagOp::Set is a wholesale replacement, so it assigns the map"
        );
        assert!(body["update"]["m1"].get("keywords/$seen").is_none());
    }

    #[test]
    fn a_flag_patch_applies_removals_after_additions() {
        // `FlagOp::Patch` writes adds then removes into one dotted patch.
        // A flag named in both sets therefore ends up removed - pinning the
        // precedence so a reordering does not silently invert it.
        let body = set_body(
            &MutationKind::Flags(FlagOp::Patch {
                add: flags(&["$seen", "$flagged"]),
                remove: flags(&["$seen"]),
            }),
            &["m1"],
            None,
        );
        assert_eq!(
            body["update"]["m1"]["keywords/$flagged"],
            serde_json::json!(true)
        );
        assert_eq!(
            body["update"]["m1"].get("keywords/$seen"),
            Some(&serde_json::Value::Null),
            "remove is applied last and wins"
        );
    }

    // The former `an_empty_flag_op_short_circuits_to_skipped_outcomes` test is
    // deliberately gone with the `SkipFlags` path it pinned: an empty additive
    // or subtractive flag operation is now a rejected caller error rather than
    // a batch of `Skipped` outcomes. The replacement coverage is
    // `FlagOp::validate` in `bifrost-types` and
    // `an_empty_flag_op_is_rejected_before_wire_or_target_routing` in
    // `sync::factory`, which drives the whole account surface.

    #[test]
    fn a_move_assigns_the_destination_as_the_only_mailbox() {
        // JMAP `bulk_move` is a move, not a copy: assigning the whole
        // `mailboxIds` map (rather than dotted add/remove paths) is what
        // drops the source membership.
        let body = set_body(
            &MutationKind::Move(MailboxId::new("mbx-target")),
            &["m1"],
            Some("s1"),
        );
        assert_eq!(
            body["update"]["m1"]["mailboxIds"],
            serde_json::json!({"mbx-target": true})
        );
    }

    #[test]
    fn a_multi_id_batch_carries_one_update_entry_per_id() {
        let body = set_body(
            &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            &["m1", "m2", "m3"],
            None,
        );
        let update = body["update"].as_object().expect("update is an object");
        assert_eq!(update.len(), 3);
        for id in ["m1", "m2", "m3"] {
            assert_eq!(update[id]["keywords/$seen"], serde_json::json!(true));
        }
    }

    /// Route membership is per OWNER, not per input target. Draining used
    /// to remove the map entry, so the next target for the same owner
    /// re-registered it and appended another `String`; at
    /// `maxObjectsInSet = 1` that is one allocation retained per input item
    /// for the whole run.
    #[test]
    fn a_repeatedly_drained_route_is_registered_exactly_once() {
        let mut buffers = RouteBuffers::new(1);
        for n in 0..64 {
            let due = buffers.push("acct-9".to_string(), ObjectId(format!("m{n}")));
            assert_eq!(due, vec!["acct-9".to_string()]);
            assert!(!buffers.drain("acct-9").is_empty());
        }
        assert_eq!(buffers.remaining(), vec!["acct-9".to_string()]);
    }

    /// A short batch cannot be held hostage by another owner's traffic. The
    /// quiet owner is flushed once `batch_size` further targets have gone
    /// elsewhere - the same wait a full batch already accepts - instead of
    /// waiting for the input stream to end.
    #[test]
    fn a_partial_batch_flushes_once_a_full_batch_of_input_has_passed_it() {
        let mut buffers = RouteBuffers::new(4);
        assert!(
            buffers
                .push("quiet".to_string(), ObjectId("q1".to_string()))
                .is_empty()
        );
        for n in 0..3 {
            assert!(
                buffers
                    .push("busy".to_string(), ObjectId(format!("b{n}")))
                    .is_empty(),
                "nothing is due while both routes are short and freshly fed"
            );
        }

        // The fourth `busy` target both fills that route and ages `quiet`
        // by a full batch worth of input.
        let due = buffers.push("busy".to_string(), ObjectId("b3".to_string()));
        assert_eq!(due, vec!["quiet".to_string(), "busy".to_string()]);
        assert_eq!(buffers.drain("quiet"), vec![ObjectId("q1".to_string())]);
    }

    #[test]
    fn a_short_route_ages_while_other_targets_are_rejected() {
        let mut buffers = RouteBuffers::new(2);
        assert!(
            buffers
                .push("owner".to_owned(), ObjectId("m1".to_owned()))
                .is_empty()
        );
        assert!(buffers.advance(None).is_empty());
        assert_eq!(buffers.advance(None), vec!["owner".to_owned()]);
    }

    /// An emptied route is never re-flushed by the idle sweep, and the
    /// end-of-input drain skips it too.
    #[test]
    fn an_emptied_route_is_not_flushed_again() {
        let mut buffers = RouteBuffers::new(1);
        buffers.push("acct-9".to_string(), ObjectId("m1".to_string()));
        assert!(!buffers.drain("acct-9").is_empty());
        let due = buffers.push("primary".to_string(), ObjectId("m2".to_string()));
        assert_eq!(due, vec!["primary".to_string()]);
        assert!(buffers.drain("acct-9").is_empty());
    }

    #[tokio::test]
    async fn locally_rejected_targets_are_emitted_before_a_wire_termination() {
        let (primary, foreign) = mutation_accounts(FailingSetTransport);
        let foreign_id = ObjectId(super::super::foreign::encode_object("shared", "M9"));
        let mut states = HashMap::new();
        states.insert("primary".to_string(), Some("primary-state".into()));
        states.insert("shared".to_string(), Some("shared-state".into()));
        let states = crate::sync::state_cache::seeded(states);
        let input: AccountStream<ObjectId> = Box::pin(futures::stream::iter(vec![
            ObjectId(pq("m1")),
            ObjectId(pq("m2")),
            foreign_id.clone(),
            ObjectId(pq("m3")),
        ]));

        let events = mutation_stream(
            std::sync::Arc::new(crate::sync::registry::Registry::from_test_states(
                primary,
                foreign,
                ObjectLimits {
                    max_objects_in_get: std::num::NonZeroUsize::new(256).unwrap(),
                    max_objects_in_set: std::num::NonZeroUsize::new(3).unwrap(),
                },
                states,
            )),
            input,
            test_bulk(),
            MutationKind::Move(MailboxId::new(pq("primary-inbox"))),
        )
        .collect::<Vec<_>>()
        .await;

        assert_eq!(events.len(), 2);
        let SyncEvent::Batch(batch) = &events[0] else {
            panic!("locally decided outcomes precede stream termination");
        };
        assert_eq!(batch.items.len(), 1);
        let BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure)) = &batch.items[0] else {
            panic!("the cross-account destination is a local failure");
        };
        assert_eq!(failure.item.0.as_str(), foreign_id.0.as_str());
        assert!(matches!(&events[1], SyncEvent::Terminated(_)));
    }

    /// The owner comparison behind the wire-level rejection, enumerated.
    /// Both operands qualified with the same account is the only
    /// expressible pairing.
    #[test]
    fn a_move_destination_must_name_the_targets_own_account() {
        let foreign_target = ObjectId(super::super::foreign::encode_object("acct-9", "M1"));
        let primary_target = ObjectId(pq("m1"));
        let foreign_box = |account: &str| {
            MutationKind::Move(MailboxId::new(
                super::super::foreign::encode_foreign(account, "mbx").0,
            ))
        };
        let primary_box = MutationKind::Move(MailboxId::new(pq("inbox")));

        assert!(destination_rejection(&primary_box, &primary_target).is_none());
        assert!(destination_rejection(&foreign_box("acct-9"), &foreign_target).is_none());

        // A destination naming no account is not found, not cross-account.
        let ItemOutcome::Failed(failure) = destination_rejection(
            &MutationKind::Move(MailboxId::new("inbox")),
            &primary_target,
        )
        .expect("an unqualified destination is refused") else {
            panic!("a refused destination lands on the item Failed lane");
        };
        assert_eq!(
            failure.error.kind(),
            &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Mailbox)
        );

        // The silent one: a primary mailbox id would otherwise be resolved
        // inside acct-9's namespace.
        let rejected = destination_rejection(&primary_box, &foreign_target)
            .expect("a primary destination cannot receive a foreign message");
        let ItemOutcome::Failed(failure) = rejected else {
            panic!("a cross-account move must land on the item Failed lane");
        };
        assert_eq!(failure.item.0, foreign_target.0);
        assert_eq!(
            failure.error.kind(),
            &AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        );
        assert!(matches!(failure.error.recovery(), RecoveryClass::ClientBug));

        assert!(destination_rejection(&foreign_box("acct-9"), &primary_target).is_some());
        assert!(destination_rejection(&foreign_box("acct-7"), &foreign_target).is_some());

        // Kinds with no destination never reject.
        assert!(destination_rejection(&MutationKind::Destroy, &foreign_target).is_none());
        assert!(
            destination_rejection(
                &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
                &foreign_target,
            )
            .is_none()
        );
    }

    #[test]
    fn an_unanswered_set_id_is_a_reconcilable_partial_response() {
        let outcome = classify_set_response(
            Err(crate::Error::IdUnanswered {
                id: "m1".into(),
                context: crate::core::answer::AnswerContext {
                    method: "Email/set",
                    guarded: false,
                    write: true,
                },
            }),
            ObjectId("m1".to_string()),
            AccountOperation::BulkDestroy,
        );

        let ItemOutcome::Failed(failure) = outcome else {
            panic!("an omitted set answer must fail on the item lane");
        };
        assert_eq!(failure.item.0, "m1");
        assert_eq!(
            failure.error.kind(),
            &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse)
        );
        assert!(failure.error.recovery().requires_reconciliation());
        assert_eq!(
            failure.error.telemetry_fields().transmission_state,
            Some(bifrost_types::TransmissionState::Acknowledged)
        );
    }
    fn replay_transport(
        replies: Vec<bifrost_net::test_support::Canned>,
    ) -> (
        crate::transport_reqwest::ReqwestTransport,
        Arc<bifrost_net::test_support::ScriptedDispatch>,
    ) {
        let script = bifrost_net::test_support::ScriptedDispatch::new(replies);
        let mut policy = bifrost_net::RetryPolicy::default();
        policy.max_attempts = 2;
        policy.initial_backoff = std::time::Duration::ZERO;
        policy.max_backoff = std::time::Duration::ZERO;
        (
            crate::transport_reqwest::ReqwestTransport::scripted_with_retry(&script, policy),
            script,
        )
    }
    #[tokio::test]
    async fn a_503_before_state_mismatch_reconciles_without_replay() {
        use bifrost_net::test_support::canned;
        for ambiguous in [true, false] {
            let mut replies = Vec::new();
            if ambiguous {
                replies.push(canned(
                    reqwest::StatusCode::SERVICE_UNAVAILABLE,
                    b"ambiguous",
                ));
            }
            replies.push(canned(reqwest::StatusCode::OK, br#"{"sessionState":"session-1","methodResponses":[["error",{"type":"stateMismatch"},"s0"]]}"#));
            let (transport, script) = replay_transport(replies);
            let (mail, _) = mutation_accounts(transport);
            let result = apply_batch_with_version(
                &mail,
                &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
                vec![ObjectId("m1".into())],
                Some("caller-old"),
            )
            .await;
            if ambiguous {
                let error = result.err().unwrap();
                assert_eq!(
                    error.kind(),
                    &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse)
                );
                assert!(
                    matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget])
                );
                assert_eq!(script.remaining(), 1);
            } else {
                let batch = result.unwrap();
                let [ItemOutcome::Failed(failure)] = batch.items.as_slice() else {
                    panic!("{batch:?}");
                };
                assert_eq!(failure.error.kind(), &AccountErrorKind::ConcurrencyConflict);
                assert!(matches!(
                    failure.error.recovery(),
                    RecoveryClass::Retry(advice)
                        if advice.disposition == bifrost_types::RetryDisposition::AfterStateRefresh
                ));
            }
            assert_eq!(script.requests().len(), 1);
            let requests = script.requests();
            let body: serde_json::Value =
                serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
            assert_eq!(body["methodCalls"][0][0], "Email/set");
            assert_eq!(body["methodCalls"][0][1]["ifInState"], "caller-old");
        }
    }
    #[tokio::test]
    async fn a_guarded_flag_write_with_an_omitted_id_reconciles() {
        let (transport, script) = replay_transport(vec![bifrost_net::test_support::canned(reqwest::StatusCode::OK, br#"{"sessionState":"session-1","methodResponses":[["Email/set",{"accountId":"primary","oldState":"caller-old","newState":"new"},"s0"]]}"#)]);
        let (mail, _) = mutation_accounts(transport);
        let batch = apply_batch_with_version(
            &mail,
            &MutationKind::Flags(FlagOp::Add(flags(&["$seen"]))),
            vec![ObjectId("m1".into())],
            Some("caller-old"),
        )
        .await
        .unwrap();
        assert!(
            matches!(&batch.items[0], ItemOutcome::Failed(f) if matches!(f.error.recovery(), bifrost_types::RecoveryClass::Reconcile(a) if a.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget]))
        );
        let requests = script.requests();
        let body: serde_json::Value =
            serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(body["methodCalls"][0][1]["ifInState"], "caller-old");
    }
}
