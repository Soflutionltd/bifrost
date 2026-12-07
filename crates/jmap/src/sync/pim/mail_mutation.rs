//! Single-target and thread mail mutations with partial progress.

use super::containers::role_mailbox;
use super::{MailAccount, to_acct_err};
use crate::email::{Email, EmailId, EmailSet, keyword::Keyword};
use crate::mailbox::MailboxId;
use crate::sync::error::finish_partial;
use crate::sync::mail_set::{self, Eligibility};
use crate::thread::{ThreadGet, ThreadId as JmapThreadId};
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, Application, ContainerId, ErrorScope,
    FolderRole, Importance, MutationTarget, ObjectId, PartialCommitBuilder, PrimaryLeg, StepEffect,
    StepReplay, StepTargets, TargetRef, TargetRole, ThreadId,
};

const SEEN_KEYWORD: &str = "$seen";
const IMPORTANT_KEYWORD: &str = "$important";
pub(crate) fn add_to_container(
    mail: MailAccount,
    target: MutationTarget,
    container: ContainerId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        patch_mailbox_membership(
            &mail,
            target,
            container,
            true,
            AccountOperation::AddToContainer,
        )
        .await
    })
}

pub(crate) fn remove_from_container(
    mail: MailAccount,
    target: MutationTarget,
    container: ContainerId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        patch_mailbox_membership(
            &mail,
            target,
            container,
            false,
            AccountOperation::RemoveFromContainer,
        )
        .await
    })
}

pub(crate) fn set_keyword(
    mail: MailAccount,
    target: MutationTarget,
    keyword: bifrost_types::Flag,
    value: bool,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        if crate::sync::mail_set::is_reserved_keyword(keyword.as_str()) {
            return Err(crate::sync::error::unsupported_error(
                AccountOperation::SetKeyword,
                None,
                bifrost_types::UnsupportedReason::FlagOperation,
                "keywords beginning with $bifrost- are reserved for bifrost's own markers",
            ));
        }
        let keyword = crate::email::keyword::Keyword::parse(keyword.as_str())
            .map_err(to_acct_err(AccountOperation::SetKeyword))?;
        let ids = resolve_target(&mail, target, AccountOperation::SetKeyword).await?;
        if value && keyword.as_str() == crate::email::DRAFT_KEYWORD {
            return apply_eligible(&mail, &ids, AccountOperation::SetKeyword, None, |targets| {
                let mut set = EmailSet::new();
                for (id, _) in targets {
                    set.update(id.clone()).keyword(&keyword, true);
                }
                set
            })
            .await
            .finish(StepEffect::Updated);
        }
        let batch_size =
            crate::sync::capabilities::set_batch_size(mail.limits.max_objects_in_set.get());
        let mut progress = SetProgress::default().with_owner(mail.id_str());
        for chunk in ids.chunks(batch_size) {
            let keyword_for_set = keyword.clone();
            let ids_for_set = chunk.to_vec();
            let mut response =
                match send_email_set(&mail, AccountOperation::SetKeyword, move || {
                    let mut set = EmailSet::new();
                    for id in &ids_for_set {
                        set.update(id.clone()).keyword(&keyword_for_set, value);
                    }
                    set
                })
                .await
                {
                    Ok(response) => response,
                    Err(error) => {
                        progress.call_failure(chunk, error);
                        break;
                    }
                };
            for id in chunk {
                progress.item(id, response.updated(id), AccountOperation::SetKeyword);
            }
            if progress.is_failed() {
                break;
            }
        }
        progress.finish(StepEffect::Updated)
    })
}

pub(crate) fn set_is_read(
    mail: MailAccount,
    target: MutationTarget,
    is_read: bool,
) -> AccountFuture<Result<(), AccountError>> {
    set_keyword(mail, target, SEEN_KEYWORD.into(), is_read)
}

/// Exclusive importance overwrite via the `$important` keyword. JMAP's
/// model is two-valued: `High` sets `$important`, `Normal`/`Low` clear
/// it. One `Email/set` keyword update, no expand-into-two.
pub(crate) fn set_importance(
    mail: MailAccount,
    target: MutationTarget,
    level: Importance,
) -> AccountFuture<Result<(), AccountError>> {
    set_keyword(
        mail,
        target,
        IMPORTANT_KEYWORD.into(),
        importance_sets_important_keyword(level),
    )
}

/// JMAP's two-valued importance mapping: `High` sets `$important`,
/// `Normal`/`Low` clear it.
pub(super) fn importance_sets_important_keyword(level: Importance) -> bool {
    matches!(level, Importance::High)
}

/// Progress is collected in wire ids and reported in the consumer ids
/// reads return, qualified with `owner`, the account the writes went to.
#[derive(Default)]
pub(super) struct SetProgress {
    pub(super) owner: String,
    pub(super) committed: Vec<EmailId>,
    failed: Vec<FailedSet>,
}
struct FailedSet {
    pub(super) ids: Vec<EmailId>,
    pub(super) application: Application,
    pub(super) error: AccountError,
}
impl SetProgress {
    pub(super) fn with_owner(mut self, owner: &str) -> Self {
        owner.clone_into(&mut self.owner);
        self
    }

    fn public(&self, id: &EmailId) -> ObjectId {
        ObjectId(crate::sync::foreign::encode_object(
            &self.owner,
            id.as_str(),
        ))
    }
    pub(super) fn is_failed(&self) -> bool {
        !self.failed.is_empty()
    }
    pub(super) fn append(&mut self, other: Self) {
        self.committed.extend(other.committed);
        self.failed.extend(other.failed);
    }
    pub(super) fn call_failure(&mut self, ids: &[EmailId], error: AccountError) {
        self.failed.push(FailedSet {
            ids: ids.to_vec(),
            application: Application::from_leaf(&error),
            error,
        });
    }
    /// Record one id's `Email/set` answer with its request-stamped guard.
    /// An unanswered or self-contradicted id is `Uncertain` explicitly: for an
    /// idempotent unguarded op its PartialResponse leaf advises a same-request
    /// retry, which `from_leaf` would read as `NotApplied`.
    pub(super) fn item(
        &mut self,
        id: &EmailId,
        result: crate::Result<impl Sized>,
        op: AccountOperation,
    ) {
        let missing = matches!(
            &result,
            Err(crate::Error::IdUnanswered { .. } | crate::Error::IdContradicted { .. })
        );
        let outcome =
            crate::sync::mail_set::classify_set_response(result.map(|_| ()), self.public(id), op);
        match outcome {
            bifrost_types::ItemOutcome::Succeeded(success) => {
                if matches!(success.output, bifrost_types::MutationSuccess::Applied) {
                    self.committed.push(id.clone());
                }
            }
            bifrost_types::ItemOutcome::Failed(failure) => {
                let application = if missing {
                    Application::Uncertain
                } else {
                    Application::from_leaf(&failure.error)
                };
                self.failed.push(FailedSet {
                    ids: vec![id.clone()],
                    application,
                    error: failure.error,
                });
            }
            // The mail-set classifier `mail_set::classify_set_response` never produces
            // this lane today. Should they start to, the honest record is
            // an uncertain application, never a panic in a user's write.
            bifrost_types::ItemOutcome::Uncertain(uncertain) => {
                self.failed.push(FailedSet {
                    ids: vec![id.clone()],
                    application: Application::Uncertain,
                    error: uncertain.error,
                });
            }
        }
    }

    pub(super) fn finish(mut self, effect: StepEffect) -> Result<(), AccountError> {
        // Progress is collected in wire ids, but an Outlook user can
        // correlate only the owner-qualified identities returned by reads.
        let owner = self.owner.clone();
        let targets = |ids: &[EmailId]| {
            StepTargets::complete(
                ids.iter()
                    .map(|id| {
                        TargetRef::new(
                            TargetRole::Subject,
                            ErrorScope::Message {
                                id: ObjectId(crate::sync::foreign::encode_object(
                                    &owner,
                                    id.as_str(),
                                )),
                            },
                        )
                    })
                    .collect(),
            )
        };
        if self.failed.is_empty() {
            return Ok(());
        }
        let failure = self.failed.remove(0);
        if self.failed.is_empty()
            && self.committed.is_empty()
            && failure.application != Application::Uncertain
        {
            return Err(failure.error);
        }
        let primary = PrimaryLeg::new(
            effect,
            targets(&failure.ids),
            StepReplay::Repeatable,
            failure.application,
        );
        let error = failure.error;
        let mut record = PartialCommitBuilder::new(primary);
        for id in self.committed {
            record.committed(effect, targets(&[id]), StepReplay::Repeatable);
        }
        for failure in self.failed {
            record.failed_sibling(
                Some(effect),
                targets(&failure.ids),
                StepReplay::Repeatable,
                failure.application,
                failure.error,
            );
        }
        Err(finish_partial(error, record))
    }
}

pub(crate) fn move_thread(
    mail: MailAccount,
    thread: ThreadId,
    target: ContainerId,
    source: Option<ContainerId>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let mutation_target = MutationTarget::Thread(thread);
        cross_account_container(&mutation_target, &target, AccountOperation::BulkMove)?;
        if let Some(source) = source.as_ref() {
            cross_account_container(
                &mutation_target,
                source,
                AccountOperation::RemoveFromContainer,
            )?;
        }
        // Resolved ONCE, before either leg. Re-resolving between the legs
        // let a message delivered to the thread in between be removed from
        // the source having never been added to the target.
        let ids = resolve_target(&mail, mutation_target, AccountOperation::BulkMove).await?;
        let mut progress =
            patch_mailbox_membership_of(&mail, &ids, target, true, AccountOperation::BulkMove)
                .await;
        if let Some(source) = source {
            // A member enters the source leg only after its destination
            // update was acknowledged. Check the hold again at that leg.
            let completed = progress.committed.clone();
            progress.append(
                patch_mailbox_membership_of(
                    &mail,
                    &completed,
                    source,
                    false,
                    AccountOperation::RemoveFromContainer,
                )
                .await,
            );
        }
        progress.finish(StepEffect::Updated)
    })
}

pub(crate) fn delete_thread(
    mail: MailAccount,
    thread: ThreadId,
    current: Option<ContainerId>,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let trash_mailbox =
            role_mailbox(&mail, FolderRole::Trash, AccountOperation::BulkDestroy).await?;
        // `role_mailbox` ran against the account the thread id routed to,
        // so it answered a NATIVE mailbox id in that account. Every other
        // container id crossing this boundary - the caller's `current`, the
        // ids `containers_list` mints - is owner-qualified, and
        // `cross_account_container` compares the two owners before anything
        // is sent. Mint the trash id in the routed account's namespace so
        // the comparison sees one account.
        let trash = ContainerId(mail.public_id(trash_mailbox.as_str()));
        // Mailbox ids are opaque and case-sensitive. An Outlook user deleting
        // from another folder expects a move to Trash, never an expunge merely
        // because that folder's id differs from Trash only in case.
        let already_in_trash = current.as_ref().is_some_and(|id| id == &trash);
        if already_in_trash {
            let mut ids = resolve_target(
                &mail,
                MutationTarget::Thread(thread),
                AccountOperation::BulkDestroy,
            )
            .await?;
            let mut seen = std::collections::HashSet::new();
            ids.retain(|id| seen.insert(id.clone()));
            // The caller's container identifies the thread view. The
            // guarded read proves Trash membership for each expunged Email.
            apply_eligible(
                &mail,
                &ids,
                AccountOperation::BulkDestroy,
                Some(&trash_mailbox),
                |targets| EmailSet::new().destroy(targets.iter().map(|(id, _)| id.clone())),
            )
            .await
            .finish(StepEffect::Deleted)
        } else {
            move_thread(mail, thread, trash, current).await
        }
    })
}

pub(super) async fn apply_eligible(
    mail: &MailAccount,
    ids: &[EmailId],
    op: AccountOperation,
    trash: Option<&MailboxId>,
    make_set: impl Fn(&[(EmailId, &[Keyword])]) -> EmailSet + Send + Sync,
) -> SetProgress {
    let size = crate::sync::capabilities::set_batch_size(mail.limits.max_objects_in_set.get());
    let mut progress = SetProgress::default().with_owner(mail.id_str());
    for chunk in ids.chunks(size) {
        let write =
            mail_set::write_eligible(mail, chunk, op, trash, |targets| Ok(make_set(targets))).await;
        let mut submitted = Vec::new();
        for (id, decision) in write.targets {
            match decision {
                Eligibility::Skip => {}
                Eligibility::Stopped => unreachable!("single writes have no bulk stop"),
                Eligibility::Ready(_) => submitted.push(id),
                Eligibility::Refused(error) => progress.failed.push(FailedSet {
                    ids: vec![id],
                    application: Application::NotApplied,
                    error,
                }),
            }
        }
        match write.response {
            Some(Ok(mut response)) => {
                for id in submitted {
                    if trash.is_some() {
                        progress.item(&id, response.destroyed(&id), op);
                    } else {
                        progress.item(&id, response.updated(&id), op);
                    }
                }
            }
            Some(Err(error)) => {
                progress.call_failure(&submitted, to_acct_err(op)(error));
                break;
            }
            None => {}
        }
    }
    progress
}

async fn patch_mailbox_membership(
    mail: &MailAccount,
    target: MutationTarget,
    container: ContainerId,
    value: bool,
    op: AccountOperation,
) -> Result<(), AccountError> {
    cross_account_container(&target, &container, op)?;
    let ids = resolve_target(mail, target, op).await?;
    patch_mailbox_membership_of(mail, &ids, container, value, op)
        .await
        .finish(StepEffect::Updated)
}

/// Guard membership patches over ids already resolved in the owning account.
/// The caller checks that the container names the same owner.
pub(super) async fn patch_mailbox_membership_of(
    mail: &MailAccount,
    ids: &[EmailId],
    container: ContainerId,
    value: bool,
    op: AccountOperation,
) -> SetProgress {
    let mailbox = MailboxId::new(mail.wire(&container.0));
    apply_eligible(mail, ids, op, None, |targets| {
        let mut set = EmailSet::new();
        for (id, _) in targets {
            set.update(id.clone()).mailbox_id(&mailbox, value);
        }
        set
    })
    .await
}

async fn resolve_target(
    mail: &MailAccount,
    target: MutationTarget,
    op: AccountOperation,
) -> Result<Vec<EmailId>, AccountError> {
    match target {
        MutationTarget::Message(id) => Ok(vec![EmailId::new(mail.wire(&id.0).to_owned())]),
        MutationTarget::Thread(thread) => {
            // Same rule as the `Message` arm above: the account layer has
            // already selected `mail` from the thread id's owner, so strip
            // the qualification only when it names this exact account. The
            // account layer refuses an unroutable id before it gets here;
            // anything else stays literal, which names no real thread.
            let wire_id = JmapThreadId::new(mail.wire(&thread.0).to_owned());
            let response = mail
                .call(
                    ThreadGet::new()
                        .ids([wire_id.clone()])
                        .properties([crate::thread::Property::EmailIds]),
                )
                .await
                .map_err(to_acct_err(op))?;
            // The operation is the MUTATION being performed, not
            // `HydrateThread`: the thread lookup here only expands a
            // mutation target, and mislabelling it sends the caller a
            // hydration failure for an operation it never issued. The row
            // is correlated to the requested id: an unrelated thread's
            // `emailIds` would move, flag or destroy another conversation,
            // and a silent or contradictory answer proves no membership.
            let scope = bifrost_types::ErrorScope::Thread {
                id: (thread.0.clone()).into(),
            };
            let resolved = response
                .answer(&wire_id, |row| row.id() == &wire_id)
                .into_result(&thread.0, response.answer_context)
                .map_err(crate::sync::error::scoped_answer_error(op, scope))?;
            resolved
                .email_ids()
                .ok_or_else(|| {
                    to_acct_err(op)(crate::Error::MissingResponseField("Thread/get.emailIds"))
                })
                .map(ToOwned::to_owned)
        }
        _ => Err(crate::sync::error::unsupported_error(
            op,
            None,
            bifrost_types::UnsupportedReason::RequestShape,
            "JMAP does not support this mutation target",
        )),
    }
}

/// Refuse a container membership patch whose object and whose container
/// belong to different JMAP accounts.
///
/// The account layer routes the `Email/set` by the TARGET's owner but takes
/// the container id as given, and the server resolves both operands inside
/// that one `accountId`. So one account's container id addressed to another
/// account does not fail: it names whatever mailbox that account holds under
/// the same id, and the message is filed somewhere the caller never asked
/// for with no error reported. Compare owners before anything is sent. A
/// thread target declares its owner the same way a message does, so the two
/// arms are symmetric; other target shapes keep `resolve_target`'s
/// `Unsupported` classification and are left alone here. A container id
/// naming no account is refused by name as not found: its owner is unknown,
/// not another account's.
///
/// `Request(Malformed)` matches bifrost-graph's cross-mailbox `bulk_move`
/// rejection: the caller asked for something one endpoint cannot express.
pub(super) fn cross_account_container(
    target: &MutationTarget,
    container: &ContainerId,
    op: AccountOperation,
) -> Result<(), AccountError> {
    let (target_id, target_owner) = match target {
        MutationTarget::Message(id) => (
            id.0.as_str(),
            crate::sync::foreign::JmapRef::parse(&id.0).owner.account(),
        ),
        MutationTarget::Thread(thread) => (
            thread.0.as_str(),
            crate::sync::foreign::JmapRef::parse(&thread.0)
                .owner
                .account(),
        ),
        _ => return Ok(()),
    };
    let container_ref = crate::sync::foreign::JmapRef::parse(&container.0);
    let container_owner = container_ref.owner.account();
    if crate::sync::foreign::JmapRef::parse(target_id).same_owner(container_ref) {
        return Ok(());
    }
    if container_ref.is_legacy() {
        return Err(crate::sync::error::no_route(
            op,
            bifrost_types::ResourceKind::Mailbox,
            &container.0,
            ErrorScope::Mailbox {
                id: container.0.clone().into(),
            },
        ));
    }
    Err(crate::sync::error::cross_account_destination(
        op,
        target_id,
        target_owner,
        &container.0,
        container_owner,
    ))
}

pub(super) async fn send_email_set<F>(
    mail: &MailAccount,
    op: AccountOperation,
    make_set: F,
) -> Result<crate::core::set::SetResponse<Email>, AccountError>
where
    F: FnOnce() -> EmailSet,
{
    let mut set = Some(make_set());
    crate::sync::mail_set::execute(mail, crate::sync::mail_set::Guard::Unconditional, || {
        Ok(set.take().expect("unconditional set is sent once"))
    })
    .await
    .map_err(to_acct_err(op))
}
