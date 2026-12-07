//! Email/set execution and per-target answers shared by bulk and single doors.
use std::collections::{HashMap, HashSet, hash_map::Entry};

use super::state_cache;
use crate::core::capability::Submission;
use crate::core::query::Filter;
use crate::core::{answer::IdAnswer, id::ObjectState, set::SetResponse};
use crate::email::keyword::Keyword;
use crate::email::{Email, EmailGet, EmailId, EmailSet, Property};
use crate::email_submission::{
    EmailSubmissionGet, EmailSubmissionQuery, Property as SubmissionProperty, UndoStatus,
    query::Filter as SubmissionFilter,
};
use crate::mailbox::MailboxId;
use bifrost_types::{
    AccountError, AccountOperation, BatchFailure, BatchSuccess, ErrorScope, ItemOutcome,
    MutationSuccess, ObjectId,
};
type MailAccount = super::registry::Slot;

/// Outlook users expect narrow edits to survive unrelated mailbox activity.
/// Caller versions and read-dependent selections retain their exact guard:
/// refreshing either could overwrite an edit or destroy a message moved out of Trash.
#[derive(Clone, Copy)]
pub(super) enum Guard<'a> {
    Unconditional,
    Exact(&'a crate::core::id::ObjectState<Email>),
}

impl Guard<'_> {
    pub(super) fn is_guarded(self) -> bool {
        !matches!(self, Self::Unconditional)
    }
}

/// Whether `keyword` lies in the namespace bifrost reserves for the markers
/// it owns on Emails: the hold of a scheduled send that declined its Sent
/// copy (`$bifrost-held`, `$bifrost-hold-<digest>`) and the staging marker
/// of a restamped `draft_send` (`$bifrost-sent-for-<digest>`). RFC 8621
/// keywords are case-insensitive, so the match is too.
///
/// The namespace is private: caller flag writes naming it are refused
/// (`reserved_flag_refusal`), and the public flag views (hydrated messages,
/// flags-only hydration, the inventory flags hash) leave it out, so a
/// client that reads a message's flags, edits one and writes the set back
/// never trips the refusal, and a marker bifrost writes never shows up as
/// a user flag change.
pub(crate) fn is_reserved_keyword(keyword: &str) -> bool {
    const PREFIX: &str = "$bifrost-";
    keyword
        .get(..PREFIX.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(PREFIX))
}

/// The Email's keywords a consumer sees as its flags: every keyword outside
/// the reserved namespace.
pub(crate) fn public_keywords(email: &Email) -> Vec<&str> {
    let mut keywords = email.keywords();
    keywords.retain(|keyword| !is_reserved_keyword(keyword));
    keywords
}

/// Refuse a caller flag operation that names a reserved keyword. Shared by
/// every caller flag door (bulk, versioned bulk and `set_keyword`), so none
/// of them can forge or strip a marker bifrost's own lifecycle rules read.
pub(crate) fn reserved_flag_refusal(
    op: &bifrost_types::FlagOp,
    operation: AccountOperation,
) -> Option<bifrost_types::AccountError> {
    use bifrost_types::FlagOp;
    let named: Vec<&bifrost_types::Flag> = match op {
        FlagOp::Add(flags) | FlagOp::Remove(flags) | FlagOp::Set(flags) => flags.iter().collect(),
        FlagOp::Patch { add, remove } => add.iter().chain(remove.iter()).collect(),
        _ => Vec::new(),
    };
    named
        .into_iter()
        .any(|flag| is_reserved_keyword(flag))
        .then(|| {
            super::error::unsupported_error(
                operation,
                None,
                bifrost_types::UnsupportedReason::FlagOperation,
                "keywords beginning with $bifrost- are reserved for bifrost's own markers",
            )
        })
}

pub(super) async fn execute(
    mail: &MailAccount,
    guard: Guard<'_>,
    make_set: impl FnOnce() -> crate::Result<EmailSet>,
) -> crate::Result<crate::core::set::SetResponse<Email>> {
    let set = make_set()?;
    let set = match guard {
        Guard::Unconditional => set,
        Guard::Exact(state) => set.if_in_state(state.clone()),
    };
    let response = mail.call(set).await?;
    let email_states = &mail.email_states;
    email_states
        .observe_set(state_cache::set_transition(
            response.old_state(),
            response.new_state(),
        ))
        .await;
    Ok(response)
}

/// One answer vocabulary for every mail-set front end. A vanished target
/// is Skipped under the shared absent-target policy: an Outlook user expects
/// it gone from view, without an error or a claim that this call moved it.
/// Partial-commit adapters record Applied writes only, never skipped targets.
pub(super) fn classify_set_response(
    raw: crate::Result<()>,
    id: ObjectId,
    operation: AccountOperation,
) -> ItemOutcome<MutationSuccess> {
    match raw {
        Ok(()) => ItemOutcome::Succeeded(BatchSuccess::new(id.clone(), MutationSuccess::Applied)),
        Err(crate::Error::Set(set_error)) => {
            let ctx = super::error::JmapErrorContext::new(operation);
            let item_scope = Some(ErrorScope::Message {
                id: (id.0.clone()).into(),
            });
            // Only notFound names the mutation subject. blobNotFound names
            // missing input content and cannot establish that the mail is gone.
            if matches!(
                set_error.error_type(),
                crate::core::set::SetErrorType::NotFound
            ) && operation.skips_absent_target()
            {
                ItemOutcome::Succeeded(BatchSuccess::new(id.clone(), MutationSuccess::Skipped))
            } else {
                ItemOutcome::Failed(BatchFailure::new(
                    id.clone(),
                    super::error::set_error_to_account_error(set_error, ctx, item_scope),
                ))
            }
        }
        Err(err) => ItemOutcome::Failed(BatchFailure::new(
            id.clone(),
            super::error::into_account_error(
                err,
                super::error::JmapErrorContext::new(operation).with_scope(ErrorScope::Message {
                    id: (id.0.clone()).into(),
                }),
            ),
        )),
    }
}

pub(super) enum Eligibility {
    Ready(Vec<Keyword>),
    Skip,
    Refused(AccountError),
}

pub(super) struct EligibleWrite {
    pub(super) targets: Vec<(EmailId, Eligibility)>,
    pub(super) response: Option<crate::Result<SetResponse<Email>>>,
}

pub(super) fn message_scope(mail: &MailAccount, id: &EmailId) -> ErrorScope {
    ErrorScope::Message {
        id: ObjectId(mail.public_id(id.as_str())),
    }
}

fn read_refusal(
    mail: &MailAccount,
    id: &EmailId,
    operation: AccountOperation,
    error: crate::Error,
) -> AccountError {
    super::error::into_account_error(
        error,
        super::error::JmapErrorContext::new(operation).with_scope(message_scope(mail, id)),
    )
    .into_builder()
    .idempotency_override(true)
    .try_build()
    .expect("valid eligibility read refusal")
}

fn scoped_read_refusal(mail: &MailAccount, id: &EmailId, error: AccountError) -> AccountError {
    error
        .into_builder()
        .scope(message_scope(mail, id))
        .idempotency_override(true)
        .try_build()
        .expect("valid eligibility read refusal")
}

fn scheduled_refusal(mail: &MailAccount, id: &EmailId, operation: AccountOperation) -> Eligibility {
    Eligibility::Refused(super::error::unsupported_error(
        operation,
        Some(message_scope(mail, id)),
        bifrost_types::UnsupportedReason::RequestShape,
        "a scheduled send; cancel or reschedule it from the scheduled queue",
    ))
}

enum PendingPage {
    Complete(HashSet<EmailId>),
    Overflow,
    Vanished(crate::Error),
}

async fn pending_page(
    owner: &super::registry::Slot<Submission>,
    emails: &HashSet<EmailId>,
    limit: usize,
) -> crate::Result<PendingPage> {
    let mut ordered: Vec<_> = emails.iter().collect();
    ordered.sort_unstable_by(|left, right| left.as_str().cmp(right.as_str()));
    let mut request = owner.build();
    let query = request.call(
        EmailSubmissionQuery::new()
            .filter(Filter::and([
                SubmissionFilter::email_ids(ordered.into_iter().cloned()),
                SubmissionFilter::undo_status(UndoStatus::Pending),
            ]))
            .limit(limit)
            .calculate_total(true),
    )?;
    // JMAP includes id even when only emailId is requested.
    let get = request.call(
        EmailSubmissionGet::new()
            .ids_ref(query.result_reference("/ids"))
            .properties([SubmissionProperty::EmailId]),
    )?;
    let mut response = request.send().await?;
    let page = response.get(&query)?;
    let ids = page.ids();
    let applied = page.limit().unwrap_or(limit).min(limit);
    if page.position() != 0
        || ids.len() > applied
        || page.total().is_some_and(|total| total < ids.len())
        || ids.iter().any(|id| id.as_str().is_empty())
        || ids.iter().collect::<HashSet<_>>().len() != ids.len()
    {
        return Err(crate::Error::MissingResponseField(
            "a valid first pending EmailSubmission/query page",
        ));
    }
    let complete = page
        .total()
        .map_or(ids.len() < applied, |total| total == ids.len());
    let rows = response.get(&get)?;
    let mut pending = HashSet::new();
    for id in ids {
        let answer = rows.answer(id, |row| row.id() == Some(id));
        if matches!(answer, IdAnswer::NotFound(_)) {
            // A vanished Submission leaves the Email's eligibility unknown.
            return Ok(PendingPage::Vanished(crate::Error::IdUnanswered {
                id: id.to_string(),
                context: rows.answer_context,
            }));
        }
        let row = answer.into_result(id.as_str(), rows.answer_context)?;
        let email = row.email_id().filter(|id| emails.contains(*id)).ok_or(
            crate::Error::MissingResponseField("a matching EmailSubmission/get emailId"),
        )?;
        pending.insert(email.clone());
    }
    // For one Email a single correlated pending row proves the refusal,
    // regardless of how many additional submissions the query matched.
    if complete {
        Ok(PendingPage::Complete(pending))
    } else if limit > 1 || emails.len() > 1 {
        Ok(PendingPage::Overflow)
    } else if !pending.is_empty() {
        Ok(PendingPage::Complete(pending))
    } else {
        Err(crate::Error::MissingResponseField(
            "a complete pending EmailSubmission/query result",
        ))
    }
}

async fn pending_submissions(
    owner: &super::registry::Slot<Submission>,
    emails: &HashSet<EmailId>,
    limit: usize,
) -> crate::Result<PendingPage> {
    match pending_page(owner, emails, limit).await? {
        PendingPage::Vanished(_) => match pending_page(owner, emails, limit).await? {
            PendingPage::Vanished(error) => Err(error),
            page => Ok(page),
        },
        page => Ok(page),
    }
}

async fn refuse_pending(
    mail: &MailAccount,
    operation: AccountOperation,
    targets: &mut [(EmailId, Eligibility)],
) {
    if !matches!(
        operation,
        AccountOperation::BulkMove
            | AccountOperation::BulkDestroy
            | AccountOperation::AddToContainer
            | AccountOperation::RemoveFromContainer
    ) || mail
        .client()
        .session()
        .account(mail.id_str())
        .and_then(|account| account.submission_capabilities())
        .is_none()
    {
        return;
    }

    let emails: HashSet<_> = targets
        .iter()
        .filter(|(_, decision)| matches!(decision, Eligibility::Ready(_)))
        .map(|(id, _)| id.clone())
        .collect();
    if emails.is_empty() {
        return;
    }
    // Moving a scheduled message to Trash looks like cancellation to an
    // Outlook user. Require proof before any move, membership edit or expunge.
    let error_context = super::error::JmapErrorContext::new(operation);
    let map_error = |error| super::error::into_account_error(error, error_context.clone());
    let page = match mail.view::<Submission>() {
        Ok(owner) => {
            match pending_submissions(&owner, &emails, mail.limits.max_objects_in_get.get()).await {
                Ok(PendingPage::Overflow) => {
                    let mut outcomes = HashMap::new();
                    for (id, decision) in targets {
                        if !matches!(decision, Eligibility::Ready(_)) {
                            continue;
                        }
                        let page = match outcomes.entry(id.clone()) {
                            Entry::Occupied(entry) => entry.into_mut(),
                            Entry::Vacant(entry) => entry.insert(
                                pending_submissions(&owner, &HashSet::from([id.clone()]), 1)
                                    .await
                                    .map_err(map_error),
                            ),
                        };
                        apply_pending_page(mail, operation, id, decision, page);
                    }
                    return;
                }
                page => page,
            }
        }
        Err(error) => Err(error),
    }
    .map_err(map_error);
    for (id, decision) in targets {
        apply_pending_page(mail, operation, id, decision, &page);
    }
}

fn apply_pending_page(
    mail: &MailAccount,
    operation: AccountOperation,
    id: &EmailId,
    decision: &mut Eligibility,
    page: &Result<PendingPage, AccountError>,
) {
    if matches!(decision, Eligibility::Ready(_)) {
        match page {
            Ok(PendingPage::Complete(pending)) if pending.contains(id) => {
                *decision = scheduled_refusal(mail, id, operation);
            }
            Ok(PendingPage::Complete(_)) => {}
            Err(error) => {
                *decision = Eligibility::Refused(scoped_read_refusal(mail, id, error.clone()));
            }
            Ok(PendingPage::Overflow | PendingPage::Vanished(_)) => {
                unreachable!("single-Email overflow and repeated vanishing resolve before dispatch")
            }
        }
    }
}

pub(super) async fn write_eligible(
    mail: &MailAccount,
    ids: &[EmailId],
    operation: AccountOperation,
    expected: Option<&ObjectState<Email>>,
    in_mailbox: Option<&MailboxId>,
    make_set: impl Fn(&[(EmailId, &[Keyword])]) -> crate::Result<EmailSet>,
) -> EligibleWrite {
    // Retry a proven conflict once, rebuilding both the eligibility proof
    // and the outgoing patch. Never refresh a guard around an old selection.
    for retry in [expected.is_none(), false] {
        let cached_before_read = mail.email_states.guard().await;
        let mut state = expected.cloned();
        let mut conflict = false;
        let mut targets = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(mail.limits.max_objects_in_get.get()) {
            let mut properties = vec![Property::Id, Property::Keywords];
            if in_mailbox.is_some() {
                properties.push(Property::MailboxIds);
            }
            let response = mail
                .call(
                    EmailGet::new()
                        .ids(chunk.iter().cloned())
                        .properties(properties),
                )
                .await;
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    let error = super::error::into_account_error(
                        error,
                        super::error::JmapErrorContext::new(operation),
                    );
                    for id in chunk {
                        let scoped = scoped_read_refusal(mail, id, error.clone());
                        targets.push((id.clone(), Eligibility::Refused(scoped)));
                    }
                    continue;
                }
            };
            let observation = response.state();
            for id in chunk {
                let answer = response.answer(id, |email| email.id() == Some(id));
                let decision = match answer {
                    IdAnswer::NotFound(_) if operation.skips_absent_target() => Eligibility::Skip,
                    IdAnswer::Ok(email) if observation.is_empty() || !email.has_keywords() => {
                        let field = if observation.is_empty() {
                            "nonempty Email/get state"
                        } else {
                            "Email keywords"
                        };
                        Eligibility::Refused(read_refusal(
                            mail,
                            id,
                            operation,
                            crate::Error::MissingResponseField(field),
                        ))
                    }
                    // A held Email, or one under a reschedule claim: a
                    // filed schedule mid-reschedule has no pending row
                    // between its cancel and its replacement, and only its
                    // markers, read under this write's own guard, fence it.
                    IdAnswer::Ok(email)
                        if super::pim::held_send::carries_hold(email)
                            || !super::pim::held_send::operation_markers(email).is_empty() =>
                    {
                        scheduled_refusal(mail, id, operation)
                    }
                    IdAnswer::Ok(email) if in_mailbox.is_some() && !email.has_mailbox_ids() => {
                        Eligibility::Refused(read_refusal(
                            mail,
                            id,
                            operation,
                            crate::Error::MissingResponseField("Email mailboxIds"),
                        ))
                    }
                    IdAnswer::Ok(email)
                        if in_mailbox
                            .is_some_and(|mailbox| !email.mailbox_ids().contains(&mailbox)) =>
                    {
                        Eligibility::Skip
                    }
                    IdAnswer::Ok(email) => {
                        let state = state.get_or_insert_with(|| observation.clone());
                        conflict |= state != observation;
                        Eligibility::Ready(
                            email
                                .keywords
                                .iter()
                                .flat_map(crate::core::object_set::ObjectSet::iter)
                                .filter(|keyword| is_reserved_keyword(keyword.as_str()))
                                .cloned()
                                .collect(),
                        )
                    }
                    other => Eligibility::Refused(read_refusal(
                        mail,
                        id,
                        operation,
                        other
                            .into_result(id.as_str(), response.answer_context)
                            .expect_err("no correlated success"),
                    )),
                };
                targets.push((id.clone(), decision));
            }
        }
        if conflict {
            if retry {
                continue;
            }
            for (id, decision) in &mut targets {
                if matches!(decision, Eligibility::Ready(_)) {
                    *decision = Eligibility::Refused(super::error::eligibility_conflict(
                        operation,
                        message_scope(mail, id),
                    ));
                }
            }
        }
        refuse_pending(mail, operation, &mut targets).await;
        let ready: Vec<_> = targets
            .iter()
            .filter_map(|(id, decision)| match decision {
                Eligibility::Ready(keywords) => Some((id.clone(), keywords.as_slice())),
                _ => None,
            })
            .collect();
        let response = if ready.is_empty() {
            None
        } else {
            let state = state.as_ref().expect("ready targets have a common state");
            // Preserve cache continuity for the response's transition. The
            // cache can keep a newer observation while this set keeps its
            // own exact read guard.
            mail.email_states
                .observe_probe(cached_before_read.as_ref(), state.clone())
                .await;
            let response = execute(mail, Guard::Exact(state), || make_set(&ready)).await;
            if retry
                && response
                    .as_ref()
                    .is_err_and(super::error::is_state_mismatch)
            {
                continue;
            }
            Some(response)
        };
        return EligibleWrite { targets, response };
    }
    unreachable!("the final attempt always returns")
}

pub(crate) async fn probe_email_state(
    mail: &MailAccount,
) -> crate::Result<crate::core::id::ObjectState<Email>> {
    let state = mail
        .call(EmailGet::new().ids(Vec::<EmailId>::new()))
        .await?
        .into_state();
    // An Outlook user expects a usable concurrency guard, never an empty token.
    if state.as_str().is_empty() {
        return Err(crate::Error::MissingResponseField(
            "nonempty Email/get state",
        ));
    }
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reserved_namespace_is_matched_case_insensitively() {
        assert!(is_reserved_keyword("$bifrost-held"));
        assert!(is_reserved_keyword("$BIFROST-sent-for-ab"));
        assert!(!is_reserved_keyword("$bifrost"));
        assert!(!is_reserved_keyword("$seen"));
        assert!(!is_reserved_keyword("bifrost-held"));
    }

    /// The public flag view leaves bifrost's markers out, so the inventory
    /// hash and hydrated flags of a held Email read as its user flags only,
    /// and writing them back never trips the reserved-keyword refusal.
    #[test]
    fn public_keywords_leave_out_the_reserved_namespace() {
        let email: Email = serde_json::from_value(serde_json::json!({
            "id": "e1",
            "keywords": {"$seen": true, "$bifrost-held": true, "$bifrost-hold-ab": true}
        }))
        .unwrap();
        assert_eq!(public_keywords(&email), vec!["$seen"]);
        assert_eq!(
            super::super::inventory::flags_hash(&email),
            bifrost_types::canonical_flags_hash(["$seen"])
        );
    }

    #[test]
    fn absent_subject_policy_distinguishes_mail_edits_from_missing_inputs() {
        for (operation, error_type, skipped) in [
            (AccountOperation::UpdateFlags, "notFound", true),
            (AccountOperation::BulkMove, "notFound", true),
            (AccountOperation::SetKeyword, "notFound", true),
            (AccountOperation::DraftSend, "notFound", false),
            (AccountOperation::UpdateFlags, "blobNotFound", false),
        ] {
            let error = serde_json::from_value(serde_json::json!({"type": error_type})).unwrap();
            let outcome = classify_set_response(
                Err(crate::Error::Set(error)),
                ObjectId("message".into()),
                operation,
            );
            if skipped {
                assert!(matches!(outcome, ItemOutcome::Succeeded(success)
                    if matches!(success.output, MutationSuccess::Skipped)));
            } else {
                assert!(matches!(outcome, ItemOutcome::Failed(_)));
            }
        }
    }
}
