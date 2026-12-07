//! Draft editing and attachment upload doors.

use super::body::{build_email_create_from_draft, encode_attachment_handle};
use super::containers::role_mailbox;
use super::{MailAccount, to_acct_err};
use crate::email::{EmailId, EmailSet};
use crate::sync::error::answer_error;
use crate::sync::state_cache;
use bifrost_types::{AccountError, AccountFuture, AccountOperation, AccountStream, FolderRole};
use bytes::Bytes;
use futures::StreamExt;

pub(crate) fn attachment_upload<C: crate::core::capability::Capability>(
    mail: crate::sync::registry::Slot<C>,
    mut bytes: AccountStream<Result<Bytes, AccountError>>,
    mime: String,
) -> AccountFuture<Result<bifrost_types::AttachmentHandle, AccountError>> {
    Box::pin(async move {
        let state = mail.client().session_state();
        let max = crate::sync::capabilities::upload_size_limit(state.session())?;
        let mut data = Vec::new();
        while let Some(chunk) = bytes.next().await {
            let chunk = chunk?;
            // Check before copying or allocating. Subtraction avoids overflow
            // even when the advertised maximum is usize::MAX.
            if chunk.len() > max - data.len() {
                return Err(to_acct_err(AccountOperation::AttachmentUpload)(
                    crate::Error::UploadSizeLimit {
                        max,
                        size: data.len().saturating_add(chunk.len()),
                    },
                ));
            }
            // Keep geometric growth within the advertised limit.
            let size = data.len() + chunk.len();
            if size > data.capacity() {
                let capacity = data.capacity().saturating_mul(2).max(size).min(max);
                data.reserve_exact(capacity - data.len());
            }
            data.extend_from_slice(&chunk);
        }
        let blob = mail
            .upload(data, Some(&mime))
            .await
            .map_err(to_acct_err(AccountOperation::AttachmentUpload))?;
        Ok(bifrost_types::AttachmentHandle(encode_attachment_handle(
            mail.id_str(),
            blob.blob_id.as_str(),
            Some(&mime),
        )))
    })
}

// Preserve an explicitly supplied From (including a clear). For an
// identity-only save, persist the sender the user chose. Runs on the
// caller's patch, before any merge with a stored draft, so a stored From
// never masks the identity the caller asked for.
pub(super) async fn apply_draft_identity(
    mail: &MailAccount,
    mut patch: bifrost_types::DraftPatch,
    operation: AccountOperation,
) -> Result<bifrost_types::DraftPatch, AccountError> {
    // An identity naming another account (or none) is refused even beside
    // an explicit From, which skips the lookup below: the draft must not
    // record a persona of somebody else's account.
    if let Some(identity) = patch.identity.as_ref() {
        super::settings::selected_identity_native(mail, identity, operation)?;
    }
    if let (None, Some(identity)) = (&patch.from, patch.identity.as_ref()) {
        let selected = super::settings::primary_sending_identity(mail, identity)
            .await
            .map_err(|error| {
                error
                    .into_builder()
                    .operation(operation)
                    .try_build()
                    .expect("valid JMAP draft identity error")
            })?;
        if Some(selected.id.as_str())
            != crate::sync::foreign::JmapRef::parse(&identity.0).native_in(mail.id_str())
        {
            return Err(crate::sync::error::unsupported_error(
                operation,
                None,
                bifrost_types::UnsupportedReason::IdentitySelection,
                "JMAP did not return the requested sending identity",
            ));
        }
        patch.from = Some(Some(bifrost_types::Address {
            name: selected.name,
            address: selected.email,
        }));
    }
    Ok(patch)
}

pub(crate) fn draft_create(
    mail: MailAccount,
    patch: bifrost_types::DraftPatch,
) -> AccountFuture<Result<bifrost_types::Created<bifrost_types::DraftHandle>, AccountError>> {
    let email_states = mail.email_states.clone();

    Box::pin(async move {
        let patch = apply_draft_identity(&mail, patch, AccountOperation::DraftCreate).await?;
        let draft_mailbox =
            role_mailbox(&mail, FolderRole::Drafts, AccountOperation::DraftCreate).await?;
        let create = build_email_create_from_draft(
            &mail,
            patch,
            draft_mailbox,
            AccountOperation::DraftCreate,
        )
        .await?;
        let mut set = EmailSet::new();
        let create_id = set.create_item(create);
        // Advance only across the transition proved by this response.
        let mut response = mail
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::DraftCreate))?;
        email_states
            .observe_set(state_cache::set_transition(
                response.old_state(),
                response.new_state(),
            ))
            .await;
        let email = response
            .created(&create_id)
            .map_err(answer_error(AccountOperation::DraftCreate))?;
        // The draft exists either way: an id-less answer is an unidentified
        // success, not a failure that invites saving it again.
        Ok(crate::sync::error::created_or_unidentified(
            email.id().map(EmailId::as_str),
            AccountOperation::DraftCreate,
            "Email/set",
        )
        .map(|id| bifrost_types::DraftHandle(mail.public_id(&id))))
    })
}

/// Reads and guarded destroys before a draft that keeps changing under the
/// discard is reported rather than chased.
pub(super) const DISCARD_ATTEMPTS: usize = 3;

/// Discard a draft: destroy only an Email just proved to be an unsent
/// draft, within the limits below.
///
/// A draft handle can outlive its draft: the message may have been sent
/// since (a failed Sent move leaves `$draft` cleared but the Email in place),
/// filed, or queued as a scheduled send whose Email a reschedule needs. An
/// Outlook user discarding a draft expects the draft to go, never a sent or
/// scheduled message. So the Email is read first and must still carry
/// `$draft` with no pending or final submission naming it (the check
/// `draft_update` makes), and the destroy is guarded by the Email state of
/// that read: a change in between answers `stateMismatch`, provably not
/// applied, and the whole check runs again.
///
/// An Email the read confirms gone is success, as a destroy's `notFound` is
/// for this operation: the draft is already discarded.
///
/// Limits: `ifInState` covers Email state only, so a submission another
/// client creates between the query and the destroy without moving Email
/// state is not seen; and a server may purge final submissions, so an empty
/// query does not prove the Email was never sent. An account without a
/// Submission view skips the submission check (it cannot queue a send).
pub(crate) fn draft_discard(
    mail: MailAccount,
    submission: Option<super::SubmissionAccount>,
    draft: bifrost_types::DraftHandle,
) -> AccountFuture<Result<(), AccountError>> {
    const OP: AccountOperation = AccountOperation::DraftDiscard;
    Box::pin(async move {
        let id = EmailId::new(mail.family_wire(&draft.0, OP)?);
        let mut attempt = 0;
        loop {
            attempt += 1;
            let response = mail
                .call(
                    crate::email::EmailGet::new()
                        .ids([id.clone()])
                        .properties([crate::email::Property::Id, crate::email::Property::Keywords]),
                )
                .await
                .map_err(to_acct_err(OP))?;
            let not_found = response.not_found().contains(&id);
            let answer_context = response.answer_context;
            let state = response.state().clone();
            let email = match crate::sync::single_get::require_one(
                response.into_list(),
                |email| email.id() == Some(&id),
                not_found,
                answer_context,
                id.as_str(),
                OP,
                super::draft_update::message_scope(&mail, &id),
            ) {
                Ok(email) => email,
                Err(error)
                    if not_found
                        && matches!(error.kind(), bifrost_types::AccountErrorKind::NotFound(_)) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            super::draft_update::check_editable(&mail, &email, &id, submission.as_ref(), OP)
                .await?;
            // A draft whose restamped send went out is the leftover that send
            // failed to retire, and is discarded; an unsubmitted staging Email
            // is removed first, under `state`, so the destroy below is fenced
            // against an import this sweep did not see.
            super::staged_send::settle_stagings(&mail, submission.as_ref(), &id, &state, OP)
                .await?;
            let target = id.clone();
            let destroyed = crate::sync::mail_set::execute(
                &mail,
                crate::sync::mail_set::Guard::Exact(&state),
                || Ok(EmailSet::new().destroy([target.clone()])),
            )
            .await;
            let mut response = match destroyed {
                Ok(response) => response,
                Err(error) if crate::sync::error::is_state_mismatch(&error) => {
                    if attempt >= DISCARD_ATTEMPTS {
                        return Err(to_acct_err(OP)(error));
                    }
                    continue;
                }
                Err(error) => return Err(to_acct_err(OP)(error)),
            };
            return match crate::sync::mail_set::classify_set_response(
                response.destroyed(&id),
                bifrost_types::ObjectId(mail.public_id(id.as_str())),
                OP,
            ) {
                bifrost_types::ItemOutcome::Succeeded(_) => Ok(()),
                bifrost_types::ItemOutcome::Failed(failure) => Err(failure.error),
                bifrost_types::ItemOutcome::Uncertain(uncertain) => Err(uncertain.error),
            };
        }
    })
}
