//! SMTP submission, saved drafts and Sent-copy policy.

use super::envelope::wire_object_id;
use super::error::{folder_preflight_err, op_err, pim_malformed, restamp, stamp_imap_protocol};
use super::mail_actions::{delete_messages, folder_progress_error};
use super::message_targets::pim_operand;
use super::{DecodedObjectId, ImapAccount, decode_object_id};
use crate::types::Flag;
use bifrost_types::compose::{
    Address, CorrelationToken, DraftDiscardFailure, DraftHandle, DraftPatch, RecipientNotAccepted,
    SendReceipt, SendRequest, SentCopy, SentCopyNotFiled, SubmissionRef,
};
use bifrost_types::container::FolderRole;
use bifrost_types::ids::ObjectId;
use bifrost_types::{AccountError, AccountFuture, AccountOperation, Application, DiagnosticText};
use headers::{finalize_draft, parse_draft_for_submission};
mod headers;

/// Memory budget for the one-shot full-message `BODY[]` fetch in
/// `draft_send`. A saved draft is the account's own outgoing message, so
/// this need only bound a single message body, not a folder sweep. 64 MiB
/// comfortably covers any realistic draft (large inline attachments
/// included) while keeping the `FetchLimit` guard engaged, so a corrupt or
/// adversarial server cannot make us buffer an unbounded literal.
const DRAFT_FETCH_BUDGET: usize = 64 * 1024 * 1024;

/// IMAP/SMTP does not do Graph-style shared-mailbox send routing; a
/// `send_as` request is rejected `Unsupported(Send)` rather than
/// silently sent from the authenticated user's own mailbox.
///
/// A shared-mailbox send over SMTP already works without `send_as`: the
/// consumer sets `request.from` to the shared address and the relay's Send-As
/// policy authorizes it. `Unsupported` is therefore a deliberate answer, not a
/// gap. Translating `send_as` into a `from` override is the change to consider
/// if a consumer wants the uniform surface to carry shared-mailbox send for
/// IMAP-shaped accounts too.
fn send_as_guard(request: &SendRequest) -> Option<AccountError> {
    request.send_as.is_some().then(|| {
        super::error::unsupported_with_reason(
            AccountOperation::Send,
            bifrost_types::UnsupportedReason::SendAsUnavailable,
        )
    })
}

pub(crate) fn draft_create(
    account: ImapAccount,
    patch: DraftPatch,
) -> AccountFuture<Result<bifrost_types::Created<DraftHandle>, AccountError>> {
    Box::pin(async move {
        bifrost_types::message_id::validate_references(
            patch.references.as_deref().unwrap_or_default(),
            bifrost_types::Protocol::Imap,
            AccountOperation::DraftCreate,
        )?;
        super::containers::reconcile_if_stale(&account, AccountOperation::DraftCreate).await?;
        let drafts = account
            .folders
            .role_entry(FolderRole::Drafts)
            .ok_or_else(|| {
                super::error::unsupported_with_reason(
                    AccountOperation::DraftCreate,
                    bifrost_types::UnsupportedReason::MissingMailboxRole,
                )
            })?;
        let folder = drafts.name.clone();
        let raw = draft_patch_to_rfc5322(&patch)?;
        let err = op_err(AccountOperation::DraftCreate);
        let conn = account.pool.checkout_any().await.map_err(err)?;
        // The rendered draft is owned: `append_message` carries it to the
        // socket without the copy `append(&[u8])` would make.
        let mut message = crate::types::AppendMessage::new(raw);
        message.flags = vec![Flag::Draft];
        let appended = conn
            .connection()
            .append_message(&folder, message, account.command_timeout())
            .await
            .map_err(err)?;
        // A tagged OK means the draft is saved. Without a usable APPENDUID
        // (RFC 4315 forbids one for a UIDNOTSTICKY mailbox; servers may
        // also omit it) the save still succeeded: an enterprise user who
        // saved a draft expects "saved", and a failure here would invite a
        // retry that appends the draft again. The missing UID is permitted
        // by the protocol, so the warning carries no error leaf.
        //
        // A present APPENDUID is withheld on observed evidence that it may
        // not name this draft: RFC 4315 forbids APPENDUID for a
        // UIDNOTSTICKY mailbox, so one arriving while Drafts was last
        // selected NotSticky is contradictory, and a Drafts entry replaced
        // in the registry during the save means the name may have reached a
        // different incarnation. Only observed evidence counts: an
        // unchanged entry is the last observation, not a guarantee.
        let suppressed = appended.is_some() && appenduid_untrusted(&account, &drafts);
        let diagnostic = if suppressed {
            "IMAP APPEND to Drafts returned an APPENDUID the Drafts folder's observed state \
             contradicts; the draft is saved without an id"
        } else {
            "IMAP APPEND to Drafts succeeded without a usable APPENDUID"
        };
        Ok(bifrost_types::Created::from_option(
            appended.filter(|_| !suppressed).map(
                |crate::types::AppendUid {
                     validity: uidvalidity,
                     uid,
                 }| {
                    DraftHandle(wire_object_id(&folder, account.wire_view(), uidvalidity, uid).0)
                },
            ),
            || bifrost_types::DiagnosticText::support_only(diagnostic),
            || None,
        ))
    })
}

/// Whether the Drafts entry the save resolved was observably replaced, or
/// the current entry for that name was last selected UIDNOTSTICKY.
fn appenduid_untrusted(
    account: &ImapAccount,
    resolved: &std::sync::Arc<super::folder_registry::FolderEntry>,
) -> bool {
    match account.folders.get(&resolved.name) {
        Some(current) => {
            !std::sync::Arc::ptr_eq(&current, resolved)
                || current.uid_stickiness() == super::folder_registry::UidStickiness::NotSticky
        }
        None => true,
    }
}

pub(crate) fn send_message(
    account: ImapAccount,
    request: SendRequest,
) -> AccountFuture<Result<SendReceipt, AccountError>> {
    send_message_with_render(account, request, bifrost_mime::send_request_to_rfc5322)
}

/// `send_message` with the renderer injected. The shared renderer mints the
/// `Date` and `Message-ID` from the wall clock, so a scripted SMTP peer that
/// matches DATA byte for byte cannot know the body in advance; a test passes
/// a closure that calls the real renderer and records what it produced. The
/// closure runs at the render site, after the gates, exactly as production
/// renders.
pub(super) fn send_message_with_render<R>(
    account: ImapAccount,
    request: SendRequest,
    render: R,
) -> AccountFuture<Result<SendReceipt, AccountError>>
where
    R: FnOnce(
            &SendRequest,
            &bifrost_types::Address,
        ) -> Result<bifrost_mime::RenderedMessage, AccountError>
        + Send
        + 'static,
{
    Box::pin(async move {
        let started = tokio::time::Instant::now();
        let _send_gate = account.send_gate.read().await;
        if account.shutdown.is_cancelled() {
            return Err(bifrost_types::AccountError::account_closed(
                AccountOperation::Send,
                bifrost_types::Protocol::Imap,
            ));
        }
        // Graph-style shared-mailbox send routing is not modeled over
        // SMTP (a shared-mailbox send is `request.from` + relay
        // authorization). Reject a `send_as` before the submission check
        // so the contract stays uniform with the other providers.
        if let Some(err) = send_as_guard(&request) {
            return Err(err);
        }
        bifrost_types::message_id::validate_references(
            &request.references,
            bifrost_types::Protocol::Imap,
            AccountOperation::Send,
        )?;
        let Some(submission) = account.submission.clone() else {
            return Err(super::error::unsupported(AccountOperation::Send));
        };

        // The shared assembler is provider-neutral and leaves the protocol
        // unknown; attribute it to IMAP here so a "no recipient" /
        // "uploaded attachments" rejection carries the right protocol.
        let rendered = render(&request, submission.default_from()).map_err(stamp_imap_protocol)?;
        // Scheduled send rides on SMTP FUTURERELEASE (HOLDUNTIL). The
        // relay's EHLO at send time is authoritative: an unsupporting
        // relay surfaces an `Unsupported(Send)` AccountError from the
        // smtp boundary (kind set there, not here). Re-stamp only the
        // operation; `restamp` cannot change the kind.
        let not_accepted = submission
            .send_rfc5322_before(
                &rendered.envelope,
                &rendered.raw,
                request.scheduled,
                submission.submission_deadline_from(started),
            )
            .await
            .map_err(|err| restamp(err, AccountOperation::Send))?;
        let not_accepted = restamp_recipients(not_accepted, AccountOperation::Send);

        // The message is committed. Optionally append to Sent; a failed
        // APPEND is non-fatal (never resend) but is not swallowed: the
        // receipt's `sent_copy` reports it, and the returned id falls back
        // to the generated Message-ID.
        let save = request
            .save_to_sent
            .unwrap_or_else(|| submission.save_to_sent_default());
        // The Sent copy retains the `Bcc:` header (the sender's record of
        // who was blind copied); only the transmitted body strips it. The
        // assembler hands back a distinct Bcc-bearing body when a Bcc is
        // present, else the two are identical and we reuse `raw`.
        let sent_body = rendered.sent_copy.unwrap_or(rendered.raw);
        Ok(append_to_sent_or_fallback(
            &account,
            sent_body.into(),
            save,
            correlation(Some(&rendered.message_id)),
            submission.sent_filing_deadline(),
        )
        .await
        .with_recipients_not_accepted(not_accepted))
    })
}

pub(crate) fn send_raw_message(
    account: ImapAccount,
    raw: bytes::Bytes,
    save_to_sent: Option<bool>,
) -> AccountFuture<Result<SendReceipt, AccountError>> {
    Box::pin(async move {
        let started = tokio::time::Instant::now();
        let _send_gate = account.send_gate.read().await;
        if account.shutdown.is_cancelled() {
            return Err(bifrost_types::AccountError::account_closed(
                AccountOperation::Send,
                bifrost_types::Protocol::Imap,
            ));
        }
        let Some(submission) = account.submission.clone() else {
            return Err(super::error::unsupported(AccountOperation::Send));
        };

        // The caller pre-assembled the RFC 5322 / RFC 8098 octets. Parse
        // the envelope (From/Sender drive MAIL FROM; To/Cc/Bcc drive RCPT
        // TO) out of the MIME headers and strip the Bcc header from the
        // transmitted body, exactly as draft_send does for a saved draft.
        let parsed =
            parse_draft_for_submission(&raw, submission.default_from(), AccountOperation::Send)?;
        let not_accepted = submission
            .send_rfc5322_before(
                &parsed.envelope,
                &parsed.body,
                None,
                submission.submission_deadline_from(started),
            )
            .await
            .map_err(|err| restamp(err, AccountOperation::Send))?;
        let not_accepted = restamp_recipients(not_accepted, AccountOperation::Send);

        // Committed. Optionally append to Sent. The Sent copy keeps the
        // verbatim caller bytes (Bcc header retained, the sender's record);
        // only `parsed.body` strips Bcc for the wire.
        let save = save_to_sent.unwrap_or_else(|| submission.save_to_sent_default());
        Ok(append_to_sent_or_fallback(
            &account,
            raw,
            save,
            correlation(parsed.message_id.as_deref()),
            submission.sent_filing_deadline(),
        )
        .await
        .with_recipients_not_accepted(not_accepted))
    })
}

/// The receipt's correlation when no APPENDUID names the Sent copy.
/// `imapmsgid1:<id>` only for a `Message-ID` the submitted bytes carry, so
/// the token promises nothing the message does not hold. A message with
/// none (a raw send, which is never rewritten, or a DKIM-signed draft) gets
/// `imaplocal1:<fresh>`, a local token unique to this send that matches no
/// message, the way Gmail mints one for an empty response id.
fn correlation(message_id: Option<&str>) -> CorrelationToken {
    CorrelationToken(match message_id {
        Some(id) => format!("imapmsgid1:{id}"),
        // Local-only: no message carries it, so no sender domain is owed.
        None => format!("imaplocal1:{}", bifrost_mime::generate_message_id(&[])),
    })
}

pub(crate) fn draft_send(
    account: ImapAccount,
    draft: DraftHandle,
    save_to_sent: Option<bool>,
    origination_date: Option<std::time::SystemTime>,
) -> AccountFuture<Result<SendReceipt, AccountError>> {
    draft_send_with_clock(
        account,
        draft,
        save_to_sent,
        origination_date,
        jiff::Timestamp::now,
        bifrost_mime::generate_message_id,
    )
}

/// `draft_send` with the send-time clock and the `Message-ID` minter
/// injected, so a scripted test can match the finalized `Date` and a
/// stamped id byte for byte. Both are callables, not values, so they are
/// still read at the finalization site after the draft FETCH, exactly as
/// production reads them.
pub(super) fn draft_send_with_clock(
    account: ImapAccount,
    draft: DraftHandle,
    save_to_sent: Option<bool>,
    origination_date: Option<std::time::SystemTime>,
    now: fn() -> jiff::Timestamp,
    mint: fn(&[&bifrost_types::Address]) -> String,
) -> AccountFuture<Result<SendReceipt, AccountError>> {
    Box::pin(async move {
        let started = tokio::time::Instant::now();
        let _send_gate = account.send_gate.read().await;
        if account.shutdown.is_cancelled() {
            return Err(bifrost_types::AccountError::account_closed(
                AccountOperation::DraftSend,
                bifrost_types::Protocol::Imap,
            ));
        }
        let Some(submission) = account.submission.clone() else {
            return Err(super::error::unsupported(AccountOperation::DraftSend));
        };

        let origination_date = origination_date
            .map(|at| {
                bifrost_types::compose::validate_origination_date(
                    at,
                    bifrost_types::Protocol::Imap,
                    AccountOperation::DraftSend,
                )
            })
            .transpose()?;
        let decoded = decode_object_id(&ObjectId(draft.0.clone()), AccountOperation::DraftSend)?;
        let deadline = submission.submission_deadline_from(started);
        // Draft retrieval is submission preflight and counts against the
        // submission deadline. It is read-only and pool checkout is
        // cancellation safe, so an expiry here drops it and reports an
        // unsent timeout: the draft is untouched and the send may be retried.
        let preflight = async {
            require_draft_folder(&account, &decoded, AccountOperation::DraftSend).await?;
            fetch_full_message(&account, &decoded).await
        };
        let raw = match deadline {
            None => preflight.await?,
            Some(deadline) => tokio::time::timeout_at(deadline, preflight)
                .await
                .map_err(|_| {
                    op_err(AccountOperation::DraftSend)(
                        crate::Error::timeout().for_unsent_operation(),
                    )
                })??,
        };
        // An outbox replay keeps the time the user pressed Send. Both
        // the transmitted body and the Sent copy derive from these bytes.
        let date = origination_date.unwrap_or_else(now);
        let raw: bytes::Bytes = finalize_draft(
            &raw,
            date,
            submission.default_from(),
            mint,
            AccountOperation::DraftSend,
        )?
        .into();

        // Parse the draft headers to build the envelope: To/Cc/Bcc drive
        // RCPT TO, From/Sender drive MAIL FROM. The Bcc header is folded
        // into recipients and stripped from the transmitted body so blind
        // recipients are delivered but never disclosed.
        let parsed = parse_draft_for_submission(
            &raw,
            submission.default_from(),
            AccountOperation::DraftSend,
        )?;
        let not_accepted = submission
            .send_rfc5322_before(&parsed.envelope, &parsed.body, None, deadline)
            .await
            .map_err(|err| restamp(err, AccountOperation::DraftSend))?;
        let not_accepted = restamp_recipients(not_accepted, AccountOperation::DraftSend);

        // Sent; discard the draft from Drafts and optionally append to
        // Sent. The Sent copy is the saved draft `raw`, which retains the
        // `Bcc:` header (the sender's record of who was blind copied) -
        // only `parsed.body` (the transmitted bytes) strips it.
        let save = save_to_sent.unwrap_or_else(|| submission.save_to_sent_default());
        // One post-acceptance cleanup window, started at SMTP acceptance:
        // Sent filing and the draft discard below share it, never reset.
        let cleanup_deadline = submission.sent_filing_deadline();
        let receipt = append_to_sent_or_fallback(
            &account,
            raw,
            save,
            correlation(parsed.message_id.as_deref()),
            cleanup_deadline,
        )
        .await
        .with_recipients_not_accepted(not_accepted);

        // Discard the original draft. The draft is discarded even when the
        // Sent copy above was not filed: a submitted message left in Drafts,
        // whose ordinary action is Send, invites a duplicate from any client.
        // A failed discard is not an `Err` (the message was sent); it rides
        // the receipt as a `DraftDiscard` error, attributing the failure to
        // the cleanup rather than the send, with its partial-commit record
        // (marked deleted, expunge failed). Its recovery class follows the
        // actual error; the follow-up is `draft_discard`, never a re-driven
        // send.
        //
        // Deliberately not gated on `pim_methods.draft_discard`: this is the
        // same `delete_messages` removal `draft_discard` runs, and that flag
        // is advertised on every server for the reason given in
        // `build_capabilities`. Without UIDPLUS the removal falls back to plain
        // EXPUNGE only when `UID SEARCH DELETED` finds no `\Deleted` message
        // but this draft, and otherwise refuses with the draft left flagged;
        // it never knowingly expunges another message. The non-atomic
        // SEARCH-to-EXPUNGE window is the one `expunge_uids_or_fall_back`
        // documents for every removal path. Skipping the discard instead would
        // leave a submitted message live in Drafts, inviting a duplicate send.
        //
        // The Sent-filing deadline bounds the discard too, without dropping
        // a command mid-flight: pool checkout (and a retained selection's
        // mutation turn) is dropped on expiry, before anything is sent, and
        // every command (SELECT, STORE, UID EXPUNGE or the guarded SEARCH,
        // EXPUNGE and probe) runs with its timeout shortened to what is left,
        // a spent one sending nothing. The fallback's order is untouched: a
        // SEARCH cut short or never sent sends no EXPUNGE. An expiry is the
        // same `DraftDiscardFailure` as any failed discard, and one after the
        // STORE carries the marked-deleted record.
        let discard = delete_messages(&account, vec![decoded], AccountOperation::DraftDiscard);
        let discarded = match cleanup_deadline {
            None => discard.await,
            Some(deadline) => ImapAccount::within_deadline(deadline, discard).await,
        };
        match discarded {
            Ok(_) => Ok(receipt),
            Err(progress) => {
                let error = folder_progress_error(progress);
                tracing::warn!(
                    target: "bifrost_imap::draft_send",
                    error = %error,
                    "draft sent but discard from Drafts failed; the draft may linger"
                );
                Ok(receipt.with_draft_discard(DraftDiscardFailure::new(draft, error)))
            }
        }
    })
}

/// Append the raw message to the Sent folder when requested and a Sent
/// role folder resolves. The receipt id is `SubmissionRef::Message` of the
/// APPENDUID-derived `ObjectId` when the server surfaces one under UIDPLUS,
/// else `SubmissionRef::Correlation` of the supplied token (see
/// [`correlation`]), which names no addressable IMAP object and is
/// deliberately not an `ObjectId`. A failed APPEND after a
/// committed send is non-fatal: the send already succeeded, so we never
/// re-drive SMTP. The receipt's `sent_copy` says what happened: an APPEND
/// failure whose transmission evidence leaves its application unknown is
/// `Uncertain` (the copy may be filed; appending again may duplicate it),
/// otherwise `NotFiled`.
///
/// Takes the message by value: `append_message` carries that allocation to the
/// socket as it is, where `append(&[u8])` would copy the whole message once
/// more just to cross the driver channel.
pub(super) async fn append_to_sent_or_fallback(
    account: &ImapAccount,
    raw: bytes::Bytes,
    save: bool,
    correlation: CorrelationToken,
    deadline: Option<tokio::time::Instant>,
) -> SendReceipt {
    let fallback = || SubmissionRef::Correlation(correlation.clone());
    let not_filed =
        |reason, detail| SendReceipt::new(fallback(), SentCopy::NotFiled { reason, detail });
    if !save {
        return SendReceipt::new(fallback(), SentCopy::NotRequested);
    }
    // The Sent-filing deadline bounds the refresh and the checkout, both of
    // which happen before any APPEND, so an expiry there is a known gap: the
    // message was sent and no copy was filed. Both are cancellation safe
    // (a read-only refresh, and a checkout whose waiter leaves the queue on
    // drop). An enterprise user with a deadline expects the send reported as
    // sent, with the missing Sent copy named, never an error.
    let expired = || {
        tracing::warn!(
            target: "bifrost_imap::send",
            "message sent but the Sent-filing deadline expired before the APPEND; \
             no Sent copy was filed"
        );
        not_filed(SentCopyNotFiled::DeadlineExpired, None)
    };
    let refresh = super::containers::reconcile_if_stale(account, AccountOperation::Send);
    let refreshed = match deadline {
        None => refresh.await,
        Some(deadline) => match tokio::time::timeout_at(deadline, refresh).await {
            Ok(refreshed) => refreshed,
            Err(_) => return expired(),
        },
    };
    // A sent message stays sent when refreshing the filing target fails.
    // Outlook users expect an explicit filing gap and no repeat submission.
    if let Err(error) = refreshed {
        return not_filed(
            SentCopyNotFiled::NoSentFolder,
            Some(sent_copy_warning(
                &error,
                "the Sent folder could not be refreshed",
            )),
        );
    }
    let Some(sent) = account.folders.role_folder(FolderRole::Sent) else {
        tracing::warn!(
            target: "bifrost_imap::send",
            "save_to_sent requested but no Sent folder resolved; returning generated Message-ID"
        );
        return not_filed(SentCopyNotFiled::NoSentFolder, None);
    };
    let checkout = account.pool.checkout_any();
    let checked_out = match deadline {
        None => checkout.await,
        Some(deadline) => match tokio::time::timeout_at(deadline, checkout).await {
            Ok(checked_out) => checked_out,
            Err(_) => return expired(),
        },
    };
    let conn = match checked_out {
        Ok(conn) => conn,
        Err(err) => {
            tracing::warn!(
                target: "bifrost_imap::send",
                error = %err,
                "message sent but Sent-folder APPEND could not get a connection; \
                 no Sent copy was filed"
            );
            return not_filed(
                SentCopyNotFiled::NoConnection,
                Some(sent_copy_warning(
                    &err,
                    "no connection for the Sent-folder APPEND",
                )),
            );
        }
    };
    // The APPEND keeps its own command timeout, shortened to what the
    // deadline leaves; its error evidence then decides `Uncertain` against
    // `NotFiled` as for any APPEND failure. A spent deadline sends nothing.
    let append_timeout = match deadline {
        None => account.command_timeout(),
        Some(deadline) => match deadline.checked_duration_since(tokio::time::Instant::now()) {
            Some(left) if !left.is_zero() => left.min(account.command_timeout()),
            _ => return expired(),
        },
    };
    let mut message = crate::types::AppendMessage::new(raw);
    message.flags = vec![Flag::Seen];
    match conn
        .connection()
        .append_message(&sent, message, append_timeout)
        .await
    {
        // RFC 4315 forbids APPENDUID for a UIDNOTSTICKY mailbox, so one
        // arriving while Sent was last selected not sticky cannot name the
        // copy for any later selection: filed, without an id, as for a
        // server that gave none.
        Ok(Some(_))
            if account.folders.get(&sent).is_some_and(|entry| {
                entry.uid_stickiness() == super::folder_registry::UidStickiness::NotSticky
            }) =>
        {
            SendReceipt::new(fallback(), SentCopy::Filed { id: None })
        }
        Ok(Some(crate::types::AppendUid {
            validity: uidvalidity,
            uid,
        })) => {
            let id = wire_object_id(&sent, account.wire_view(), uidvalidity, uid);
            SendReceipt::new(
                SubmissionRef::Message(id.clone()),
                SentCopy::Filed { id: Some(id) },
            )
        }
        // Filed, but the server gave no UIDPLUS code to identify the copy.
        Ok(None) => SendReceipt::new(fallback(), SentCopy::Filed { id: None }),
        Err(err) => {
            tracing::warn!(
                target: "bifrost_imap::send",
                error = %err,
                "message sent but Sent-folder APPEND failed; \
                 check the Sent folder before filing it again"
            );
            // Classified through the same leaf rule as every partial-commit
            // producer, so transmission evidence decides, not error text.
            let leaf = op_err(AccountOperation::Send)(err);
            let uncertain = Application::from_leaf(&leaf) == Application::Uncertain;
            let detail = sent_copy_warning(&leaf, "the Sent-folder APPEND failed");
            if uncertain {
                SendReceipt::new(fallback(), SentCopy::Uncertain { detail })
            } else {
                not_filed(SentCopyNotFiled::AppendFailed, Some(detail))
            }
        }
    }
}

/// The advisory detail of a Sent copy this call could not confirm. A
/// `Warning`, not an `AccountError`: an error stamped `Send` on a success
/// value would carry recovery advice for re-sending, and there is no public
/// Sent-append operation for it to advise instead.
fn sent_copy_warning(err: &dyn std::fmt::Display, what: &str) -> bifrost_types::Warning {
    bifrost_types::Warning::user_safe(
        bifrost_types::WarningKind::OperatorAttentionNeeded,
        format!("Message sent, but {what}; the Sent folder may lack a copy."),
    )
    .with_protocol_detail(DiagnosticText::support_only(err.to_string()))
}

/// One-shot raw `BODY[]` full-message fetch. Hydration returns a parsed
/// projection, not verbatim octets, so `draft_send` needs this dedicated
/// fetch to recover the exact RFC 5322 bytes of a saved draft.
async fn fetch_full_message(
    account: &ImapAccount,
    decoded: &DecodedObjectId,
) -> Result<bytes::Bytes, AccountError> {
    let walk = account.begin_walk(&decoded.folder);
    // An interrupted read leaves the outbox free to retry the same send:
    // SMTP submission starts only after this preflight succeeds.
    let err = folder_preflight_err(&walk, AccountOperation::DraftSend);
    // A draft id minted by a retained selection is read there. The lease ends
    // with this function, before SMTP: submission never holds the selection.
    let super::Opened {
        conn,
        selected,
        held,
        ..
    } = account
        .open_walk(
            &walk,
            super::SelectPurpose::Read,
            super::Intent::Redeem(decoded.held),
        )
        .await
        .map_err(err)?;
    // The draft id was minted by an earlier selection. Without this check a
    // renumbered Drafts folder (UIDVALIDITY changed, or a UIDNOTSTICKY
    // reselection) would submit whatever message now holds the UID.
    let live = super::selected_uidvalidity(&selected.mailbox).map_err(err)?;
    // A draft id of another message view is refused the same way, before
    // any FETCH: its UID may name another message in this view.
    if !super::admits(held, account.wire_view(), &selected.mailbox, live, decoded) {
        return Err(super::error::uidvalidity_changed_error(
            AccountOperation::DraftSend,
            &decoded.folder,
        ));
    }
    let operand = pim_operand([decoded.uid.get()], AccountOperation::DraftSend)?;
    let uids = operand
        .uid_set()
        .ok_or_else(|| pim_malformed(AccountOperation::DraftSend, "draft object id has no UID"))?;
    let responses = conn
        .connection()
        .uid_fetch_full_messages(uids, DRAFT_FETCH_BUDGET, account.command_timeout())
        .await
        .map_err(err)?;
    // The walk selected the Drafts folder on this session, so a row naming
    // another UID is another client's change there: it wakes the folder and
    // is never the draft.
    account
        .observer(&decoded.folder, conn.connection())
        .fetches(&responses, uids.as_sequence_set());
    // A vanished UID and a provider omitting its body need different errors
    // in the outbox. Neither can have reached SMTP.
    let mut fetch = responses
        .into_iter()
        .filter(|fetch| fetch.uid == Some(decoded.uid.get()))
        .reduce(|mut held, later| {
            super::get::merge_fetch_response(&mut held, later);
            held
        })
        .ok_or_else(|| super::error::draft_not_found(&decoded.id))?;
    super::hydration::decode_body(&mut fetch).ok_or_else(|| {
        err(crate::Error::Provider(
            crate::error::ProviderFailure::Missing(
                "draft message body not returned by FETCH".into(),
            ),
        ))
    })
}

/// Stamp each not-accepted recipient's error with the send call's operation.
fn restamp_recipients(
    recipients: Vec<RecipientNotAccepted>,
    op: AccountOperation,
) -> Vec<RecipientNotAccepted> {
    recipients
        .into_iter()
        .map(|recipient| {
            RecipientNotAccepted::new(
                recipient.address,
                recipient.outcome,
                restamp(recipient.error, op),
            )
        })
        .collect()
}

// A draft action must never submit or expunge ordinary mail. An enterprise
// Outlook user expects these actions to address Drafts. Use the same cheap
// registry role knowledge as draft creation, including shared Drafts folders.
async fn require_draft_folder(
    account: &ImapAccount,
    id: &DecodedObjectId,
    op: AccountOperation,
) -> Result<(), AccountError> {
    super::containers::reconcile_if_stale(account, op).await?;
    let entry = account.folders.get(&id.folder);
    let attributes = entry
        .as_deref()
        .map(super::folder_registry::FolderEntry::attributes)
        .unwrap_or_default();
    let role = super::folder_registry::folder_role(
        &attributes,
        id.folder.as_str(),
        entry
            .as_deref()
            .and_then(super::folder_registry::FolderEntry::delimiter),
    );
    if role == Some(FolderRole::Drafts)
        || account.folders.role_folder(FolderRole::Drafts).as_ref() == Some(&id.folder)
    {
        Ok(())
    } else {
        Err(pim_malformed(
            op,
            "draft handle does not name a Drafts folder message",
        ))
    }
}

pub(crate) fn draft_discard(
    account: ImapAccount,
    draft: DraftHandle,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        account.capabilities.pim_methods.gate(
            AccountOperation::DraftDiscard,
            bifrost_types::Protocol::Imap,
        )?;
        let id = decode_object_id(&ObjectId(draft.0), AccountOperation::DraftDiscard)?;
        require_draft_folder(&account, &id, AccountOperation::DraftDiscard).await?;
        delete_messages(&account, vec![id], AccountOperation::DraftDiscard)
            .await
            .map(|_| ())
            .map_err(folder_progress_error)
    })
}

/// Serialize a `DraftPatch` into RFC 5322 octets via the shared
/// `bifrost-types` MIME assembler - the same path the send surface uses,
/// so IMAP has one composition path, not two. Inline attachments are now
/// supported on drafts; uploaded-attachment handles remain rejected (A6).
/// The `Bcc:` header is preserved in the saved draft body (unlike the
/// send path, which strips it).
fn draft_patch_to_rfc5322(patch: &DraftPatch) -> Result<Vec<u8>, AccountError> {
    if patch
        .attachments_uploaded
        .as_ref()
        .is_some_and(|attachments| !attachments.is_empty())
    {
        return Err(super::error::unsupported(
            AccountOperation::AttachmentUpload,
        ));
    }

    let from = patch.from.as_ref().and_then(Option::as_ref);
    let empty_addresses: Vec<Address> = Vec::new();
    let empty_strings: Vec<String> = Vec::new();
    let empty_attachments: Vec<bifrost_types::AttachmentInline> = Vec::new();

    let composed = bifrost_mime::ComposedMessage {
        // Provisional save-time stamp so a stored draft is a conforming
        // message; `draft_send` replaces it with the send time.
        date: Some(jiff::Timestamp::now()),
        from,
        to: patch.to.as_deref().unwrap_or(&empty_addresses),
        cc: patch.cc.as_deref().unwrap_or(&empty_addresses),
        bcc: patch.bcc.as_deref().unwrap_or(&empty_addresses),
        reply_to: patch.reply_to.as_deref().unwrap_or(&empty_addresses),
        subject: patch.subject.as_ref().and_then(Option::as_deref),
        body_text: patch.body_text.as_ref().and_then(Option::as_deref),
        body_html: patch.body_html.as_ref().and_then(Option::as_deref),
        attachments_inline: patch
            .attachments_inline
            .as_deref()
            .unwrap_or(&empty_attachments),
        in_reply_to: patch.in_reply_to.as_ref().and_then(Option::as_deref),
        references: patch.references.as_deref().unwrap_or(&empty_strings),
        message_id: None,
        include_bcc_header: true,
        // The draft path carries no read-receipt request (that field lives
        // on SendRequest, not DraftPatch).
        disposition_notification_to: None,
    };
    bifrost_mime::render_rfc5322(&composed).map_err(stamp_imap_protocol)
}

#[cfg(test)]
mod tests;
