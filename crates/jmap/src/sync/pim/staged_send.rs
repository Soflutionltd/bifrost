//! The staging Email a restamped JMAP `draft_send` submits in place of the
//! stored draft.
//!
//! RFC 8621 section 4.6 makes a stored Email immutable apart from its
//! keywords and mailboxes, so a draft cannot be sent with a Date it does not
//! already carry. When the caller supplies the instant the user pressed Send,
//! `draft_send` downloads the draft, splices a `Date` for that instant and a
//! fresh `Message-ID` into its header block, and imports the result as a
//! staging Email: outside the draft lifecycle (no `$draft`), in Drafts, and
//! carrying the draft's linkage keyword ([`staging_keyword`]). The import and
//! the submission of the staging Email travel in ONE request, the import
//! guarded by the Email state the eligibility read proved the draft live at,
//! the submission by the EmailSubmission state read before that. The draft
//! itself is left untouched until the send is accepted, then destroyed.
//!
//! Why this shape and not a claim on the draft: a claim (keyword plus
//! `$draft` cleared) that exists before the staging Email does cannot be told
//! apart from an abandoned one, so recovery either restores a live attempt's
//! claim (and the message goes out twice) or never restores (and a crash
//! strands the draft where every door refuses it). Here the draft stays a
//! live draft throughout, and the evidence a later call needs lives on the
//! server, keyed by the draft's own id.
//!
//! The rules every door keeps:
//!
//! - **A staging Email is submitted only by the request that imported it.**
//!   No call reuses another's staging Email: one that is still unsubmitted
//!   after its request finished will never be submitted, so destroying it is
//!   always safe, and when it is in flight its creation reference fails to
//!   resolve and nothing is sent.
//! - **Every door reconciles linked staging Emails.** `draft_send` reads them
//!   before the draft itself: a pending or final submission naming one means
//!   the message already went out (or is scheduled), and the call completes
//!   that send - retiring the draft if it survives - instead of sending
//!   again. That also makes a send whose answer was lost, or whose caller
//!   died before recording it, finish on the outbox's next replay.
//!   `draft_update` refuses a draft with a submitted staging Email;
//!   `draft_discard` treats the draft as the leftover of a real send and
//!   removes it. Both remove unsubmitted staging Emails first, under the
//!   Email state they read the draft at, so an import their sweep did not see
//!   fails their own guarded write.
//! - All `draft_send` paths serialize on EmailSubmission state, as the direct
//!   path always has: whoever submits first moves it, and the loser's re-read
//!   finds the winner's submission on the draft or on a linked staging Email.
//!
//! Accepted limits, shared with the direct path unless stated: a server that
//! discards an accepted submission leaves nothing for the query to find; a
//! non-bifrost client sending the draft is not fenced; and, specific to the
//! staging Email, if its Sent filing fails AND a concurrent `draft_discard`
//! or `draft_update` destroys it in the gap between that door's submission
//! query and its guarded destroy, the evidence of the send is erased with it
//! and a surviving draft could be sent again. That is the same window
//! `discard_created_send_email` documents for every send cleanup.

use super::draft_update::{email_submitted, message_scope};
use super::submission::{SendCleanup, discard_created_send_email};
use super::{MailAccount, SubmissionAccount, to_acct_err};
use crate::core::id::ObjectState;
use crate::email::keyword::Keyword;
use crate::email::{Email, EmailGet, EmailId, EmailSet, Property};
use crate::sync::mail_set::{Guard, execute};
use bifrost_types::{AccountError, AccountOperation, CompensationOutcome, UnsupportedReason};

/// The prefix of a draft's linkage keyword. Its suffix is the lowercase hex
/// SHA-256 of the draft's native id: RFC 8621 keywords are case-insensitive
/// and servers return them lowercased, while Email ids are case-sensitive,
/// so the id cannot be embedded as written.
const STAGING_KEYWORD_PREFIX: &str = "$bifrost-sent-for-";

/// Staging Emails one draft may have before the lookup fails closed. A
/// draft normally has none or one; more mean repeated crashes or refusals,
/// and a list the server truncated cannot prove absence.
const STAGING_QUERY_LIMIT: usize = 16;

/// The keyword linking every staging Email to the draft it was made from.
pub(super) fn staging_keyword(source: &EmailId) -> Keyword {
    use sha2::Digest;
    use std::fmt::Write;
    let digest = sha2::Sha256::digest(source.as_str().as_bytes());
    let mut keyword = String::with_capacity(STAGING_KEYWORD_PREFIX.len() + 64);
    keyword.push_str(STAGING_KEYWORD_PREFIX);
    for byte in digest {
        let _ = write!(keyword, "{byte:02x}");
    }
    Keyword::parse(&keyword).expect("a prefix and lowercase hex form a valid keyword")
}

/// Every Email carrying the draft's linkage keyword, other than the draft.
/// Fails closed unless the answer is the complete first page: a capped or
/// offset page cannot prove that no other staging Email exists.
pub(super) async fn linked_stagings(
    mail: &MailAccount,
    source: &EmailId,
) -> Result<Vec<EmailId>, crate::Error> {
    let found = mail
        .call(
            crate::email::EmailQuery::new()
                .filter(crate::email::query::Filter::has_keyword(staging_keyword(
                    source,
                )))
                .limit(STAGING_QUERY_LIMIT)
                .calculate_total(true),
        )
        .await?;
    let complete = found.position() == 0
        && found.total() == Some(found.ids().len())
        && found
            .limit()
            .is_none_or(|limit| found.ids().len() < limit.max(1));
    if !complete {
        return Err(crate::Error::MissingResponseField(
            "an Email/query page that lists every staging Email of the draft",
        ));
    }
    Ok(found
        .into_ids()
        .into_iter()
        .filter(|id| id != source)
        .collect())
}

/// The draft's raw message with its `Date` set to `date` and a fresh
/// `Message-ID`, or `None` when the draft must go out byte for byte: a
/// DKIM-signed draft keeps its bytes, as IMAP and Gmail keep them, since a
/// rewritten header would break the signature. The fresh Message-ID is what
/// lets the import through: RFC 8621 section 4.8 lets a server refuse an
/// import that duplicates an existing Message-ID.
pub(super) fn restamped(
    raw: &[u8],
    date: jiff::Timestamp,
    message_id: &str,
) -> Result<Option<Vec<u8>>, StampRefusal> {
    let headers = super::submission::raw_header_block(raw);
    if headers.get("DKIM-Signature").is_some() {
        return Ok(None);
    }
    let date = bifrost_mime::format_rfc5322_date(date).map_err(StampRefusal::Render)?;
    let fields = super::draft_edit::written_header_fields(
        &bifrost_types::DraftPatch::default(),
        message_id,
        &date,
    )
    .map_err(StampRefusal::Render)?;
    super::draft_edit::splice_headers(raw, &["Date", "Message-ID"], &fields)
        .map(Some)
        .map_err(StampRefusal::Malformed)
}

/// Why a draft could not be restamped. Nothing was written.
#[derive(Debug)]
pub(super) enum StampRefusal {
    /// The header writer refused a field.
    Render(AccountError),
    /// The stored header block cannot be rewritten safely.
    Malformed(&'static str),
}

/// Before `draft_update` or `draft_discard` touches a draft: settle every
/// staging Email linked to it. `guard` is the Email state the door read the
/// draft at, and every destroy here is guarded by it, so a staging Email
/// imported after that read (which the lookup may or may not have listed)
/// fails the door's own guarded write rather than slipping past it.
///
/// A staging Email with a pending or final submission means the message went
/// out from this draft: `draft_update` refuses (an Outlook user does not edit
/// a message that was sent), `draft_discard` proceeds, since the draft is
/// the leftover a failed post-send retirement reported. An unsubmitted one is
/// removed through the send cleanup; one it keeps refuses the door with a
/// retryable conflict and touches nothing.
pub(super) async fn settle_stagings(
    mail: &MailAccount,
    submission: Option<&SubmissionAccount>,
    source: &EmailId,
    guard: &ObjectState<Email>,
    op: AccountOperation,
) -> Result<(), AccountError> {
    let Some(submission) = submission else {
        return Ok(());
    };
    // Reads before any write: retrying them cannot send or save anything.
    let read_error = |error: crate::Error| {
        to_acct_err(op)(error)
            .into_builder()
            .idempotency_override(true)
            .try_build()
            .expect("valid staging read error")
    };
    for staging in linked_stagings(mail, source).await.map_err(read_error)? {
        if email_submitted(submission, &staging)
            .await
            .map_err(read_error)?
        {
            if op == AccountOperation::DraftDiscard {
                continue;
            }
            return Err(crate::sync::error::unsupported_error(
                op,
                Some(message_scope(mail, source)),
                UnsupportedReason::RequestShape,
                "the message was already sent from this draft",
            ));
        }
        match discard_created_send_email(mail, submission, &staging, Some(guard)).await {
            SendCleanup::Ran(CompensationOutcome::Succeeded) => {}
            SendCleanup::Kept {
                submitted_elsewhere: true,
                ..
            } if op == AccountOperation::DraftDiscard => {}
            _ => {
                return Err(crate::sync::error::concurrency_conflict(
                    op,
                    "a send of this draft is still being settled; try again".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

/// Destroy the draft a staged send replaced, once that send was accepted.
/// Guarded by a fresh read of the Email state, so a draft another client
/// changed in the meantime is kept. `None` means the draft is gone; an
/// error is the discard's own, stamped `DraftDiscard`, and rides the receipt:
/// `draft_discard` of the draft is its follow-up, and it accepts a draft
/// whose staging Email was submitted.
pub(super) async fn retire_source(mail: &MailAccount, source: &EmailId) -> Option<AccountError> {
    const OP: AccountOperation = AccountOperation::DraftDiscard;
    let read = match mail
        .call(
            EmailGet::new()
                .ids([source.clone()])
                .properties([Property::Id]),
        )
        .await
    {
        Ok(read) => read,
        Err(error) => return Some(to_acct_err(OP)(error)),
    };
    if read.not_found().contains(source) {
        return None;
    }
    let state = read.state().clone();
    let target = source.clone();
    let destroyed = execute(mail, Guard::Exact(&state), || {
        Ok(EmailSet::new().destroy([target.clone()]))
    })
    .await;
    match destroyed {
        Ok(mut response) => match crate::sync::mail_set::classify_set_response(
            match response.destroyed(source) {
                // Already gone: nothing is left to retire.
                Err(crate::Error::Set(error))
                    if matches!(error.error_type(), crate::core::set::SetErrorType::NotFound) =>
                {
                    return None;
                }
                answer => answer,
            },
            bifrost_types::ObjectId(mail.public_id(source.as_str())),
            OP,
        ) {
            bifrost_types::ItemOutcome::Succeeded(_) => None,
            bifrost_types::ItemOutcome::Failed(failure) => Some(failure.error),
            bifrost_types::ItemOutcome::Uncertain(uncertain) => Some(uncertain.error),
        },
        Err(error) => Some(to_acct_err(OP)(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_linkage_keyword_is_lowercase_and_distinguishes_ids_by_case() {
        let lower = staging_keyword(&EmailId::new("abc"));
        let upper = staging_keyword(&EmailId::new("ABC"));
        assert_ne!(lower.as_str(), upper.as_str());
        assert!(lower.as_str().starts_with(STAGING_KEYWORD_PREFIX));
        assert_eq!(lower.as_str(), lower.as_str().to_ascii_lowercase());
        assert!(lower.as_str().len() <= 255);
    }

    #[test]
    fn a_restamp_replaces_date_and_message_id_and_keeps_the_body() {
        let raw = b"From: a@example.test\r\nDate: Mon, 1 Jan 2001 00:00:00 +0000\r\nMessage-ID: <old@example.test>\r\nSubject: hi\r\n\r\nbody\r\n";
        let at = jiff::Timestamp::from_second(1_700_000_000).unwrap();
        let out = restamped(raw, at, "new@example.test")
            .expect("restampable")
            .expect("unsigned drafts are restamped");
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains("Date: Tue, 14 Nov 2023 22:13:20 +0000"),
            "{text}"
        );
        assert!(text.contains("Message-ID: <new@example.test>"), "{text}");
        assert!(!text.contains("old@example.test"), "{text}");
        assert!(!text.contains("2001"), "{text}");
        assert!(text.contains("Subject: hi"), "{text}");
        assert!(text.ends_with("\r\n\r\nbody\r\n"), "{text}");
    }

    #[test]
    fn a_dkim_signed_draft_is_not_restamped() {
        let raw = b"DKIM-Signature: v=1; a=rsa-sha256; d=example.test; h=date\r\nFrom: a@example.test\r\n\r\nbody\r\n";
        let at = jiff::Timestamp::from_second(1_700_000_000).unwrap();
        assert!(matches!(restamped(raw, at, "new@example.test"), Ok(None)));
    }
}
