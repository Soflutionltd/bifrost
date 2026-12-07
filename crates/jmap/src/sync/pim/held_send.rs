//! The held Email of a scheduled send that declined its Sent copy.
//!
//! RFC 8621 s7.5 runs `onSuccessDestroyEmail` when the submission is
//! created, not when the message leaves, so a scheduled send that destroyed
//! its Email on acceptance has nothing left to resubmit and cannot be moved.
//! An Outlook user expects to move a scheduled send's time whether or not
//! they keep a Sent copy, so `send_message` instead creates the Email HELD:
//! in Drafts, without `$draft` (no door offers it for editing or sending),
//! carrying two bifrost keywords, and submits it with no `onSuccess*` action.
//! The schedule's Email therefore survives until the send resolves, and a
//! reschedule resubmits it like any other.
//!
//! The keywords: [`HOLD_KEYWORD`], fixed, so a sweep can find held Emails
//! (`hasKeyword` matches one exact keyword); and a digest keyword binding the
//! hold to the Email's own Message-ID and the Drafts mailbox it was created
//! in ([`digest_keyword`]). Only an Email whose CURRENT single Message-ID and
//! single mailbox reproduce its digest can be restored or swept. A marker
//! copied by another client onto an unrelated Email cannot authorize either
//! operation.
//!
//! Who may change a held Email:
//!
//! - **Restore to a draft** ([`restore`]): only a caller that withdrew the
//!   schedule itself, under `ifInState` with an EmailSubmission state at
//!   which its own read saw the submission pending. A rival withdrawal (a
//!   second cancel or reschedule) then loses with `stateMismatch`, so at most
//!   one caller owns the Email afterwards, and a stale answer for an
//!   already-canceled row is never authority to restore over a replacement.
//!   The cancel door restores after its owning cancel (Outlook returns a
//!   cancelled scheduled message to Drafts); a reschedule restores only after
//!   its owning cancel when its last replacement attempt found no rival
//!   and the create was proven unapplied or never dispatched. The restore re-reads the Email, requires it still verified
//!   held, and patches `$draft` on and both keywords off under that read's
//!   exact Email state.
//! - **Destroy once sent** ([`sweep`]): the declined copy is honoured once a
//!   FINAL submission names the Email and no pending one does (final checked
//!   first, so a pending rival appearing between the reads is still seen),
//!   by a guarded destroy of a fresh, verified read. Best effort: it runs
//!   with `scheduled_sends_list`, and its failures never affect the listing.
//!
//! Accepted limits. A canceled-only or unsubmitted held Email (a crash
//! between an owning cancel and its restore, an unconfirmed initial create,
//! a schedule cancelled by another client) is left held: the same observable
//! state can be a reschedule between its cancel and its replacement, which a
//! destroy or restore would break. A server that purges a final submission
//! before a sweep sees it, or keeps one `pending` past recall, leaves the
//! Email held in Drafts. A non-bifrost client submitting the Email between
//! the last submission read and the guarded Email write is not fenced (base
//! JMAP has no guard spanning both types), as `staged_send` documents for
//! its staging Email. A restore whose patch answer was lost and whose
//! read-back cannot show the draft is unconfirmed; the cancel still reports
//! the stopped send, with no way to say the draft did not come back.
//!
//! What protects the hold from other doors: the `$bifrost-` keyword
//! namespace is reserved (`mail_set::is_reserved_keyword`), so no caller
//! flag write can add or remove a hold marker and the public flag views
//! never show one; and every draft door refuses an Email carrying
//! [`HOLD_KEYWORD`] (`draft_update::check_editable`). Generic writes that
//! replace keywords, add `$draft`, change membership or destroy correlate an Email/get
//! and refuse the hold marker, including during reschedule. The exact read
//! state guards every admitted write. Whole-keyword replacement preserves
//! other reserved markers. Filed schedules have no hold marker.

use super::{MailAccount, SubmissionAccount};
use crate::core::id::ObjectState;
use crate::email::keyword::Keyword;
use crate::email::{DRAFT_KEYWORD, Email, EmailGet, EmailId, EmailSet, Property};
use crate::mailbox::MailboxId;
use crate::sync::mail_set::{Guard, execute};

/// The fixed keyword every held Email carries.
pub(super) const HOLD_KEYWORD: &str = "$bifrost-held";

/// The prefix of the digest keyword binding a hold to its Email.
const DIGEST_PREFIX: &str = "$bifrost-hold-";

/// Held Emails one sweep visits. A larger backlog is finished by later
/// sweeps, since each one removes what it settles.
const SWEEP_LIMIT: usize = 64;

/// The digest keyword: lowercase hex SHA-256 of the Message-ID (as written,
/// case kept), a NUL, and the native id of the holding mailbox. Lowercase
/// because RFC 8621 keywords are case-insensitive and servers return them
/// lowercased.
fn digest_keyword(message_id: &str, mailbox: &MailboxId) -> Keyword {
    use sha2::Digest;
    use std::fmt::Write;
    let mut hasher = sha2::Sha256::new();
    hasher.update(message_id.as_bytes());
    hasher.update([0]);
    hasher.update(mailbox.as_str().as_bytes());
    let mut keyword = String::with_capacity(DIGEST_PREFIX.len() + 64);
    keyword.push_str(DIGEST_PREFIX);
    for byte in hasher.finalize() {
        let _ = write!(keyword, "{byte:02x}");
    }
    Keyword::parse(&keyword).expect("a prefix and lowercase hex form a valid keyword")
}

fn hold_keyword() -> Keyword {
    Keyword::parse(HOLD_KEYWORD).expect("valid hold keyword")
}

/// The keywords a held Email is created with.
pub(super) fn hold_keywords(message_id: &str, mailbox: &MailboxId) -> [Keyword; 2] {
    [hold_keyword(), digest_keyword(message_id, mailbox)]
}

/// The properties a hold is verified from.
fn hold_properties() -> [Property; 4] {
    [
        Property::Id,
        Property::Keywords,
        Property::MailboxIds,
        Property::MessageId,
    ]
}

/// What a hold is verified for. Restoring returns the Email to a draft, so
/// a `$draft` some other writer added does not stop it; destroying it is
/// the declined Sent copy being honoured, and that authority is not
/// broadened: a held Email carrying `$draft` is left alone by the sweep.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Restore,
    Destroy,
}

/// Whether an Email carries the fixed hold keyword, verified or not. Every
/// draft door refuses such an Email: it is a scheduled send, edited through
/// cancel or reschedule, never as a draft.
pub(in crate::sync) fn carries_hold(email: &Email) -> bool {
    email
        .keywords()
        .iter()
        .any(|keyword| keyword.eq_ignore_ascii_case(HOLD_KEYWORD))
}

/// The digest keyword the Email's current Message-ID and mailbox reproduce,
/// when it is verified held: the hold keyword present, exactly one mailbox,
/// exactly one Message-ID, the digest matching, and for [`Purpose::Destroy`]
/// `$draft` absent.
fn verified_digest(email: &Email, purpose: Purpose) -> Option<Keyword> {
    let has = |wanted: &str| {
        email
            .keywords()
            .iter()
            .any(|keyword| keyword.eq_ignore_ascii_case(wanted))
    };
    if !has(HOLD_KEYWORD) || (purpose == Purpose::Destroy && has(DRAFT_KEYWORD)) {
        return None;
    }
    let mailboxes = email.mailbox_ids();
    let [mailbox] = mailboxes[..] else {
        return None;
    };
    let [message_id] = email.message_id()? else {
        return None;
    };
    let digest = digest_keyword(message_id, mailbox);
    has(digest.as_str()).then_some(digest)
}

/// What a read established about an Email's hold.
pub(super) enum Hold {
    /// Verified held, at this Email state, with its digest keyword.
    Held {
        state: ObjectState<Email>,
        digest: Keyword,
    },
    /// The Email exists and is not verified held.
    NotHeld,
    /// The Email is gone.
    Gone,
}

/// Read `id` and verify its hold for `purpose`.
pub(super) async fn read_hold(
    mail: &MailAccount,
    id: &EmailId,
    purpose: Purpose,
) -> Result<Hold, crate::Error> {
    let response = mail
        .call(
            EmailGet::new()
                .ids([id.clone()])
                .properties(hold_properties()),
        )
        .await?;
    let state = response.state().clone();
    match response.answer(id, |email| email.id() == Some(id)) {
        crate::core::answer::IdAnswer::NotFound(_) => Ok(Hold::Gone),
        answer => {
            let email = answer.into_result(id.as_str(), response.answer_context)?;
            Ok(match verified_digest(email, purpose) {
                Some(digest) => Hold::Held { state, digest },
                None => Hold::NotHeld,
            })
        }
    }
}

/// Guarded restore attempts. The guard is the account-wide Email state, so
/// any unrelated Email change between the read and the patch (new mail
/// arriving) refuses it with `stateMismatch`; each retry re-reads and
/// re-verifies the hold at a fresh state before patching again.
const RESTORE_ATTEMPTS: u32 = 3;

/// What a restore established.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Restore {
    /// A read after this call's write shows the Email a draft with the hold
    /// gone. It proves the state, not which write produced it.
    Restored,
    /// The Email is gone; nothing was written.
    Gone,
    /// The Email exists and is not verified held; nothing was written.
    NotHeld,
    /// The read failed, or every guarded patch was proven refused: the
    /// Email was not changed by this call and may still be held.
    Refused,
    /// A patch went out and its outcome could not be established.
    Unconfirmed,
}

/// Return a held Email to an ordinary draft. Call only with the authority
/// the module doc names: after this caller's own owning withdrawal, with no
/// replacement of its own that may still commit. Both callers already
/// report the withdrawal itself, so neither turns an unrestored draft into
/// an error: the send the user asked to stop is stopped either way.
pub(super) async fn restore(mail: &MailAccount, id: &EmailId) -> Restore {
    let draft = Keyword::parse(DRAFT_KEYWORD).expect("valid standard keyword");
    let hold = hold_keyword();
    for _ in 0..RESTORE_ATTEMPTS {
        let (state, digest) = match read_hold(mail, id, Purpose::Restore).await {
            Ok(Hold::Held { state, digest }) => (state, digest),
            Ok(Hold::Gone) => return Restore::Gone,
            Ok(Hold::NotHeld) => return Restore::NotHeld,
            Err(_) => return Restore::Refused,
        };
        let patched = execute(mail, Guard::Exact(&state), || {
            let mut set = EmailSet::new();
            set.update(id.clone())
                .keyword(&draft, true)
                .keyword(&hold, false)
                .keyword(&digest, false);
            Ok(set)
        })
        .await;
        match patched.and_then(|mut response| response.updated(id).map(drop)) {
            Ok(()) => return Restore::Restored,
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {}
            // A per-id refusal or any other method error is a proven
            // refusal: nothing was written.
            Err(crate::Error::Set(_) | crate::Error::Method(_)) => return Restore::Refused,
            // The answer was lost: look at what the Email is now.
            Err(_) => return read_back(mail, id).await,
        }
    }
    Restore::Refused
}

/// After an unanswered restore patch: `Restored` only when a read shows the
/// Email a draft with the hold gone; anything else stays `Unconfirmed`, since
/// a hold still visible does not prove the patch failed.
async fn read_back(mail: &MailAccount, id: &EmailId) -> Restore {
    let Ok(response) = mail
        .call(
            EmailGet::new()
                .ids([id.clone()])
                .properties(hold_properties()),
        )
        .await
    else {
        return Restore::Unconfirmed;
    };
    match response.answer(id, |email| email.id() == Some(id)) {
        crate::core::answer::IdAnswer::Ok(email)
            if email.has_keywords()
                && !carries_hold(email)
                && email
                    .keywords()
                    .iter()
                    .any(|keyword| keyword.eq_ignore_ascii_case(DRAFT_KEYWORD)) =>
        {
            Restore::Restored
        }
        _ => Restore::Unconfirmed,
    }
}

/// Destroy every held Email of `owner` whose send went out, best effort.
pub(super) async fn sweep(owner: &SubmissionAccount) {
    let Ok(mail) = owner.view::<crate::core::capability::Mail>() else {
        return;
    };
    let Ok(found) = mail
        .call(
            crate::email::EmailQuery::new()
                .filter(crate::email::query::Filter::has_keyword(hold_keyword()))
                .limit(SWEEP_LIMIT),
        )
        .await
    else {
        return;
    };
    for id in found.into_ids() {
        let _ = settle(owner, &mail, &id).await;
    }
}

/// Destroy one held Email when a final submission names it and no pending
/// one does. `Ok(false)` is "left alone".
async fn settle(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
) -> Result<bool, crate::Error> {
    use crate::email_submission::UndoStatus;
    if !named_by(owner, id, UndoStatus::Final).await? {
        return Ok(false);
    }
    if named_by(owner, id, UndoStatus::Pending).await? {
        return Ok(false);
    }
    let Hold::Held { state, .. } = read_hold(mail, id, Purpose::Destroy).await? else {
        return Ok(false);
    };
    let mut response = execute(mail, Guard::Exact(&state), || {
        Ok(EmailSet::new().destroy([id.clone()]))
    })
    .await?;
    response.destroyed(id)?;
    Ok(true)
}

/// Whether a submission in `status` names `id`. An empty answer proves
/// absence only as the complete first page; anything else fails closed,
/// which for both callers means "leave the Email alone".
async fn named_by(
    owner: &SubmissionAccount,
    id: &EmailId,
    status: crate::email_submission::UndoStatus,
) -> Result<bool, crate::Error> {
    use crate::email_submission::query::Filter;
    let found = owner
        .call(
            crate::email_submission::EmailSubmissionQuery::new()
                .filter(crate::core::query::Filter::and([
                    crate::core::query::Filter::from(Filter::email_ids([id.clone()])),
                    crate::core::query::Filter::from(Filter::undo_status(status)),
                ]))
                .limit(1),
        )
        .await?;
    if !found.ids().is_empty() {
        return Ok(true);
    }
    if found.position() != 0 || found.limit() == Some(0) {
        return Err(crate::Error::MissingResponseField(
            "an EmailSubmission/query page that can prove no submission names the Email",
        ));
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn email(value: serde_json::Value) -> Email {
        serde_json::from_value(value).expect("email row")
    }

    fn held_row(message_id: &str, mailbox: &str) -> serde_json::Value {
        let [hold, digest] = hold_keywords(message_id, &MailboxId::new(mailbox));
        serde_json::json!({
            "id": "e1",
            "keywords": {hold.as_str(): true, digest.as_str(): true, "$seen": true},
            "mailboxIds": {mailbox: true},
            "messageId": [message_id],
        })
    }

    fn verified_digest(email: &Email) -> Option<Keyword> {
        super::verified_digest(email, Purpose::Destroy)
    }

    #[test]
    fn a_draft_marked_hold_is_restorable_but_never_swept() {
        let mut draft = held_row("m@example.test", "drafts");
        draft["keywords"]["$draft"] = serde_json::json!(true);
        let draft = email(draft);
        assert!(super::verified_digest(&draft, Purpose::Restore).is_some());
        assert!(super::verified_digest(&draft, Purpose::Destroy).is_none());
    }

    #[test]
    fn only_an_email_reproducing_its_digest_is_held() {
        assert!(verified_digest(&email(held_row("m@example.test", "drafts"))).is_some());

        // Moved: another mailbox no longer reproduces the digest.
        let mut moved = held_row("m@example.test", "drafts");
        moved["mailboxIds"] = serde_json::json!({"sent": true});
        assert!(verified_digest(&email(moved)).is_none());
        // Filed into a second mailbox.
        let mut filed = held_row("m@example.test", "drafts");
        filed["mailboxIds"] = serde_json::json!({"drafts": true, "sent": true});
        assert!(verified_digest(&email(filed)).is_none());
        // The keywords copied onto another message.
        let mut copied = held_row("m@example.test", "drafts");
        copied["messageId"] = serde_json::json!(["other@example.test"]);
        assert!(verified_digest(&email(copied)).is_none());
        // A draft again.
        let mut draft = held_row("m@example.test", "drafts");
        draft["keywords"]["$draft"] = serde_json::json!(true);
        assert!(verified_digest(&email(draft)).is_none());
        // The fixed keyword stripped.
        let mut stripped = held_row("m@example.test", "drafts");
        stripped["keywords"]
            .as_object_mut()
            .unwrap()
            .remove(HOLD_KEYWORD);
        assert!(verified_digest(&email(stripped)).is_none());
    }

    #[test]
    fn the_digest_keyword_is_lowercase_and_keeps_message_id_case() {
        let mailbox = MailboxId::new("drafts");
        let lower = digest_keyword("a@example.test", &mailbox);
        let upper = digest_keyword("A@example.test", &mailbox);
        assert_ne!(lower.as_str(), upper.as_str());
        assert_eq!(lower.as_str(), lower.as_str().to_ascii_lowercase());
        assert!(lower.as_str().len() <= 255);
    }
}
