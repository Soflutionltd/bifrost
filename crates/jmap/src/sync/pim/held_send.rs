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
//! copied by another client onto an Email with another Message-ID or
//! mailbox cannot authorize either operation; a same-message copy can
//! (see [`digest_keyword`]).
//!
//! The cancel door attaches a restore to its guarded withdrawal only when
//! the Email carries no operation markers and no rival submission names it.
//! A reschedule instead records its generation as withdrawn on the cancel.
//! Before creating a replacement it must claim that generation by changing
//! withdrawn to dispatching under the exact Email state. Only a worker
//! whose replacement was proven unapplied may restore its dispatching claim.
//! A successful create asks the server to clear the dispatching marker.
//!
//! The sweep restores a lone, expired withdrawal with no live or final
//! submission and destroys a marker-free hold once a final submission and
//! no pending submission names it. Dispatching and conflicting markers
//! stay held: a crash or lost answer can hide a replacement, particularly
//! if the provider purged its submission. The expiration is a UX lease.
//! The Email state fences the sweep against a delayed reschedule worker.
//! A non-bifrost client can still submit across the Email write: JMAP has
//! no guard spanning both object types. Sweep failures never affect the
//! scheduled queue listing.
//!
//! What protects the hold from other doors: the `$bifrost-` keyword
//! namespace is reserved (`mail_set::is_reserved_keyword`), so no caller
//! flag write can add or remove a hold marker and the public flag views
//! never show one; and every draft door refuses an Email carrying
//! [`HOLD_KEYWORD`] (`draft_update::check_editable`). Generic writes that
//! replace keywords, add `$draft`, change membership or destroy correlate an Email/get
//! and refuse the hold marker, including during reschedule. The exact read
//! state guards every admitted write. Whole-keyword replacement preserves
//! other reserved markers. Filed schedules have no hold marker; their
//! reschedule claims the Email with markers of its own (`filed_send`),
//! which the same doors refuse.

use std::time::{SystemTime, UNIX_EPOCH};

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

/// Held Emails one sweep visits.
const SWEEP_LIMIT: usize = 64;

/// The digest keyword: lowercase hex SHA-256 of the Message-ID (as written,
/// case kept), a NUL, and the native id of the holding mailbox. Lowercase
/// because RFC 8621 keywords are case-insensitive and servers return them
/// lowercased.
///
/// It is a consistency check, not authentication: it detects a held Email
/// whose Message-ID or mailbox changed, and anyone can recompute it. It is
/// deliberately NOT bound to the Email's native id. That id is assigned by
/// the server at create, so binding it needs a write after the create;
/// done after the submission it opens a held-but-unverifiable window, done
/// before it splits today's single create-and-submit request into a staged
/// phase with a recovery rule of its own. Both were rejected for this
/// limit: a copy of a held Email kept in the same Drafts mailbox with the
/// same Message-ID and the private markers, which another client then
/// submits and leaves there, satisfies the sweep (a final submission names
/// it, none pending) and is destroyed by bifrost. Restore is not exposed:
/// its id always comes from the withdrawn submission. Revisit if a client
/// that copies `$bifrost-` keywords turns up.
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

/// Attach the restore patch to a cancel of `submission`: `$draft` on, the
/// hold keyword and `digest` off, applied by the server only if the cancel
/// itself succeeds (RFC 8621 s7.5 `onSuccessUpdateEmail`).
pub(super) fn attach_restore(
    cancel: &mut crate::email_submission::EmailSubmissionSet,
    submission: &crate::email_submission::EmailSubmissionId,
    digest: &Keyword,
) {
    let draft = Keyword::parse(DRAFT_KEYWORD).expect("valid standard keyword");
    cancel
        .on_success_update_email_id(submission.clone())
        .keyword(&draft, true)
        .keyword(&hold_keyword(), false)
        .keyword(digest, false);
}

const WITHDRAWN_PREFIX: &str = "$bifrost-withdrawn-";
const DISPATCHING_PREFIX: &str = "$bifrost-dispatching-";
const WITHDRAWAL_LEASE_SECONDS: u64 = 3600;

pub(super) struct Intent {
    pub(super) withdrawn: Keyword,
    pub(super) dispatching: Keyword,
}

impl Intent {
    pub(super) fn mint() -> Result<Self, bifrost_types::AccountError> {
        use bifrost_types::AccountOperation::RescheduleSend;
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes).map_err(|_| {
            crate::sync::error::internal_runtime_failure(
                RescheduleSend,
                "reschedule entropy unavailable",
            )
        })?;
        let now = unix_seconds().ok_or_else(|| {
            crate::sync::error::internal_runtime_failure(
                RescheduleSend,
                "reschedule clock predates Unix epoch",
            )
        })?;
        let generation = u64::from_be_bytes(bytes);
        let marker = |text| {
            Keyword::parse(text).map_err(|_| {
                crate::sync::error::internal_runtime_failure(
                    RescheduleSend,
                    "invalid generated reschedule marker",
                )
            })
        };
        Ok(Self {
            withdrawn: marker(format!("{WITHDRAWN_PREFIX}{generation:016x}-{now}"))?,
            dispatching: marker(format!("{DISPATCHING_PREFIX}{generation:016x}"))?,
        })
    }
}

fn unix_seconds() -> Option<u64> {
    Some(SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs())
}

fn expired_withdrawal(marker: &Keyword, now: u64) -> bool {
    let Some((generation, timestamp)) = marker
        .as_str()
        .strip_prefix(WITHDRAWN_PREFIX)
        .and_then(|suffix| suffix.split_once('-'))
    else {
        return false;
    };
    generation.len() == 16
        && generation.bytes().all(|byte| byte.is_ascii_hexdigit())
        && timestamp.bytes().all(|byte| byte.is_ascii_digit())
        && timestamp
            .parse::<u64>()
            .ok()
            .is_some_and(|seconds| now.saturating_sub(seconds) > WITHDRAWAL_LEASE_SECONDS)
}

/// The Email's scheduled-send operation markers. Held and filed reschedules
/// and filed cancels use them to protect the Email while a queue operation
/// is active or its outcome still needs reconciliation.
pub(in crate::sync) fn operation_markers(email: &Email) -> Vec<Keyword> {
    email
        .keywords()
        .into_iter()
        .filter(|keyword| {
            keyword.starts_with(WITHDRAWN_PREFIX)
                || keyword.starts_with(DISPATCHING_PREFIX)
                || keyword.starts_with(super::filed_send::WITHDRAWING_PREFIX)
                || keyword.starts_with(super::filed_send::CANCELLING_PREFIX)
                || keyword.eq_ignore_ascii_case(super::filed_send::RESCHEDULING_KEYWORD)
        })
        .map(|keyword| Keyword::parse(keyword).expect("decoded Email keyword"))
        .collect()
}

/// The properties a hold is verified from.
pub(super) fn hold_properties() -> [Property; 4] {
    [
        Property::Id,
        Property::Keywords,
        Property::MailboxIds,
        Property::MessageId,
    ]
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
/// exactly one Message-ID, and the digest matching.
pub(super) fn verified_digest(email: &Email) -> Option<Keyword> {
    let has = |wanted: &str| {
        email
            .keywords()
            .iter()
            .any(|keyword| keyword.eq_ignore_ascii_case(wanted))
    };
    if !has(HOLD_KEYWORD) {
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
        markers: Vec<Keyword>,
        draft: bool,
    },
    /// The Email exists and is not verified held. A missing marker view
    /// means there was no readable placement evidence for a new intent.
    NotHeld {
        state: ObjectState<Email>,
        markers: Option<Vec<Keyword>>,
    },
    /// The Email is gone.
    Gone,
}

/// Read `id` and verify its hold.
pub(super) async fn read_hold(mail: &MailAccount, id: &EmailId) -> Result<Hold, crate::Error> {
    let response = mail
        .call(
            EmailGet::new()
                .ids([id.clone()])
                .properties(hold_properties()),
        )
        .await?;
    let state = response.state().clone();
    if state.as_str().is_empty() {
        return Err(crate::Error::MissingResponseField("Email/get.state"));
    }
    match response.answer(id, |email| email.id() == Some(id)) {
        crate::core::answer::IdAnswer::NotFound(_) => Ok(Hold::Gone),
        answer => {
            let email = answer.into_result(id.as_str(), response.answer_context)?;
            Ok(match verified_digest(email) {
                Some(digest) => Hold::Held {
                    state,
                    digest,
                    markers: operation_markers(email),
                    draft: email.keywords().contains(&DRAFT_KEYWORD),
                },
                None => {
                    let markers = operation_markers(email);
                    let may_be_filed = email.has_mailbox_ids()
                        && !email.keywords().contains(&DRAFT_KEYWORD)
                        && !carries_hold(email);
                    Hold::NotHeld {
                        state,
                        markers: (email.has_keywords() && (may_be_filed || !markers.is_empty()))
                            .then_some(markers),
                    }
                }
            })
        }
    }
}

/// Guarded restore attempts. The guard is the account-wide Email state, so
/// any unrelated Email change between the read and the patch (new mail
/// arriving) refuses it with `stateMismatch`; each retry re-reads and
/// re-verifies the hold at a fresh state before patching again.
const RESTORE_ATTEMPTS: u32 = 3;

/// Claim the Email before any replacement can be dispatched. A proven
/// refusal of the implicit patch permits a direct claim on a marker-free
/// hold. All other answers require the worker's own withdrawal marker.
pub(super) async fn claim(
    mail: &MailAccount,
    id: &EmailId,
    intent: &Intent,
    mut withdrawal_refused: bool,
) -> Result<bool, crate::Error> {
    for _ in 0..RESTORE_ATTEMPTS {
        let Hold::Held { state, markers, .. } = read_hold(mail, id).await? else {
            return Ok(false);
        };
        let remove_withdrawn = markers == [intent.withdrawn.clone()];
        if !(remove_withdrawn || withdrawal_refused && markers.is_empty()) {
            return Ok(false);
        }
        // Once observed, loss of our withdrawal forfeits the claim even
        // if the implicit reply previously said that it was refused.
        withdrawal_refused &= !remove_withdrawn;
        let patched = execute(mail, Guard::Exact(&state), || {
            let mut set = EmailSet::new();
            let patch = set.update(id.clone()).keyword(&intent.dispatching, true);
            if remove_withdrawn {
                patch.keyword(&intent.withdrawn, false);
            }
            Ok(set)
        })
        .await;
        match patched.and_then(|mut response| response.updated(id).map(drop)) {
            Ok(()) => return Ok(true),
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {}
            Err(_) => {
                // A lost reply can still leave us the sole dispatch owner.
                return Ok(matches!(
                    read_hold(mail, id).await?,
                    Hold::Held { markers, .. } if markers == [intent.dispatching.clone()]
                ));
            }
        }
    }
    Ok(false)
}

async fn restore_patch(
    mail: &MailAccount,
    id: &EmailId,
    state: &ObjectState<Email>,
    digest: &Keyword,
    marker: &Keyword,
) -> Result<(), crate::Error> {
    let draft = Keyword::parse(DRAFT_KEYWORD).expect("valid standard keyword");
    let mut response = execute(mail, Guard::Exact(state), || {
        let mut set = EmailSet::new();
        set.update(id.clone())
            .keyword(&draft, true)
            .keyword(&hold_keyword(), false)
            .keyword(digest, false)
            .keyword(marker, false);
        Ok(set)
    })
    .await?;
    response.updated(id).map(drop)
}

/// Restore only the caller's dispatch claim after a proven failed create.
/// A moved Email state invalidates both the hold read and the rival check.
pub(super) async fn restore_claim(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
    intent: &Intent,
) -> Result<(), crate::Error> {
    for attempt in 0..RESTORE_ATTEMPTS {
        let Hold::Held {
            state,
            digest,
            markers,
            ..
        } = read_hold(mail, id).await?
        else {
            break;
        };
        if markers != [intent.dispatching.clone()]
            || (attempt > 0 && super::draft_update::email_submitted(owner, id).await?)
        {
            break;
        }
        match restore_patch(mail, id, &state, &digest, &intent.dispatching).await {
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {}
            outcome => return outcome,
        }
    }
    Ok(())
}

/// Settle a window of held Emails and advance the owner's walk.
pub(super) async fn sweep(owner: &SubmissionAccount, position: &mut u64) {
    let Ok(mail) = owner.view::<crate::core::capability::Mail>() else {
        return;
    };
    let Ok(query_position) = crate::core::query::QueryPosition::try_from(*position) else {
        *position = 0;
        return;
    };
    let Ok(found) = mail
        .call(
            crate::email::EmailQuery::new()
                .filter(crate::email::query::Filter::has_keyword(hold_keyword()))
                .position(query_position)
                .limit(SWEEP_LIMIT),
        )
        .await
    else {
        return;
    };
    let start = found.position();
    if found.ids().is_empty() {
        *position = 0;
        return;
    }
    if start != *position {
        *position = 0;
        return;
    }
    let mut retained = 0;
    for id in found.into_ids() {
        if !matches!(settle(owner, &mail, &id).await, Ok(true)) {
            retained += 1;
        }
    }
    // Removal shrinks the preceding query window. With concurrent mail
    // changes a window may skip rows until the next wrap.
    *position = position.checked_add(retained).unwrap_or(0);
}

/// Restore an expired withdrawal or destroy a resolved, marker-free hold.
/// Both use the state observed before examining the submission evidence.
async fn settle(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
) -> Result<bool, crate::Error> {
    use crate::email_submission::UndoStatus;
    let Hold::Held {
        state,
        digest,
        markers,
        draft,
    } = read_hold(mail, id).await?
    else {
        return Ok(false);
    };
    match markers.as_slice() {
        [marker] if unix_seconds().is_some_and(|now| expired_withdrawal(marker, now)) => {
            if super::draft_update::email_submitted(owner, id).await? {
                return Ok(false);
            }
            restore_patch(mail, id, &state, &digest, marker).await?;
        }
        [] if !draft => {
            if !named_by(owner, id, UndoStatus::Final).await?
                || named_by(owner, id, UndoStatus::Pending).await?
            {
                return Ok(false);
            }
            let mut response = execute(mail, Guard::Exact(&state), || {
                Ok(EmailSet::new().destroy([id.clone()]))
            })
            .await?;
            response.destroyed(id)?;
        }
        _ => return Ok(false),
    }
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
    if found.position() != 0
        || found.limit() == Some(0)
        || found.total().is_some_and(|total| total > 0)
    {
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
        super::verified_digest(email)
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
