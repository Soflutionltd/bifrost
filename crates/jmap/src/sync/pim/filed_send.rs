//! The Email of a FILED scheduled send: one whose Email was moved to Sent
//! when the submission was created (`EmailPatch::submitted_to_sent`), as
//! opposed to a held one (`held_send`), which declined its Sent copy.
//!
//! Two user expectations drive this module. An Outlook user who withdraws a
//! scheduled message finds it back in Drafts as an editable draft, whichever
//! kind it was. And a message whose send time is being moved is still a
//! scheduled send: moving it to Trash or expunging it mid-reschedule must be
//! refused as it is while the send is queued.
//!
//! A held Email gets the second property from its fixed `$bifrost-held`
//! keyword, which every generic door refuses. A filed Email has nothing like
//! it, and JMAP reschedules by cancel-then-create, so between the two writes
//! no pending submission names the Email and `mail_set::refuse_pending` has
//! nothing to find. The reschedule therefore claims the Email BEFORE it
//! cancels: an exact-state `Email/set` adds [`RESCHEDULING_KEYWORD`] (fixed,
//! so recovery can find it with `hasKeyword`) and a withdrawing marker
//! `$bifrost-withdrawing-<generation>-<hint>-<unix seconds>`, where `hint`
//! is the first 16 hex digits of the SHA-256 of the original submission id
//! (ids are case-sensitive and servers lowercase keywords, so the id itself
//! cannot ride in one). The generic doors read the marker from the same
//! `Email/get` whose state guards their write, so the fence is exact from the
//! moment the claim lands, before the pending row disappears.
//!
//! Phases and who may end them. The rule throughout: a claim is cleared
//! only by its own worker, or by someone whose exact-state Email write the
//! worker must lose before it can send another queue-changing request, or
//! once the outcome of that request is settled.
//!
//! - Withdrawing: the worker swaps it for `$bifrost-dispatching-<generation>`
//!   under exact state after its cancel is confirmed, and only then looks
//!   for a rival and creates the replacement, whose `onSuccessUpdateEmail`
//!   strips the dispatching marker and the fixed keyword. A worker whose
//!   cancel was proven not applied releases its withdrawing marker when a
//!   fresh read shows the original still pending or final. Canceled by
//!   someone else, gone, or unreadable: the marker is left, handed to the
//!   cancel door or to recovery. The cancel door may take over a withdrawing
//!   marker before it requests cancellation, fencing the worker's swap. Recovery
//!   (the scheduled-queue listing's sweep) acts on a withdrawing marker older
//!   than one hour only when the original submission is found by its hint on
//!   a complete page: canceled restores, final releases, anything else stays.
//! - Dispatching: never cleared by recovery and never by a clock. Its worker
//!   releases it after a correlated create whose implicit cleanup did not
//!   confirm, and releases (or restores, see below) it when it knows no
//!   attempt of its generation can have been applied. A dispatching marker
//!   whose outcome is unknown stays, and the generic doors keep refusing the
//!   Email as a scheduled send until explicit abandonment: a dispatch may
//!   have gone out, and a provider may have purged its row.
//!
//! The restore ([`settle`] with `restore`) is a fresh read and a separate
//! exact-state `Email/set`, never an `onSuccessUpdateEmail` on the cancel:
//! the move is only right while the Email still sits where its submission
//! filed it, which only a read can see. It returns an Email to Drafts only
//! when it is a member of the Sent-role mailbox, lacks `$draft`, carries no
//! hold keyword and no marker but the caller's own, and a fresh pending-or-
//! final query finds no submission naming it. Then: `mailboxIds/<sent>`
//! null, `mailboxIds/<drafts>` true, `keywords/$draft` true, the caller's
//! markers null, as dotted paths so an unrelated membership (a label, a
//! shared folder) survives. Placement is a heuristic, not provenance: a
//! client resubmitting an old Sent message whose first submission was
//! purged would get it back as a draft. No provenance marker is kept,
//! because schedules other clients filed have none and their users expect
//! the same. An Email outside Sent (another client's resend of a received
//! message, a copy the user already archived) keeps its placement; the
//! caller's settled markers are still released.
//!
//! Cancellation installs a distinct, exact-state marker before withdrawal,
//! or takes over a withdrawing reschedule of the same submission. This
//! fences the reschedule worker's transition to dispatching. A confirmed
//! cancellation returns the draft and clears the marker in one write. The
//! queue sweep can finish that work on a fresh client once it sees the
//! original canceled. A final original only releases the claim.
//!
//! The explicit abandonment door gives the user control of a filed Email
//! after losing queue evidence. It removes only the exact claim it read.
//! In particular it cannot recall a replacement already in flight. A
//! client submitting the Email between a rival query and a write is outside
//! the fence: JMAP has no guard spanning both object types.

use std::time::{SystemTime, UNIX_EPOCH};

use super::{MailAccount, SubmissionAccount};
use crate::core::id::ObjectState;
use crate::email::keyword::Keyword;
use crate::email::{DRAFT_KEYWORD, Email, EmailGet, EmailId, EmailSet, Property};
use crate::email_submission::{EmailSubmissionId, UndoStatus};
use crate::mailbox::MailboxId;
use crate::sync::mail_set::{Guard, execute};
use bifrost_types::{AccountOperation, DraftRestoration, FolderRole};

/// The fixed keyword every filed Email under a reschedule claim carries.
pub(super) const RESCHEDULING_KEYWORD: &str = "$bifrost-rescheduling";

/// The prefix of the pre-cancel claim.
pub(super) const WITHDRAWING_PREFIX: &str = "$bifrost-withdrawing-";

pub(super) const CANCELLING_PREFIX: &str = "$bifrost-cancelling-";

const DISPATCHING_PREFIX: &str = "$bifrost-dispatching-";

/// How long recovery leaves a withdrawing claim to its worker.
const WITHDRAWING_LEASE_SECONDS: u64 = 3600;

/// Exact-state attempts before a moving Email state is given up on.
const ATTEMPTS: u32 = 3;

/// Filed Emails one recovery pass visits.
const SWEEP_LIMIT: usize = 64;

/// Submissions naming one Email that recovery reads to find the original.
const ORIGINAL_LOOKUP_LIMIT: usize = 64;

fn keyword(text: &str) -> Keyword {
    Keyword::parse(text).expect("a bifrost marker is a valid keyword")
}

pub(super) fn rescheduling_keyword() -> Keyword {
    keyword(RESCHEDULING_KEYWORD)
}

/// The first 16 lowercase hex digits of the SHA-256 of a submission id.
pub(super) fn submission_hint(id: &EmailSubmissionId) -> String {
    use sha2::Digest;
    use std::fmt::Write;
    let digest = sha2::Sha256::digest(id.as_str().as_bytes());
    let mut hint = String::with_capacity(16);
    for byte in &digest[..8] {
        let _ = write!(hint, "{byte:02x}");
    }
    hint
}

fn unix_seconds() -> Option<u64> {
    Some(SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs())
}

/// One reschedule's claim on a filed Email.
pub(super) struct Claim {
    pub(super) withdrawing: Keyword,
    pub(super) dispatching: Keyword,
}

impl Claim {
    pub(super) fn mint(original: &EmailSubmissionId) -> Result<Self, bifrost_types::AccountError> {
        Self::mint_with(
            original,
            AccountOperation::RescheduleSend,
            WITHDRAWING_PREFIX,
        )
    }

    fn mint_with(
        original: &EmailSubmissionId,
        operation: AccountOperation,
        prefix: &str,
    ) -> Result<Self, bifrost_types::AccountError> {
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes).map_err(|_| {
            crate::sync::error::internal_runtime_failure(
                operation,
                "scheduled-send entropy unavailable",
            )
        })?;
        let now = unix_seconds().ok_or_else(|| {
            crate::sync::error::internal_runtime_failure(
                operation,
                "scheduled-send clock predates Unix epoch",
            )
        })?;
        let generation = u64::from_be_bytes(bytes);
        let hint = submission_hint(original);
        Ok(Self {
            withdrawing: keyword(&format!("{prefix}{generation:016x}-{hint}-{now}")),
            dispatching: keyword(&format!("{DISPATCHING_PREFIX}{generation:016x}")),
        })
    }

    /// The marker set while the claim is withdrawing.
    pub(super) fn withdrawing_set(&self) -> Vec<Keyword> {
        vec![rescheduling_keyword(), self.withdrawing.clone()]
    }

    /// The marker set while the claim is dispatching.
    pub(super) fn dispatching_set(&self) -> Vec<Keyword> {
        vec![rescheduling_keyword(), self.dispatching.clone()]
    }
}

/// The hint and mint time a withdrawing marker carries.
fn parse_withdrawing(marker: &Keyword) -> Option<(&str, u64)> {
    parse_intent(marker, WITHDRAWING_PREFIX)
}

fn parse_intent<'a>(marker: &'a Keyword, prefix: &str) -> Option<(&'a str, u64)> {
    let mut parts = marker.as_str().strip_prefix(prefix)?.split('-');
    let generation = parts.next()?;
    let hint = parts.next()?;
    let seconds = parts.next()?;
    let hex = |text: &str| text.len() == 16 && text.bytes().all(|byte| byte.is_ascii_hexdigit());
    (parts.next().is_none() && hex(generation) && hex(hint))
        .then(|| seconds.parse().ok().map(|seconds| (hint, seconds)))
        .flatten()
}

/// Whether `markers` is exactly the fixed keyword and a withdrawing marker
/// naming `original`.
pub(super) fn withdrawing_for(markers: &[Keyword], original: &EmailSubmissionId) -> bool {
    let hint = submission_hint(original);
    markers.len() == 2
        && markers.contains(&rescheduling_keyword())
        && markers
            .iter()
            .any(|marker| parse_withdrawing(marker).is_some_and(|(found, _)| found == hint))
}

pub(super) fn same_set(left: &[Keyword], right: &[Keyword]) -> bool {
    left.len() == right.len() && left.iter().all(|keyword| right.contains(keyword))
}

/// What one read of a filed Email established.
struct Read {
    state: ObjectState<Email>,
    markers: Vec<Keyword>,
    /// Sent membership, no `$draft` and no hold: the placement a restore
    /// may undo. `None` when the read could not tell.
    filed_in_sent: Option<bool>,
}

async fn read(
    mail: &MailAccount,
    id: &EmailId,
    sent: Option<&MailboxId>,
) -> Result<Option<Read>, crate::Error> {
    let response = mail
        .call(EmailGet::new().ids([id.clone()]).properties([
            Property::Id,
            Property::Keywords,
            Property::MailboxIds,
        ]))
        .await?;
    let state = response.state().clone();
    if state.as_str().is_empty() {
        return Err(crate::Error::MissingResponseField("Email/get.state"));
    }
    let email = match response.answer(id, |email| email.id() == Some(id)) {
        crate::core::answer::IdAnswer::NotFound(_) => return Ok(None),
        answer => answer.into_result(id.as_str(), response.answer_context)?,
    };
    if !email.has_keywords() {
        return Err(crate::Error::MissingResponseField("Email/get.keywords"));
    }
    let filed_in_sent = (email.has_mailbox_ids() && sent.is_some()).then(|| {
        sent.is_some_and(|sent| email.mailbox_ids().contains(&sent))
            && !email.keywords().contains(&DRAFT_KEYWORD)
            && !super::held_send::carries_hold(email)
    });
    Ok(Some(Read {
        state,
        markers: super::held_send::operation_markers(email),
        filed_in_sent,
    }))
}

/// Install the withdrawing claim under the exact state the reschedule
/// preflight read the Email at. `Ok(false)`: the state moved, nothing was
/// written, and the caller re-runs its preflight. A lost answer is decided
/// by reading back.
pub(super) async fn install(
    mail: &MailAccount,
    id: &EmailId,
    state: &ObjectState<Email>,
    claim: &Claim,
) -> Result<bool, crate::Error> {
    let written = execute(mail, Guard::Exact(state), || {
        let mut set = EmailSet::new();
        set.update(id.clone())
            .keyword(&rescheduling_keyword(), true)
            .keyword(&claim.withdrawing, true);
        Ok(set)
    })
    .await;
    match written.and_then(|mut response| response.updated(id).map(drop)) {
        Ok(()) => Ok(true),
        Err(error) if crate::sync::error::is_state_mismatch(&error) => Ok(false),
        Err(error) if !matches!(error, crate::Error::Set(_)) => Ok(read(mail, id, None)
            .await?
            .is_some_and(|read| same_set(&read.markers, &claim.withdrawing_set()))),
        Err(error) => Err(error),
    }
}

/// Fence a filed withdrawal before sending it. A cancel may take over a
/// reschedule of the same submission while that worker is still withdrawing.
pub(super) async fn prepare_cancel(
    mail: &MailAccount,
    id: &EmailId,
    mut state: ObjectState<Email>,
    mut markers: Vec<Keyword>,
    original: &EmailSubmissionId,
) -> Result<Option<Vec<Keyword>>, bifrost_types::AccountError> {
    const OP: AccountOperation = AccountOperation::CancelScheduledSend;
    let hint = submission_hint(original);
    for _ in 0..ATTEMPTS {
        if let Some(marker) = filed_intent(&markers)
            && parse_intent(marker, CANCELLING_PREFIX).is_some_and(|(found, _)| found == hint)
        {
            return Ok(Some(markers));
        }
        if !markers.is_empty() && !withdrawing_for(&markers, original) {
            return Ok(None);
        }
        let claim = Claim::mint_with(original, OP, CANCELLING_PREFIX)?;
        let expected = claim.withdrawing_set();
        let written = execute(mail, Guard::Exact(&state), || {
            let mut set = EmailSet::new();
            let patch = set.update(id.clone());
            for marker in &markers {
                if !expected.contains(marker) {
                    patch.keyword(marker, false);
                }
            }
            patch
                .keyword(&rescheduling_keyword(), true)
                .keyword(&claim.withdrawing, true);
            Ok(set)
        })
        .await
        .and_then(|mut response| response.updated(id).map(drop));
        match written {
            Ok(()) => return Ok(Some(expected)),
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {
                let Ok(super::held_send::Hold::NotHeld {
                    state: fresh_state,
                    markers: Some(fresh_markers),
                }) = super::held_send::read_hold(mail, id).await
                else {
                    return Ok(None);
                };
                state = fresh_state;
                markers = fresh_markers;
            }
            Err(_) => {
                return Ok(read(mail, id, None)
                    .await
                    .ok()
                    .flatten()
                    .filter(|current| same_set(&current.markers, &expected))
                    .map(|_| expected));
            }
        }
    }
    Ok(None)
}

fn filed_intent(markers: &[Keyword]) -> Option<&Keyword> {
    let [first, second] = markers else {
        return None;
    };
    if *first == rescheduling_keyword() {
        Some(second)
    } else if *second == rescheduling_keyword() {
        Some(first)
    } else {
        None
    }
}

pub(super) async fn still_dispatching(
    mail: &MailAccount,
    id: &EmailId,
    claim: &Claim,
) -> Result<bool, crate::Error> {
    Ok(read(mail, id, None)
        .await?
        .is_some_and(|current| same_set(&current.markers, &claim.dispatching_set())))
}

/// Explicitly release a filed claim without changing the queue or placement.
/// An Outlook user may need to manage the message even after the provider
/// purges the outcome. Releasing a cancel claim also gives up draft recovery.
pub(in crate::sync) async fn abandon(
    mail: &MailAccount,
    id: &EmailId,
) -> Result<bool, crate::Error> {
    let Some(current) = read(mail, id, None).await? else {
        return Ok(false);
    };
    let Some(marker) = filed_intent(&current.markers) else {
        return Ok(false);
    };
    if parse_withdrawing(marker).is_none()
        && parse_intent(marker, CANCELLING_PREFIX).is_none()
        && !marker.as_str().starts_with(DISPATCHING_PREFIX)
    {
        return Ok(false);
    }
    clear_markers(mail, id, &current).await?;
    Ok(true)
}

async fn clear_markers(
    mail: &MailAccount,
    id: &EmailId,
    current: &Read,
) -> Result<(), crate::Error> {
    execute(mail, Guard::Exact(&current.state), || {
        let mut set = EmailSet::new();
        remove_markers(set.update(id.clone()), current);
        Ok(set)
    })
    .await?
    .updated(id)
    .map(drop)
}

fn remove_markers(patch: &mut crate::email::EmailPatch, current: &Read) {
    for marker in &current.markers {
        patch.keyword(marker, false);
    }
}

/// Return the draft and retire its intent in a single exact-state write.
/// Keep the intent if the evidence or the write is inconclusive so another
/// queue listing can finish the user's request after a restart.
pub(super) async fn restore_cancel(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
    markers: &[Keyword],
) -> DraftRestoration {
    use DraftRestoration::*;
    match settle_inner(
        owner,
        mail,
        id,
        |found| same_set(found, markers),
        true,
        AccountOperation::CancelScheduledSend,
    )
    .await
    {
        Ok((_, outcome)) => outcome,
        Err(crate::Error::Set(error))
            if *error.error_type() == crate::core::set::SetErrorType::NotFound =>
        {
            Gone
        }
        Err(crate::Error::Set(_)) => Refused,
        Err(_) => Unconfirmed,
    }
}

/// Swap the worker's withdrawing marker for its dispatching one, under the
/// exact state of a read that shows the withdrawing set and nothing else.
/// `Ok(false)`: the claim is no longer the worker's (recovery or the cancel
/// door took it over), and no replacement may be dispatched.
pub(super) async fn dispatch(
    mail: &MailAccount,
    id: &EmailId,
    claim: &Claim,
) -> Result<bool, crate::Error> {
    for _ in 0..ATTEMPTS {
        let Some(current) = read(mail, id, None).await? else {
            return Ok(false);
        };
        if !same_set(&current.markers, &claim.withdrawing_set()) {
            return Ok(false);
        }
        let written = execute(mail, Guard::Exact(&current.state), || {
            let mut set = EmailSet::new();
            set.update(id.clone())
                .keyword(&claim.withdrawing, false)
                .keyword(&claim.dispatching, true);
            Ok(set)
        })
        .await;
        match written.and_then(|mut response| response.updated(id).map(drop)) {
            Ok(()) => return Ok(true),
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {}
            Err(_) => {
                return Ok(read(mail, id, None)
                    .await?
                    .is_some_and(|read| same_set(&read.markers, &claim.dispatching_set())));
            }
        }
    }
    Ok(false)
}

/// Release the worker's withdrawing claim after its own cancel was proven
/// not applied, but only while a fresh read shows the original submission
/// still pending or final. Proof that this call's cancel failed is not
/// proof that nobody withdrew the send: canceled by another caller, gone,
/// or unreadable, the claim is left for the cancel door that withdrew it
/// or for recovery. Best effort.
pub(super) async fn release_unwithdrawn(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
    original: &EmailSubmissionId,
    claim: &Claim,
) {
    let Ok(rows) = owner
        .call(crate::email_submission::EmailSubmissionGet::new().ids([original.clone()]))
        .await
    else {
        return;
    };
    let settled = matches!(
        rows.answer(original, |row| row.id() == Some(original)),
        crate::core::answer::IdAnswer::Ok(row)
            if matches!(row.undo_status(), Some(UndoStatus::Pending | UndoStatus::Final))
    );
    if settled {
        let _ = settle(
            owner,
            mail,
            id,
            |markers| same_set(markers, &claim.withdrawing_set()),
            false,
            AccountOperation::RescheduleSend,
        )
        .await;
    }
}

/// Release a settled claim and, with `restore`, return the Email to Drafts
/// when its placement and the submission evidence allow (module doc).
/// `owns` decides from the markers a read shows whether they are the
/// caller's to clear; anything else leaves the Email alone. Best effort:
/// the outcome is not reported, and a failure leaves the markers for the
/// worker's next attempt or for recovery.
pub(super) async fn settle(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
    owns: impl Fn(&[Keyword]) -> bool,
    restore: bool,
    operation: AccountOperation,
) -> Result<bool, crate::Error> {
    settle_inner(owner, mail, id, owns, restore, operation)
        .await
        .map(|(released, _)| released)
}

async fn settle_inner(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
    owns: impl Fn(&[Keyword]) -> bool,
    restore: bool,
    operation: AccountOperation,
) -> Result<(bool, DraftRestoration), crate::Error> {
    let roles = if restore {
        super::containers::role_mailboxes(mail, &[FolderRole::Sent, FolderRole::Drafts], operation)
            .await
            .unwrap_or_default()
    } else {
        Default::default()
    };
    let sent = roles.get(&FolderRole::Sent);
    let drafts = roles.get(&FolderRole::Drafts);
    for _ in 0..ATTEMPTS {
        let Some(current) = read(mail, id, sent).await? else {
            return Ok((false, DraftRestoration::Gone));
        };
        if !owns(&current.markers) {
            return Ok((false, DraftRestoration::Unconfirmed));
        }
        let to_drafts = match (restore, drafts, current.filed_in_sent) {
            (true, Some(drafts), Some(true)) => {
                if super::draft_update::email_submitted(owner, id).await? {
                    None
                } else {
                    Some(drafts)
                }
            }
            (true, _, None | Some(true)) => return Ok((false, DraftRestoration::Unconfirmed)),
            _ => None,
        };
        let written = if let (Some(drafts), Some(sent)) = (to_drafts, sent) {
            execute(mail, Guard::Exact(&current.state), || {
                let mut set = EmailSet::new();
                let patch = set.update(id.clone());
                remove_markers(patch, &current);
                if drafts != sent {
                    patch.mailbox_id(sent, false);
                }
                patch.mailbox_id(drafts, true).keyword(
                    &Keyword::parse(DRAFT_KEYWORD).expect("valid standard keyword"),
                    true,
                );
                Ok(set)
            })
            .await
            .and_then(|mut response| response.updated(id).map(drop))
        } else {
            if current.markers.is_empty() {
                return Ok((false, DraftRestoration::NotAttempted));
            }
            clear_markers(mail, id, &current).await
        };
        match written {
            Ok(()) => {
                return Ok((
                    true,
                    if to_drafts.is_some() {
                        DraftRestoration::Restored
                    } else {
                        DraftRestoration::NotAttempted
                    },
                ));
            }
            Err(error) if crate::sync::error::is_state_mismatch(&error) => {}
            Err(error) => return Err(error),
        }
    }
    Ok((false, DraftRestoration::Unconfirmed))
}

/// Recover one filed Email found under the fixed keyword: a withdrawing
/// claim past its lease or a cancel intent, whose original submission is
/// found by its hint on a complete page of the submissions naming the
/// Email. Canceled restores, final releases, and all other evidence leaves
/// the marker for the worker or explicit abandonment. `Ok(true)` when the
/// fixed keyword was removed, which shrinks the walk's window.
async fn recover(
    owner: &SubmissionAccount,
    mail: &MailAccount,
    id: &EmailId,
) -> Result<bool, crate::Error> {
    let Some(current) = read(mail, id, None).await? else {
        return Ok(false);
    };
    let Some(marker) = filed_intent(&current.markers) else {
        return Ok(false);
    };
    let cancel = parse_intent(marker, CANCELLING_PREFIX);
    let Some((hint, minted)) = cancel.or_else(|| parse_withdrawing(marker)) else {
        return Ok(false);
    };
    if cancel.is_none()
        && unix_seconds().is_none_or(|now| now.saturating_sub(minted) <= WITHDRAWING_LEASE_SECONDS)
    {
        return Ok(false);
    }
    let Some(status) = original_status(owner, id, hint).await? else {
        return Ok(false);
    };
    let restore = match status {
        UndoStatus::Canceled => true,
        UndoStatus::Final => false,
        _ => return Ok(false),
    };
    let expected = current.markers.clone();
    settle(
        owner,
        mail,
        id,
        |markers| same_set(markers, &expected),
        restore,
        AccountOperation::ScheduledSendsList,
    )
    .await
}

/// The status of the one submission naming `id` whose id hashes to `hint`,
/// read from a complete first page. `None` when no single one is found.
async fn original_status(
    owner: &SubmissionAccount,
    id: &EmailId,
    hint: &str,
) -> Result<Option<UndoStatus>, crate::Error> {
    use crate::email_submission::query::Filter;
    let found = owner
        .call(
            crate::email_submission::EmailSubmissionQuery::new()
                .filter(Filter::email_ids([id.clone()]))
                .limit(ORIGINAL_LOOKUP_LIMIT)
                .calculate_total(true),
        )
        .await?;
    let ids = found.ids();
    if found.position() != 0 || found.total() != Some(ids.len()) {
        return Ok(None);
    }
    let matching: Vec<_> = ids
        .iter()
        .filter(|candidate| submission_hint(candidate) == hint)
        .collect();
    let [original] = matching.as_slice() else {
        return Ok(None);
    };
    let original = (*original).clone();
    let rows = owner
        .call(crate::email_submission::EmailSubmissionGet::new().ids([original.clone()]))
        .await?;
    match rows.answer(&original, |row| row.id() == Some(&original)) {
        crate::core::answer::IdAnswer::Ok(row) if row.email_id() == Some(id) => {
            Ok(row.undo_status().copied())
        }
        _ => Ok(None),
    }
}

/// Recover one window of filed Emails under a reschedule claim and advance
/// the owner's walk. Failures only leave Emails for a later pass.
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
                .filter(crate::email::query::Filter::has_keyword(
                    rescheduling_keyword(),
                ))
                .position(query_position)
                .limit(SWEEP_LIMIT),
        )
        .await
    else {
        return;
    };
    if found.ids().is_empty() || found.position() != *position {
        *position = 0;
        return;
    }
    let mut retained = 0;
    for id in found.into_ids() {
        if !matches!(recover(owner, &mail, &id).await, Ok(true)) {
            retained += 1;
        }
    }
    *position = position.checked_add(retained).unwrap_or(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_withdrawing_marker_names_its_original_and_mint_time() {
        let original = EmailSubmissionId::new("Sub-Case-1");
        let claim = Claim::mint(&original).unwrap();
        let (hint, minted) = parse_withdrawing(&claim.withdrawing).unwrap();
        assert_eq!(hint, submission_hint(&original));
        assert!(minted > 0);
        assert!(withdrawing_for(&claim.withdrawing_set(), &original));
        // Ids are case-sensitive: another id does not match.
        assert!(!withdrawing_for(
            &claim.withdrawing_set(),
            &EmailSubmissionId::new("sub-case-1")
        ));
        assert!(!withdrawing_for(&claim.dispatching_set(), &original));
        assert!(claim.withdrawing.as_str().len() <= 255);
    }
}
