//! JMAP `draft_update`: an edit saved as a replacement Email.
//!
//! RFC 8621 section 4.6 lets a client change only `keywords` and
//! `mailboxIds` on a stored Email, so an edit to any other part of a draft is
//! a new Email that replaces the old one. The flow:
//!
//! 1. Resolve the caller's identity into From, on the caller's patch alone.
//! 2. Read the stored draft and the Email state, and refuse one that is no
//!    longer a draft (`$draft` gone) or has a pending submission: a scheduled
//!    message is not edited by saving a draft over it. A body or attachment
//!    edit is planned on that read (removals resolved, the stored side of
//!    the new body built and checked) before the staging cleanup and any
//!    upload. A header edit checks the source blob on that same read.
//! 3. Write the replacement guarded by that exact state (`draft_edit` decides
//!    how), with the stored mailboxes and keywords, a fresh Message-ID and
//!    a recovery keyword. A `stateMismatch` re-reads and re-checks from step
//!    2, a bounded number of times; nothing was written.
//! 4. Retire the stored draft only behind a guard on the state the write
//!    produced, and never try a second destroy: a mismatch means something
//!    else changed the account, and a stale copy left in Drafts is a better
//!    outcome than deleting what another client just saved.
//!
//! The consumer gets the replacement's handle and what became of the
//! original (`DraftUpdated`). A replacement the server acknowledged without
//! naming it, or whose stored octets differ from what was written, keeps the
//! original: the old handle is never traded for an unknown one.
//!
//! Known limit: the pending-submission check and the guarded write cover two
//! object types with no joint precondition, so a submission another client
//! creates between them is not seen.

use super::body::{materialize_attachments, plan_uploaded_attachments};
use super::draft_edit::{self, BodyPlanRequest};
use super::drafts::apply_draft_identity;
use super::submission::write_leg_error;
use super::{MailAccount, SubmissionAccount, to_acct_err};
use crate::core::SetCreate;
use crate::core::id::{BlobId, ObjectState};
use crate::email::keyword::Keyword;
use crate::email::{BodyProperty, DRAFT_KEYWORD, Email, EmailGet, EmailId, EmailSet, Property};
use crate::sync::error::{finish_partial, is_state_mismatch, unsupported_error};
use crate::sync::mail_set::{Guard, execute};
use crate::sync::state_cache;
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, Application, DraftEdit, DraftHandle, DraftPatch,
    DraftUpdated, ErrorScope, ObjectId, OriginalDraft, PartialCommitBuilder, PrimaryLeg,
    StepEffect, StepReplay, StepTargets, TargetCorrelation, TargetRef, TargetRole,
    UnsupportedReason,
};

const OP: AccountOperation = AccountOperation::DraftUpdate;

/// Reads and writes before a draft that keeps changing under the edit is
/// reported rather than chased.
const ATTEMPTS: usize = 3;

pub(crate) fn draft_update(
    mail: MailAccount,
    submission: Option<SubmissionAccount>,
    draft: DraftHandle,
    edit: DraftEdit,
) -> AccountFuture<Result<DraftUpdated, AccountError>> {
    Box::pin(async move {
        let source = EmailId::new(mail.family_wire(&draft.0, OP)?);
        let patch = edit.patch;
        let remove_parts = edit.remove_parts;
        // Every reference must name a part of this very Email, before any
        // read: one minted for another message, or for a version this draft
        // replaced, refuses the whole edit rather than being skipped.
        for part in &remove_parts {
            if mail.family_wire(&part.message().0, OP)? != source.as_str() {
                return Err(refused(
                    &mail,
                    &source,
                    UnsupportedReason::RequestShape,
                    "a removed part belongs to another message or to an earlier version of this draft",
                ));
            }
        }
        let removals = remove_parts
            .iter()
            .map(|part| draft_edit::Removal {
                part: part.part(),
                blob: part.blob(),
                headers: part.headers(),
            })
            .collect::<Vec<_>>();
        // Before any read or staged upload. An entry the shared rule refuses
        // would otherwise split on read-back or be dropped, turning a
        // non-empty References edit into a clear.
        bifrost_types::message_id::validate_references(
            patch.references.as_deref().unwrap_or_default(),
            bifrost_types::Protocol::Jmap,
            OP,
        )?;
        let patch = apply_draft_identity(&mail, patch, OP).await?;
        let header_only = draft_edit::is_header_only(&patch) && removals.is_empty();
        let empty = header_only && draft_edit::patched_header_names(&patch).is_empty();
        // Both writers reuse one keyword and save instant across retries.
        // Import would otherwise derive the date from a Received header.
        let stamp = (!empty).then(ReplacementStamp::mint).transpose()?;
        let mut message_id = None;
        let mut added_parts = None;
        let mut spliced_blob = None;
        let mut attempt = 0;
        let written = loop {
            attempt += 1;
            let stored = read_stored(&mail, &source, header_only).await?;
            check_editable(&mail, &stored.email, &source, submission.as_ref(), OP).await?;
            // Everything the stored draft can refuse is settled here, on the
            // read just made and before the staging cleanup or any upload:
            // the removals resolve against this tree and the rebuilt body is
            // planned and checked. Repeated on every attempt, so a retry
            // never writes a plan made from an earlier read.
            let (source_blob, plan) = if header_only {
                let blob = if empty {
                    None
                } else {
                    // An Outlook user whose draft content is missing expects
                    // the failed save to leave any staging copy intact.
                    Some(
                        stored
                            .email
                            .blob_id()
                            .filter(|blob| !blob.as_str().is_empty())
                            .ok_or_else(|| {
                                refused(
                                    &mail,
                                    &source,
                                    UnsupportedReason::DataRepresentation,
                                    "the server did not return the stored draft's blob",
                                )
                            })?,
                    )
                };
                (blob, None)
            } else {
                (None, Some(plan_rebuilt(&mail, &stored, &patch, &removals)?))
            };
            // Reject stale attachment selections before removing a staging
            // draft or transferring bytes. A retry that already transferred
            // the parts only needs the destination blobs.
            let uploaded = if added_parts.is_none() {
                plan_uploaded_attachments(
                    &mail,
                    patch.attachments_uploaded.as_deref().unwrap_or_default(),
                    OP,
                )?
            } else {
                Vec::new()
            };
            // A staging Email a restamped `draft_send` made from this draft:
            // one that was submitted refuses the edit; an unsubmitted one is
            // removed under `stored.state`, so the write below is fenced
            // against an import this sweep did not see.
            super::staged_send::settle_stagings(
                &mail,
                submission.as_ref(),
                &source,
                &stored.state,
                OP,
            )
            .await?;
            let Some(stamp) = &stamp else {
                // A no-op still proves the handle names a live, editable draft.
                return Ok(DraftUpdated::in_place(DraftHandle(
                    mail.public_id(source.as_str()),
                )));
            };
            // Each writer mints from the From it will emit. Keep the id
            // across retries: a state mismatch created no replacement, and
            // we re-read the same Email, whose headers are immutable.
            let outcome = match (source_blob, plan) {
                (Some(blob), _) => {
                    write_spliced(
                        &mail,
                        &source,
                        blob,
                        &stored,
                        &patch,
                        &mut spliced_blob,
                        stamp,
                    )
                    .await
                }
                (None, Some(plan)) => {
                    // A state mismatch invalidates the stored body plan, but
                    // the caller's attachments have already been transferred.
                    // Reuse them so one save doesn't transfer the same bytes twice.
                    let added = match &added_parts {
                        Some(parts) => parts,
                        None => added_parts.insert(
                            materialize_attachments(
                                &mail,
                                patch.attachments_inline.as_deref().unwrap_or_default(),
                                &uploaded,
                                OP,
                            )
                            .await?,
                        ),
                    };
                    let body = plan.finish(added.clone());
                    write_rebuilt(&mail, &stored, &patch, body, &mut message_id, stamp).await
                }
                (None, None) => unreachable!("a nonempty edit has a writer"),
            };
            match outcome {
                Ok(written) => break written,
                Err(Write::Moved(error)) if attempt >= ATTEMPTS => {
                    return Err(to_acct_err(OP)(*error));
                }
                Err(Write::Moved(_)) => {}
                Err(Write::Failed(error)) => return Err(error),
            }
        };
        // The stored-as-written verdict stands on its own, whatever became
        // of the original and whether the replacement was named.
        let verified = written.verified;
        let mut updated = retire(&mail, &source, written).await;
        // Every replacement reports the Message-ID it was written with.
        if let Some(message_id) = spliced_blob.map(|splice| splice.message_id).or(message_id) {
            updated = updated.written_with(message_id);
        }
        Ok(if verified {
            updated
        } else {
            updated.server_modified()
        })
    })
}

/// The stored draft and the Email state it was read at.
struct Stored {
    email: Email,
    state: ObjectState<Email>,
}

async fn read_stored(
    mail: &MailAccount,
    id: &EmailId,
    header_only: bool,
) -> Result<Stored, AccountError> {
    let mut properties = vec![
        Property::Id,
        Property::BlobId,
        Property::MailboxIds,
        Property::Keywords,
    ];
    let mut get = EmailGet::new().ids([id.clone()]);
    if !header_only {
        properties.extend([
            Property::Other("headers".to_string()),
            Property::BodyStructure,
        ]);
        get = get.body_properties([
            BodyProperty::PartId,
            BodyProperty::BlobId,
            BodyProperty::Type,
            BodyProperty::Name,
            BodyProperty::Disposition,
            BodyProperty::Cid,
            BodyProperty::Headers,
            BodyProperty::SubParts,
        ]);
    }
    let response = mail
        .call(get.properties(properties))
        .await
        .map_err(to_acct_err(OP))?;
    let not_found = response.not_found().contains(id);
    let answer_context = response.answer_context;
    let state = response.state().clone();
    let email = crate::sync::single_get::require_one(
        response.into_list(),
        |email| email.id() == Some(id),
        not_found,
        answer_context,
        id.as_str(),
        OP,
        message_scope(mail, id),
    )?;
    Ok(Stored { email, state })
}

pub(super) fn message_scope(mail: &MailAccount, id: &EmailId) -> ErrorScope {
    ErrorScope::Message {
        id: ObjectId(mail.public_id(id.as_str())),
    }
}

fn refused(
    mail: &MailAccount,
    id: &EmailId,
    reason: UnsupportedReason,
    message: &'static str,
) -> AccountError {
    unsupported_error(OP, Some(message_scope(mail, id)), reason, message)
}

/// Whether a stored Email may still be acted on as a draft: it carries
/// `$draft`, and (where the account serves Submission) no pending or final
/// submission names it. Shared by `draft_update`, `draft_discard` and
/// `draft_send`, so a handle one door refuses the others refuse too: an
/// enterprise user must never edit, discard or send again a message that
/// is scheduled or already went out.
pub(super) async fn check_editable(
    mail: &MailAccount,
    email: &Email,
    id: &EmailId,
    submission: Option<&SubmissionAccount>,
    op: AccountOperation,
) -> Result<(), AccountError> {
    let refused =
        |reason, message| unsupported_error(op, Some(message_scope(mail, id)), reason, message);
    // A held Email is a scheduled send that declined its Sent copy
    // (`held_send`). It is refused even when some writer added `$draft` to
    // it: an Outlook user edits or sends a scheduled message by cancelling
    // or rescheduling it, never as a draft beside the live schedule.
    // A reschedule claim (either kind) marks a scheduled send whose
    // submission is being replaced: no pending row may name it right now.
    if super::held_send::carries_hold(email)
        || !super::held_send::operation_markers(email).is_empty()
    {
        return Err(refused(
            UnsupportedReason::RequestShape,
            "the message is a scheduled send; cancel or reschedule it instead",
        ));
    }
    if !email.keywords().contains(&DRAFT_KEYWORD) {
        // An omitted `keywords` property fails closed too, but claims no
        // state the response did not establish.
        return Err(refused(
            UnsupportedReason::RequestShape,
            if email.has_keywords() {
                "the message is no longer a draft"
            } else {
                "the server did not confirm the message is still a draft"
            },
        ));
    }
    let Some(submission) = submission else {
        return Ok(());
    };
    let submitted = email_submitted(submission, id)
        .await
        // A read before any write: retrying it cannot send or save anything,
        // whatever the door's own operation says.
        .map_err(|error| {
            to_acct_err(op)(error)
                .into_builder()
                .idempotency_override(true)
                .try_build()
                .expect("valid draft eligibility read error")
        })?;
    if !submitted {
        Ok(())
    } else {
        Err(refused(
            UnsupportedReason::RequestShape,
            "the draft is scheduled to send or was already sent; a scheduled send is cancelled or rescheduled instead",
        ))
    }
}

/// Whether any EmailSubmission names `id` as pending (a scheduled send) or
/// final (the message already went out). Canceled ones do not count: a
/// canceled submission returns its Email to editing. Shared by the draft
/// eligibility check and the reschedule replacement, which both must not
/// submit an Email another submission already holds.
pub(super) async fn email_submitted(
    submission: &SubmissionAccount,
    id: &EmailId,
) -> Result<bool, crate::Error> {
    Ok(submission_naming(submission, id).await?.is_some())
}

/// [`email_submitted`], naming the first pending or final submission found.
pub(super) async fn submission_naming(
    submission: &SubmissionAccount,
    id: &EmailId,
) -> Result<Option<crate::email_submission::EmailSubmissionId>, crate::Error> {
    use crate::email_submission::{UndoStatus, query::Filter};
    let found = submission
        .call(
            crate::email_submission::EmailSubmissionQuery::new()
                .filter(crate::core::query::Filter::and([
                    crate::core::query::Filter::from(Filter::email_ids([id.clone()])),
                    crate::core::query::Filter::or([
                        Filter::undo_status(UndoStatus::Pending),
                        Filter::undo_status(UndoStatus::Final),
                    ]),
                ]))
                .limit(1),
        )
        .await?;
    if let Some(first) = found.ids().first() {
        return Ok(Some(first.clone()));
    }
    // An empty page proves no match only when it is the first page and the
    // server allowed it a row (RFC 8620 s5.5 lets it lower `limit`, even to
    // zero). Anything else proves nothing, and every caller is about to
    // write on the strength of "not submitted", so it fails closed.
    if found.position() != 0
        || found.limit() == Some(0)
        || found.total().is_some_and(|total| total > 0)
    {
        return Err(crate::Error::MissingResponseField(
            "an EmailSubmission/query page that can prove no submission names the Email",
        ));
    }
    Ok(None)
}

/// A draft save preserves the user's From fields, including ambiguous ones.
/// Only one field naming a single usable author lends its domain to the
/// replacement's id. RFC 8621's Email.from projects only the last field.
fn mint_message_id(
    patch: &DraftPatch,
    stored_author: impl FnOnce() -> Option<bifrost_types::Address>,
) -> String {
    let stored;
    let author = match &patch.from {
        Some(from) => from.as_ref(),
        None => {
            stored = stored_author();
            stored.as_ref()
        }
    };
    bifrost_mime::generate_message_id(author.as_slice())
}

fn single_author(addresses: Vec<bifrost_types::Address>) -> Option<bifrost_types::Address> {
    let [author] = <[_; 1]>::try_from(addresses).ok()?;
    Some(author)
}

/// A write that did not land: the account moved past the state it was
/// guarded by (re-read and try again), or it failed.
enum Write {
    Moved(Box<crate::Error>),
    Failed(AccountError),
}

/// A replacement the server acknowledged.
struct Written {
    created: bifrost_types::Created<String>,
    /// The state the write produced; the destroy of the original is guarded
    /// by it.
    new_state: Option<ObjectState<Email>>,
    /// The server stored what was written. `false` keeps the original.
    verified: bool,
}

/// An unanswered save can leave a repaired Email with a different Message-ID.
/// An Outlook user expects to recover that copy without saving another. Write
/// the recovery keyword atomically with the Email and retain it so a later
/// exact lookup can find the copy without relying on the message headers.
fn write_failed(
    error: crate::Error,
    mail: &MailAccount,
    source: &EmailId,
    keyword: &Keyword,
) -> Write {
    let (error, application) = write_leg_error(error, OP);
    if application != Application::Uncertain {
        return Write::Failed(error);
    }
    Write::Failed(finish_partial(
        error,
        PartialCommitBuilder::new(PrimaryLeg::new(
            StepEffect::Created,
            StepTargets::at_least(vec![TargetRef::new(
                TargetRole::Source,
                message_scope(mail, source),
            )])
            .correlated(TargetCorrelation::JmapKeyword(keyword.as_str().to_string())),
            StepReplay::Blocking,
            Application::Uncertain,
        )),
    ))
}

const REPLACEMENT_KEYWORD_PREFIX: &str = "$bifrost-draft-save-";

struct ReplacementStamp {
    saved_at: jiff::Timestamp,
    keyword: Keyword,
}

impl ReplacementStamp {
    fn mint() -> Result<Self, AccountError> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|_| {
            crate::sync::error::internal_runtime_failure(OP, "draft-save entropy unavailable")
        })?;
        let token = u128::from_be_bytes(bytes);
        let keyword =
            Keyword::parse(format!("{REPLACEMENT_KEYWORD_PREFIX}{token:032x}")).map_err(|_| {
                crate::sync::error::internal_invariant(OP, "invalid draft-save keyword")
            })?;
        Ok(Self {
            saved_at: jiff::Timestamp::now(),
            keyword,
        })
    }

    fn keywords(&self, email: &Email) -> impl Iterator<Item = Keyword> {
        email
            .keywords()
            .into_iter()
            .filter_map(|keyword| Keyword::parse(keyword).ok())
            // A later replacement must not match an earlier save's lookup.
            .filter(|keyword| !keyword.as_str().starts_with(REPLACEMENT_KEYWORD_PREFIX))
            .chain(std::iter::once(self.keyword.clone()))
    }
}

fn stored_mailboxes(email: &Email) -> Vec<crate::mailbox::MailboxId> {
    email.mailbox_ids().into_iter().cloned().collect()
}

fn data_refusal(mail: &MailAccount, id: &EmailId, message: &'static str) -> Write {
    Write::Failed(refused(
        mail,
        id,
        UnsupportedReason::DataRepresentation,
        message,
    ))
}

struct Spliced {
    source_blob: BlobId,
    uploaded_blob: BlobId,
    message_id: String,
}

/// Header-only edit: the stored message with its top-level header block
/// rewritten, imported as a new Email. Every body octet is kept.
async fn write_spliced(
    mail: &MailAccount,
    id: &EmailId,
    blob: &BlobId,
    stored: &Stored,
    patch: &DraftPatch,
    spliced_blob: &mut Option<Spliced>,
    stamp: &ReplacementStamp,
) -> Result<Written, Write> {
    // The Email's octets are immutable. An Outlook user saving a header
    // edit should transfer them once even when the account state moves.
    let spliced = match spliced_blob.take() {
        Some(spliced) if &spliced.source_blob == blob => spliced,
        previous => {
            let message_id = previous.as_ref().map(|spliced| spliced.message_id.as_str());
            upload_spliced(mail, id, blob, patch, message_id).await?
        }
    };
    let spliced = spliced_blob.insert(spliced);

    let mut import =
        crate::email::import::EmailImportRequest::new().if_in_state(stored.state.clone());
    let create_id = {
        let entry = import.email(spliced.uploaded_blob.clone());
        entry.mailbox_ids(stored_mailboxes(&stored.email));
        entry.keywords(stamp.keywords(&stored.email));
        entry.received_at(stamp.saved_at);
        entry.create_id()
    };
    let mut response = match mail.call(import).await {
        Ok(response) => response,
        Err(error) if is_state_mismatch(&error) => return Err(Write::Moved(Box::new(error))),
        Err(error) => return Err(write_failed(error, mail, id, &stamp.keyword)),
    };
    mail.email_states
        .observe_set(state_cache::set_transition(
            response.old_state(),
            Some(response.new_state()),
        ))
        .await;
    let new_state = Some(response.new_state().clone());
    let email = response
        .created(&create_id)
        .map_err(|error| write_failed(error, mail, id, &stamp.keyword))?;
    // RFC 8621 section 4.8: a server that repaired the message reports a
    // different blob. That copy is not verified as the edit we wrote.
    let verified = email.blob_id() == Some(&spliced.uploaded_blob);
    Ok(Written {
        created: crate::sync::error::created_or_unidentified(
            email.id().map(EmailId::as_str),
            OP,
            "Email/import",
        ),
        new_state,
        verified,
    })
}

async fn upload_spliced(
    mail: &MailAccount,
    id: &EmailId,
    blob: &BlobId,
    patch: &DraftPatch,
    message_id: Option<&str>,
) -> Result<Spliced, Write> {
    let raw = mail
        .client()
        .download(&crate::blob::BlobRef::new(mail.id().clone(), blob.clone()))
        .await
        .map_err(|error| Write::Failed(to_acct_err(OP)(error)))?;
    let message_id = message_id.map_or_else(
        || {
            mint_message_id(patch, || {
                let headers =
                    bifrost_mime::HeaderMap::parse(bifrost_mime::split_header_block(&raw).header);
                if headers.get_all("From").count() != 1 {
                    return None;
                }
                single_author(headers.addresses_checked("From").ok()?)
            })
        },
        str::to_owned,
    );
    let date = bifrost_mime::format_rfc5322_date(jiff::Timestamp::now())
        .and_then(|date| draft_edit::written_header_fields(patch, &message_id, &date))
        .map_err(|error| Write::Failed(protocol_stamped(error)))?;
    let mut dropped = draft_edit::patched_header_names(patch);
    dropped.extend(["Date", "Message-ID"]);
    let spliced = draft_edit::splice_headers(&raw, &dropped, &date)
        .map_err(|message| data_refusal(mail, id, message))?;
    let upload = mail
        .upload(spliced, Some("message/rfc822"))
        .await
        .map_err(|error| Write::Failed(to_acct_err(OP)(error)))?;
    Ok(Spliced {
        source_blob: blob.clone(),
        uploaded_blob: upload.blob_id,
        message_id,
    })
}

/// Mime renderer errors carry no protocol; stamp ours at the boundary.
fn protocol_stamped(error: AccountError) -> AccountError {
    error
        .into_builder()
        .operation(OP)
        .protocol(bifrost_types::Protocol::Jmap)
        .try_build()
        .expect("valid JMAP draft header error")
}

/// Plan a body or attachment edit against the stored draft just read: the
/// stored header fields must be present, every removal must resolve, and
/// the stored side of the new body must be buildable. Pure; makes no request.
fn plan_rebuilt(
    mail: &MailAccount,
    stored: &Stored,
    patch: &DraftPatch,
    removals: &[draft_edit::Removal<'_>],
) -> Result<draft_edit::BodyPlan, AccountError> {
    let email = &stored.email;
    let id = email.id().cloned().unwrap_or_else(|| EmailId::new(""));
    let refuse = |message| refused(mail, &id, UnsupportedReason::DataRepresentation, message);
    let root = email
        .body_structure()
        .ok_or_else(|| refuse("the server did not return the stored draft's body"))?;
    if email.header_list().is_none() {
        return Err(refuse(
            "the server did not return the stored draft's header fields",
        ));
    }
    let removed = draft_edit::resolve_removals(root, removals).map_err(refuse)?;
    draft_edit::plan_body(
        root,
        BodyPlanRequest {
            text: patch.body_text.clone(),
            html: patch.body_html.clone(),
            replace_attachments: patch.attachments_inline.is_some(),
            added_cids: draft_edit::inline_content_ids(
                patch.attachments_inline.as_deref().unwrap_or_default(),
            ),
            removed,
        },
    )
    .map_err(refuse)
}

/// Body or attachment edit: a new Email built through `Email/set`, the
/// stored body tree edited by role and every untouched part carried by blob.
async fn write_rebuilt(
    mail: &MailAccount,
    stored: &Stored,
    patch: &DraftPatch,
    body: draft_edit::BodyEdit,
    message_id: &mut Option<String>,
    stamp: &ReplacementStamp,
) -> Result<Written, Write> {
    let email = &stored.email;
    let id = email.id().cloned().unwrap_or_else(|| EmailId::new(""));
    let headers = email.header_list().ok_or_else(|| {
        data_refusal(
            mail,
            &id,
            "the server did not return the stored draft's header fields",
        )
    })?;
    let patched = draft_edit::patched_header_names(patch);
    let mut create = crate::email::EmailCreate::new(None);
    create.mailbox_ids(stored_mailboxes(email));
    create.keywords(stamp.keywords(email));
    create.received_at(stamp.saved_at);
    let message_id = message_id.get_or_insert_with(|| {
        mint_message_id(patch, || {
            let mut from = headers
                .iter()
                .filter(|header| header.name().eq_ignore_ascii_case("From"));
            let field = from.next()?;
            if from.next().is_some() {
                return None;
            }
            single_author(bifrost_mime::parse_address_list_checked(field.value()).ok()?)
        })
    });
    create.message_id([message_id.clone()]);
    for (header, value) in draft_edit::carried_top_level_headers(headers, &patched) {
        create.header(header, value);
    }
    write_patched_properties(&mut create, patch);
    create.body_structure(body.structure);
    for (part, value) in body.values {
        create.body_value(part, value);
    }

    let mut set = EmailSet::new();
    let create_id = set.create_item(create);
    let mut set = Some(set);
    let mut response = match execute(mail, Guard::Exact(&stored.state), || {
        Ok(set.take().expect("a guarded replacement is sent once"))
    })
    .await
    {
        Ok(response) => response,
        Err(error) if is_state_mismatch(&error) => return Err(Write::Moved(Box::new(error))),
        Err(error) => return Err(write_failed(error, mail, &id, &stamp.keyword)),
    };
    let new_state = response.new_state().cloned();
    let created = response
        .created(&create_id)
        .map_err(|error| write_failed(error, mail, &id, &stamp.keyword))?;
    Ok(Written {
        created: crate::sync::error::created_or_unidentified(
            created.id().map(EmailId::as_str),
            OP,
            "Email/set",
        ),
        new_state,
        verified: true,
    })
}

/// The fields the patch sets, as structured properties. A clear or an empty
/// list writes nothing; the stored field was already left out of the carry.
fn write_patched_properties(create: &mut crate::email::EmailCreate, patch: &DraftPatch) {
    use super::body::address_to_jmap;
    if let Some(Some(from)) = &patch.from {
        create.from([address_to_jmap(from.clone())]);
    }
    if let Some(list) = patch.reply_to.as_ref().filter(|list| !list.is_empty()) {
        create.reply_to(list.iter().cloned().map(address_to_jmap));
    }
    if let Some(list) = patch.to.as_ref().filter(|list| !list.is_empty()) {
        create.to(list.iter().cloned().map(address_to_jmap));
    }
    if let Some(list) = patch.cc.as_ref().filter(|list| !list.is_empty()) {
        create.cc(list.iter().cloned().map(address_to_jmap));
    }
    if let Some(list) = patch.bcc.as_ref().filter(|list| !list.is_empty()) {
        create.bcc(list.iter().cloned().map(address_to_jmap));
    }
    if let Some(Some(subject)) = &patch.subject {
        create.subject(subject.clone());
    }
    if let Some(Some(id)) = &patch.in_reply_to
        && let Some(id) = draft_edit::bare_message_id(id)
    {
        create.in_reply_to([id]);
    }
    // Entries were checked at entry, so none reduces to nothing here.
    if let Some(references) = patch.references.as_ref().filter(|list| !list.is_empty()) {
        create.references(
            references
                .iter()
                .map(|entry| bifrost_types::message_id::reference_id(entry).to_string()),
        );
    }
}

/// Settle the original once the replacement exists.
async fn retire(mail: &MailAccount, source: &EmailId, written: Written) -> DraftUpdated {
    let draft = written
        .created
        .clone()
        .map(|id| DraftHandle(mail.public_id(&id)));
    let keep = |error| DraftUpdated::replaced(draft.clone(), OriginalDraft::Retained { error });
    let Some(replacement) = written.created.id() else {
        return keep(None);
    };
    if replacement == source.as_str() {
        // The original's id is never handed back as the replacement: the
        // consumer would adopt a handle naming the unedited version.
        let error = crate::sync::error::contract_violation(
            OP,
            Some(message_scope(mail, source)),
            "the replacement draft was answered with the original's id",
        );
        return DraftUpdated::replaced(
            bifrost_types::Created::unidentified_because(
                bifrost_types::DiagnosticText::support_only(
                    "JMAP answered the replacement draft with the original's id",
                ),
                Some(error.clone()),
            ),
            OriginalDraft::Retained { error: Some(error) },
        );
    }
    if !written.verified {
        // The server stored a repaired copy: reachable, but not proved to
        // hold every part of the patch, so the original stays.
        return keep(None);
    }
    let Some(state) = written.new_state.as_ref() else {
        return keep(None);
    };
    let target = source.clone();
    let destroyed = execute(mail, Guard::Exact(state), || {
        Ok(EmailSet::new().destroy([target.clone()]))
    })
    .await;
    let original = match destroyed {
        Ok(mut response) => match response.destroyed(source) {
            Ok(()) => OriginalDraft::Replaced,
            Err(crate::Error::Set(error))
                if matches!(error.error_type(), crate::core::set::SetErrorType::NotFound) =>
            {
                OriginalDraft::Replaced
            }
            Err(error) => removal_failed(error),
        },
        // Something else changed the account after the replacement was
        // written. Never destroy on a re-read: only report what survives.
        Err(error) if is_state_mismatch(&error) => survival(mail, source).await,
        Err(error) => removal_failed(error),
    };
    DraftUpdated::replaced(draft, original)
}

fn removal_failed(error: crate::Error) -> OriginalDraft {
    let (error, application) = write_leg_error(error, OP);
    if application == Application::Uncertain {
        OriginalDraft::Unconfirmed { error }
    } else {
        OriginalDraft::Retained { error: Some(error) }
    }
}

async fn survival(mail: &MailAccount, source: &EmailId) -> OriginalDraft {
    let read = mail
        .call(
            EmailGet::new()
                .ids([source.clone()])
                .properties([Property::Id]),
        )
        .await
        .map_err(to_acct_err(OP));
    let response = match read {
        Ok(response) => response,
        Err(error) => return OriginalDraft::Retained { error: Some(error) },
    };
    // Both answer lanes are read together: a row and a notFound for the same
    // id is a contradiction, not a removal.
    let not_found = response.not_found().contains(source);
    let answer_context = response.answer_context;
    match crate::sync::single_get::require_one(
        response.into_list(),
        |email| email.id() == Some(source),
        not_found,
        answer_context,
        source.as_str(),
        OP,
        message_scope(mail, source),
    ) {
        Ok(_) => OriginalDraft::Retained { error: None },
        Err(error) if matches!(error.kind(), bifrost_types::AccountErrorKind::NotFound(_)) => {
            OriginalDraft::Replaced
        }
        Err(error) => OriginalDraft::Retained { error: Some(error) },
    }
}

#[cfg(test)]
#[path = "draft_update_tests.rs"]
mod tests;
