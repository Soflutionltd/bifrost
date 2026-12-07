//! Message and thread hydration and shared message projection.

use super::body::address_from_jmap;
use super::{to_acct_err, unix_to_system_time};
use crate::email::{
    BodyProperty, Email, EmailBodyPart, EmailGet, EmailId, Property as EmailProperty,
};
use crate::thread::{ThreadGet, ThreadId as JmapThreadId};
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, AttachmentSource, BlobCapabilities,
    BlobEncoding, BlobHandle, BlobId, HydrationProjection, Importance, MailboxId, MembershipScope,
    Message, MessageAttachment, ObjectId, ThreadHydration, ThreadId,
};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) fn thread_hydrate(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    thread: ThreadId,
) -> AccountFuture<Result<ThreadHydration, AccountError>> {
    Box::pin(async move {
        let Some(mail) = foreign_mail.object(&thread.0).cloned() else {
            return Err(crate::sync::error::no_route(
                AccountOperation::HydrateThread,
                bifrost_types::ResourceKind::Thread,
                &thread.0,
                bifrost_types::ErrorScope::Thread { id: thread.clone() },
            ));
        };
        let jmap_thread_id = JmapThreadId::new(mail.wire(&thread.0).to_owned());
        let thread_response = mail
            .call(ThreadGet::new().ids([jmap_thread_id.clone()]).properties([
                crate::thread::Property::Id,
                crate::thread::Property::EmailIds,
            ]))
            .await
            .map_err(to_acct_err(AccountOperation::HydrateThread))?;
        let scope = bifrost_types::ErrorScope::Thread {
            id: (thread.0.clone()).into(),
        };
        let answer_error = || {
            crate::sync::error::scoped_answer_error(AccountOperation::HydrateThread, scope.clone())
        };
        // Correlate the row to the requested thread: an unrelated row would
        // show another conversation under this one's id.
        let thread_object = thread_response
            .answer(&jmap_thread_id, |row| row.id() == &jmap_thread_id)
            .into_result(&thread.0, thread_response.answer_context)
            .map_err(answer_error())?;
        // A thread listing one member twice is still one message.
        let mut seen = std::collections::HashSet::new();
        let order = thread_object
            .email_ids()
            .ok_or_else(|| {
                to_acct_err(AccountOperation::HydrateThread)(crate::Error::MissingResponseField(
                    "Thread/get.emailIds",
                ))
            })?
            .iter()
            .filter(|id| seen.insert((*id).clone()))
            .cloned()
            .collect::<Vec<_>>();
        if order.is_empty() {
            return Ok(ThreadHydration {
                id: thread,
                messages: Vec::new(),
            });
        }
        let response = mail
            .call(
                EmailGet::new()
                    .ids(order.clone())
                    .properties(message_properties(HydrationProjection::Full))
                    .fetch_text_body_values(true)
                    .fetch_html_body_values(true)
                    .body_properties(body_properties()),
            )
            .await
            .map_err(to_acct_err(AccountOperation::HydrateThread))?;
        let answer_context = response.answer_context;
        let not_found = response
            .not_found()
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        // Index the rows by id, noting an id carried by more than one row
        // (the requested order is already deduplicated, so each row moves
        // out once and no body is cloned).
        let mut by_id = HashMap::new();
        for email in response.into_list() {
            if let Some(id) = email.id().cloned() {
                by_id
                    .entry(id)
                    .and_modify(|(_, repeated)| *repeated = true)
                    .or_insert((email, false));
            }
        }
        let mut messages = Vec::new();
        for id in order {
            let (email, repeated) = by_id
                .remove(&id)
                .map_or((None, false), |(email, repeated)| (Some(email), repeated));
            // A member declared gone was deleted between the two reads and
            // is simply no longer in the conversation. A member the server
            // left unanswered, or answered with two rows, has no per-member
            // failure lane in a `ThreadHydration`: fail the whole read
            // (retryable) rather than show the conversation with a message
            // silently missing.
            let email = match crate::core::answer::IdAnswer::from_observed(
                email,
                repeated,
                None,
                not_found.contains(&id),
            ) {
                crate::core::answer::IdAnswer::NotFound(_) => continue,
                answer => answer
                    .into_result(id.as_str(), answer_context)
                    .map_err(answer_error())?,
            };
            let mut message = email_to_message(email, HydrationProjection::Full);
            // The member ids came off the wire in the owning account's own
            // namespace. Handed back unqualified they would route no
            // follow-on request (blob download, container join, a
            // per-message mutation), so qualify them into the same
            // namespace inventory and `message_hydrate` mint.
            qualify_message_ids(
                &mut message.id,
                message.thread_id.as_mut(),
                &mut message.memberships,
                &mut message.attachments,
                &mail,
            );
            messages.push(message);
        }
        // The hydration's own id is the id the CALLER submitted, verbatim,
        // so a round-trip through this door is byte-stable.
        Ok(ThreadHydration {
            id: thread,
            messages,
        })
    })
}

/// Qualify a `Message`'s ids with the account that returned it.
///
/// `email_to_message` reads the native ids off the wire, but every id a
/// consumer hands back to this crate (`open_blob`, `get_stream`, a container
/// join against `containers_list`) has to be self-routing. Without this the
/// hydrated message's own id, its container ids, and its attachment blob ids
/// name no account, so no follow-up request can be routed and the container
/// ids join nothing.
///
/// The `thread_id` is qualified for the same reason, and it is the
/// sharpest one: the consumer hands it back as `thread_hydrate(thread)`
/// and as `MutationTarget::Thread`, each of which expands it through an
/// accountId-scoped `Thread/get`. A thread id that does not name its
/// account could, on an id collision, land a write on an unrelated
/// thread's messages.
///
/// Pure over the message fields so the qualification is unit-pinnable
/// without constructing a whole `Message`.
pub(super) fn qualify_message_ids(
    id: &mut ObjectId,
    thread_id: Option<&mut ThreadId>,
    memberships: &mut Vec<MembershipScope>,
    attachments: &mut [MessageAttachment],
    mail: &super::MailAccount,
) {
    let account = mail.id_str();
    id.0 = crate::sync::foreign::encode_object(account, &id.0);
    if let Some(thread) = thread_id {
        thread.0 = crate::sync::foreign::encode_object(account, &thread.0);
    }
    // Use inventory's qualifier so typed reads retain the same folder
    // namespace and owner annotation as bulk metadata reads.
    crate::sync::inventory::qualify_memberships(memberships, account, mail.is_shared());
    for attachment in attachments {
        if let AttachmentSource::Blob(blob) = &mut attachment.source {
            blob.id = BlobId(crate::sync::foreign::encode_object(account, &blob.id.0));
        }
    }
}

pub(crate) fn message_hydrate(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    message: ObjectId,
    projection: HydrationProjection,
) -> AccountFuture<Result<Message, AccountError>> {
    Box::pin(async move {
        // `Email/get` is accountId-scoped. A foreign-qualified id therefore
        // has to run against its OWNING account's handle: on the primary
        // handle it either 404s (reporting the encoded id verbatim, which is
        // how this surfaced downstream) or resolves an unrelated primary
        // object that happens to share the native id. `get_stream` already
        // routed per id; this one-id door did not, and it is the door the
        // engine's `message_hydrate` passthrough funnels into.
        let Some(mail) = foreign_mail.object(&message.0).cloned() else {
            return Err(crate::sync::error::no_route(
                AccountOperation::HydrateMessage,
                bifrost_types::ResourceKind::Message,
                &message.0,
                bifrost_types::ErrorScope::Message {
                    id: message.clone(),
                },
            ));
        };
        let wire_id = EmailId::new(mail.wire(&message.0).to_owned());
        let mut get = EmailGet::new()
            .ids([wire_id.clone()])
            .properties(message_properties(projection));
        if matches!(
            projection,
            HydrationProjection::Preview(_)
                | HydrationProjection::Full
                | HydrationProjection::FullWithBlobs
        ) {
            get = get
                .fetch_text_body_values(true)
                .fetch_html_body_values(true)
                .body_properties(body_properties());
        }
        if let HydrationProjection::Preview(max) = projection {
            get = get.max_body_value_bytes(max);
        }
        let response = mail
            .call(get)
            .await
            .map_err(to_acct_err(AccountOperation::HydrateMessage))?;
        // Correlate the row to the requested id: an unrelated row would be
        // shown as this message.
        let matches = |email: &Email| email.id() == Some(&wire_id);
        response
            .answer(&wire_id, matches)
            .into_result(&message.0, response.answer_context)
            .map_err(crate::sync::error::scoped_answer_error(
                AccountOperation::HydrateMessage,
                bifrost_types::ErrorScope::Message {
                    id: (message.0.clone()).into(),
                },
            ))?;
        // Exactly one row matches, established just above.
        let Some(email) = response.into_list().into_iter().find(matches) else {
            return Err(crate::sync::error::internal_invariant(
                AccountOperation::HydrateMessage,
                "the correlated Email/get row vanished",
            ));
        };
        let mut hydrated = email_to_message(email, projection);
        qualify_message_ids(
            &mut hydrated.id,
            hydrated.thread_id.as_mut(),
            &mut hydrated.memberships,
            &mut hydrated.attachments,
            &mail,
        );
        Ok(hydrated)
    })
}

fn message_properties(projection: HydrationProjection) -> Vec<EmailProperty> {
    let mut properties = vec![
        EmailProperty::Id,
        EmailProperty::ThreadId,
        EmailProperty::MailboxIds,
        EmailProperty::Keywords,
        EmailProperty::From,
        EmailProperty::To,
        EmailProperty::Cc,
        EmailProperty::Bcc,
        EmailProperty::ReplyTo,
        EmailProperty::Subject,
        EmailProperty::SentAt,
        EmailProperty::ReceivedAt,
        EmailProperty::Size,
        EmailProperty::InReplyTo,
        EmailProperty::References,
        EmailProperty::BlobId,
    ];
    if matches!(
        projection,
        HydrationProjection::Preview(_)
            | HydrationProjection::Full
            | HydrationProjection::FullWithBlobs
    ) {
        properties.extend([
            EmailProperty::Preview,
            EmailProperty::TextBody,
            EmailProperty::HtmlBody,
            EmailProperty::BodyValues,
            EmailProperty::Attachments,
        ]);
    }
    properties
}

pub(super) fn body_properties() -> Vec<BodyProperty> {
    vec![
        BodyProperty::PartId,
        BodyProperty::BlobId,
        BodyProperty::Size,
        BodyProperty::Name,
        BodyProperty::Type,
        BodyProperty::Cid,
        BodyProperty::Disposition,
    ]
}

fn email_to_message(email: Email, projection: HydrationProjection) -> Message {
    let id = ObjectId(email.id().map(ToString::to_string).unwrap_or_default());
    let thread_id = email.thread_id().map(|id| ThreadId(id.to_string()));
    let memberships = email
        .mailbox_ids()
        .into_iter()
        .map(|id| MembershipScope::Mailbox(MailboxId(id.to_string())))
        .collect();
    // Bifrost's reserved markers are not user flags.
    let flags = crate::sync::mail_set::public_keywords(&email)
        .into_iter()
        .map(str::to_string)
        .collect::<bifrost_types::FlagSet>();
    let body_text = if matches!(
        projection,
        HydrationProjection::Preview(_)
            | HydrationProjection::Full
            | HydrationProjection::FullWithBlobs
    ) {
        collect_body_values(email.text_body(), &email)
            .or_else(|| email.preview().map(str::to_string))
    } else {
        None
    };
    let body_html = if matches!(
        projection,
        HydrationProjection::Full | HydrationProjection::FullWithBlobs
    ) {
        collect_body_values(email.html_body(), &email)
    } else {
        None
    };

    Message {
        id,
        thread_id,
        from: email
            .from()
            .unwrap_or_default()
            .iter()
            .map(address_from_jmap)
            .collect(),
        to: email
            .to()
            .unwrap_or_default()
            .iter()
            .map(address_from_jmap)
            .collect(),
        cc: email
            .cc()
            .unwrap_or_default()
            .iter()
            .map(address_from_jmap)
            .collect(),
        bcc: email
            .bcc()
            .unwrap_or_default()
            .iter()
            .map(address_from_jmap)
            .collect(),
        reply_to: email
            .reply_to()
            .unwrap_or_default()
            .iter()
            .map(address_from_jmap)
            .collect(),
        subject: email.subject().map(str::to_string),
        date: email
            .sent_at()
            .or_else(|| email.received_at())
            .and_then(unix_to_system_time),
        memberships,
        importance: if flags.contains("$important") {
            Importance::High
        } else {
            Importance::Normal
        },
        flags,
        body_text,
        body_html,
        attachments: email
            .attachments()
            .unwrap_or_default()
            .iter()
            .filter_map(attachment_from_part)
            .collect(),
        size_bytes: email.size(),
        in_reply_to: email.in_reply_to().and_then(|ids| ids.first().cloned()),
        references: email.references().map(<[_]>::to_vec).unwrap_or_default(),
        incomplete: false,
    }
}

fn collect_body_values(parts: Option<&[EmailBodyPart]>, email: &Email) -> Option<String> {
    let mut values = Vec::new();
    for part in parts.unwrap_or_default() {
        if let Some(part_id) = part.part_id()
            && let Some(value) = email.body_value(part_id)
        {
            values.push(value.value().to_string());
        }
    }
    if values.is_empty() {
        None
    } else {
        Some(values.join("\n"))
    }
}

pub(super) fn attachment_from_part(part: &EmailBodyPart) -> Option<MessageAttachment> {
    let id = part.blob_id()?.to_string();
    let size = part.size();
    let content_type = part.content_type().map(ToString::to_string);
    Some(MessageAttachment {
        filename: part.name().map(str::to_string),
        content_type: content_type.clone(),
        content_id: part.content_id().map(str::to_string),
        inline: part.content_disposition() == Some("inline"),
        size,
        source: AttachmentSource::Blob(BlobHandle {
            id: BlobId(id),
            size,
            content_type,
            digest: None,
            capabilities: BlobCapabilities {
                supports_range: false,
                supports_parallel: false,
                digest_available_pre_download: false,
                encoding: BlobEncoding::Raw8Bit,
            },
        }),
        truncated: false,
    })
}
