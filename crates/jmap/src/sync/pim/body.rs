//! Compose body construction and account-scoped attachment handles.

use super::{MailAccount, to_acct_err};
use crate::core::SetCreate;
use crate::email::{
    DRAFT_KEYWORD, EmailAddress as JmapEmailAddress, EmailBodyPart, EmailBodyValue,
};
use crate::mailbox::MailboxId;
use crate::sync::error::invalid_attachment_handle;
use bifrost_types::{AccountError, AccountOperation};
use std::collections::HashMap;

const ATTACHMENT_HANDLE_PREFIX: &str = "jmap:";

pub(super) async fn build_email_create_from_send(
    mail: &MailAccount,
    request: bifrost_types::SendRequest,
    mailbox: MailboxId,
) -> Result<crate::email::EmailCreate, AccountError> {
    // RFC 8098 read receipt: targets the resolved sender. JMAP carries
    // arbitrary headers as structured Email properties, so this becomes a
    // `Disposition-Notification-To` address header on the create. Captured
    // before `request` is consumed field-by-field below.
    let read_receipt_to = request
        .request_read_receipt
        .then(|| request.from.clone())
        .flatten();
    // The caller's origination date becomes `Email.sentAt`, which the
    // server writes as the `Date` header (RFC 8621 section 4.1.3). Resolved
    // before the body build uploads attachments, so an out-of-range instant
    // leaves nothing behind. `None` leaves `sentAt` to the server, which
    // stamps the creation time, as before.
    let sent_at = request
        .origination_date
        .is_some()
        .then(|| request.resolve_origination_date(bifrost_types::Protocol::Jmap))
        .transpose()?;
    let mut patch = bifrost_types::DraftPatch::default();
    patch.identity = request.identity;
    patch.from = Some(request.from);
    patch.to = Some(request.to);
    patch.cc = Some(request.cc);
    patch.bcc = Some(request.bcc);
    patch.reply_to = Some(request.reply_to);
    patch.subject = Some(request.subject);
    patch.body_text = Some(request.body_text);
    patch.body_html = Some(request.body_html);
    patch.attachments_inline = Some(request.attachments_inline);
    patch.attachments_uploaded = Some(request.attachments_uploaded);
    patch.in_reply_to = Some(request.in_reply_to);
    patch.references = Some(request.references);
    let mut create =
        build_email_create_from_draft(mail, patch, mailbox, AccountOperation::Send).await?;
    if let Some(sent_at) = sent_at {
        create.sent_at(sent_at);
    }
    if let Some(addr) = read_receipt_to {
        create.header(
            crate::email::Header {
                name: "Disposition-Notification-To".to_string(),
                form: crate::email::HeaderForm::Addresses,
                all: false,
            },
            crate::email::HeaderValue::AsAddresses(vec![address_to_jmap(addr)]),
        );
    }
    Ok(create)
}

pub(super) async fn build_email_create_from_draft(
    mail: &MailAccount,
    patch: bifrost_types::DraftPatch,
    mailbox: MailboxId,
    op: AccountOperation,
) -> Result<crate::email::EmailCreate, AccountError> {
    bifrost_types::message_id::validate_references(
        patch.references.as_deref().unwrap_or_default(),
        bifrost_types::Protocol::Jmap,
        op,
    )?;
    let mut create = crate::email::EmailCreate::new(None);
    let body_patch = patch.clone();
    create.mailbox_ids([mailbox]);
    create.keywords([
        crate::email::keyword::Keyword::parse(DRAFT_KEYWORD).expect("valid standard keyword")
    ]);
    if let Some(from) = patch.from.flatten() {
        create.from([address_to_jmap(from)]);
    }
    if let Some(to) = patch.to {
        create.to(to.into_iter().map(address_to_jmap));
    }
    if let Some(cc) = patch.cc {
        create.cc(cc.into_iter().map(address_to_jmap));
    }
    if let Some(bcc) = patch.bcc {
        create.bcc(bcc.into_iter().map(address_to_jmap));
    }
    if let Some(reply_to) = patch.reply_to {
        create.reply_to(reply_to.into_iter().map(address_to_jmap));
    }
    if let Some(Some(subject)) = patch.subject {
        create.subject(subject);
    }
    if let Some(Some(in_reply_to)) = patch.in_reply_to {
        create.in_reply_to([in_reply_to]);
    }
    if let Some(references) = patch.references {
        // JMAP carries bare ids; the server renders the array into one
        // whitespace-separated header, hence the entry rule above.
        create.references(
            references
                .iter()
                .map(|entry| bifrost_types::message_id::reference_id(entry).to_string()),
        );
    }
    apply_body_to_create(mail, &mut create, body_patch, op).await?;
    Ok(create)
}

async fn apply_body_to_create(
    mail: &MailAccount,
    create: &mut crate::email::EmailCreate,
    patch: bifrost_types::DraftPatch,
    op: AccountOperation,
) -> Result<(), AccountError> {
    let body = build_body(
        mail,
        patch.body_text.flatten(),
        patch.body_html.flatten(),
        patch.attachments_inline.unwrap_or_default(),
        patch.attachments_uploaded.unwrap_or_default(),
        op,
    )
    .await?;
    // RFC 8621 section 4.6: a create that gives bodyStructure must not also
    // give textBody, htmlBody or attachments.
    create.body_structure(body.body_structure);
    for (id, value) in body.body_values {
        create.body_value(id, value);
    }
    Ok(())
}

pub(super) struct BuiltBody {
    pub(super) body_structure: EmailBodyPart,
    pub(super) body_values: HashMap<String, EmailBodyValue>,
}

/// A new text leaf whose content travels in `bodyValues` under `part_id`.
pub(super) fn text_leaf(
    part_id: &str,
    content_type: &str,
    text: String,
    body_values: &mut HashMap<String, EmailBodyValue>,
) -> EmailBodyPart {
    body_values.insert(part_id.to_string(), EmailBodyValue::from(text));
    EmailBodyPart::new()
        .with_part_id(part_id)
        .with_content_type(content_type)
}

pub(super) async fn build_body(
    mail: &MailAccount,
    text: Option<String>,
    html: Option<String>,
    inline: Vec<bifrost_types::AttachmentInline>,
    uploaded: Vec<bifrost_types::AttachmentHandle>,
    op: AccountOperation,
) -> Result<BuiltBody, AccountError> {
    let mut body_values = HashMap::new();
    let mut body_parts = Vec::new();

    if let Some(text) = text {
        body_parts.push(text_leaf("text", "text/plain", text, &mut body_values));
    }
    if let Some(html) = html {
        body_parts.push(text_leaf("html", "text/html", html, &mut body_values));
    }
    if body_parts.is_empty() {
        body_parts.push(text_leaf(
            "text",
            "text/plain",
            String::new(),
            &mut body_values,
        ));
    }
    let attachments = attachment_parts(mail, inline, uploaded, op).await?;

    let content = if body_parts.len() == 1 {
        body_parts.remove(0)
    } else {
        body_parts.into_iter().fold(
            EmailBodyPart::new().with_content_type("multipart/alternative"),
            EmailBodyPart::with_sub_part,
        )
    };
    let body_structure = if attachments.is_empty() {
        content
    } else {
        attachments.into_iter().fold(
            EmailBodyPart::new()
                .with_content_type("multipart/mixed")
                .with_sub_part(content),
            EmailBodyPart::with_sub_part,
        )
    };

    Ok(BuiltBody {
        body_structure,
        body_values,
    })
}

/// The attachment leaves for caller-supplied attachments: inline bytes are
/// uploaded, uploaded handles are copied into `mail`'s account when they
/// belong to another.
pub(super) async fn attachment_parts(
    mail: &MailAccount,
    inline: Vec<bifrost_types::AttachmentInline>,
    uploaded: Vec<bifrost_types::AttachmentHandle>,
    op: AccountOperation,
) -> Result<Vec<EmailBodyPart>, AccountError> {
    let mut attachments = Vec::new();
    for attachment in inline {
        let blob = mail
            .upload(attachment.data.to_vec(), Some(&attachment.mime))
            .await
            .map_err(to_acct_err(op))?;
        let mut part = EmailBodyPart::new()
            .with_blob_id(blob.blob_id)
            .with_name(attachment.filename)
            .with_content_type(attachment.mime);
        // Carry the Content-ID so a `cid:` reference in the HTML body
        // resolves to this part. JMAP's `cid` property is the bare token
        // (no angle brackets); strip any the caller supplied.
        // The draft edit plans takeovers from the same normalizer.
        if let Some(cid) = attachment
            .content_id
            .as_deref()
            .map(super::draft_edit::bare_cid)
            && !cid.is_empty()
        {
            part = part.with_content_id(cid);
        } else {
            // Explicit, so a later draft edit reads the part as an attachment
            // whatever its media type.
            part = part.with_disposition("attachment");
        }
        attachments.push(part);
    }
    for handle in uploaded {
        let Some((source_account, blob_id, mime)) = decode_attachment_handle(&handle.0) else {
            return Err(invalid_attachment_handle(op));
        };
        let blob_id = copy_attachment_blob(mail, &source_account, blob_id, op).await?;
        let mut part = EmailBodyPart::new()
            .with_blob_id(blob_id)
            .with_disposition("attachment");
        if let Some(mime) = mime {
            part = part.with_content_type(mime);
        }
        attachments.push(part);
    }
    Ok(attachments)
}

pub(super) fn encode_attachment_handle(
    account_id: &str,
    blob_id: &str,
    mime: Option<&str>,
) -> String {
    format!(
        "{ATTACHMENT_HANDLE_PREFIX}v2\n{}",
        serde_json::to_string(&(account_id, blob_id, mime))
            .expect("attachment handle fields serialize")
    )
}

pub(super) fn decode_attachment_handle(handle: &str) -> Option<(String, String, Option<String>)> {
    let payload = handle
        .strip_prefix(ATTACHMENT_HANDLE_PREFIX)?
        .strip_prefix("v2\n")?;
    let (account, blob, mime): (String, String, Option<String>) =
        serde_json::from_str(payload).ok()?;
    if account.is_empty() || blob.is_empty() {
        return None;
    }
    Some((account, blob, mime))
}

async fn copy_attachment_blob(
    mail: &MailAccount,
    source_account: &str,
    blob_id: String,
    op: AccountOperation,
) -> Result<crate::core::id::BlobId, AccountError> {
    let blob_id = crate::core::id::BlobId::new(blob_id);
    // A handle whose source account this session no longer holds (a share
    // revoked since the upload, a primary that changed) has no usable route,
    // and is answered locally like every other such id rather than sent to
    // the wire. Checked before the same-account fast path, so the rule does
    // not depend on which account the draft lands in. The live session is
    // the authority, not the open-time registry: uploads also land in the
    // Submission family account, which need not be a registry Mail slot.
    if mail.client().session().account(source_account).is_none() {
        return Err(crate::sync::error::no_route_unscoped(
            op,
            bifrost_types::ResourceKind::Account,
            source_account,
        ));
    }
    if source_account == mail.id_str() {
        return Ok(blob_id);
    }

    let mut response = mail
        .core()
        .call(crate::blob::copy::CopyBlobRequest::new(source_account).blob_id(blob_id.clone()))
        .await
        .map_err(to_acct_err(op))?;
    if response.from_account_id().as_str() != source_account
        || response.account_id().as_str() != mail.id_str()
    {
        // A readable answer for different accounts cannot establish this copy.
        // This is a broken response contract, not a blob-format parse failure.
        return Err(crate::sync::error::contract_violation(
            op,
            None,
            "Blob/copy response named accounts other than the requested source and destination",
        ));
    }
    response.copied(&blob_id).map_err(to_acct_err(op))
}

pub(super) fn address_to_jmap(address: bifrost_types::Address) -> JmapEmailAddress {
    let mut out = JmapEmailAddress::new(address.address);
    if let Some(name) = address.name {
        out = out.with_name(name);
    }
    out
}

pub(super) fn address_from_jmap(address: &JmapEmailAddress) -> bifrost_types::Address {
    bifrost_types::Address {
        name: address.name().map(str::to_string),
        address: address.email().to_string(),
    }
}
