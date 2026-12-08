//! Typed hydration: the message read doors and the projections from
//! Graph JSON and EWS items onto `Message`.

use crate::account::GraphAccount;
use crate::account::blob::blob_handle_from_graph_attachment;
use crate::account::graph_error::GraphErrorContext;
use bifrost_types::FlagSet;
use bifrost_types::{
    AccountError, AccountOperation, Address, AttachmentSource, ErrorScope, FolderId,
    HydrationProjection, Importance, MembershipScope, Message, MessageAttachment, ObjectId,
    ThreadId,
};
use serde_json::Value;
use std::time::SystemTime;

use super::common::*;
use super::messages::*;

pub(crate) async fn message_hydrate(
    account: GraphAccount,
    message: ObjectId,
    projection: HydrationProjection,
) -> Result<Message, AccountError> {
    // The single-id hydration door has to make the SAME transport decision
    // the batch door (`get.rs::partition_ews_ids`) makes: a public-folder id
    // wraps a raw EWS `ItemId`, and no Graph REST route can address one.
    // Sending it down `/me/messages/{native}` 404s naming the bare item id,
    // which is precisely what a consumer reaching hydration through the
    // engine's passthrough saw.
    if let Some(folder) = ews_read_folder(&message) {
        return public_message_hydrate(&account, &message, &folder, projection).await;
    }
    let value = fetch_message_value(
        &account,
        &message,
        hydrate_select(includes_attachment_metadata(projection)),
    )
    .await?;
    let owner = crate::account::foreign::parse_message_id(&message)
        .owner()
        .map(str::to_string);
    let mut hydrated = message_from_value(&value, projection, owner.as_deref())?;
    apply_draft_threading(&account, &value, &mut hydrated).await?;
    Ok(hydrated)
}

/// The public folder a read of `id` must route through EWS `GetItem`, or
/// `None` when the id reads over Graph REST (primary or shared-mailbox).
///
/// The transport decision lives in the id itself: `PUBLIC_SEP` is the
/// discriminator, and the folder it carries is the `routing_map` key holding
/// the item's `X-AnchorMailbox` / `X-PublicFolderMailbox` pair. Extracted so
/// every door (batch hydrate, single hydrate, blob read) decides identically
/// and the decision is unit-pinnable without a live server.
pub(crate) fn ews_read_folder(id: &ObjectId) -> Option<FolderId> {
    crate::account::foreign::parse_message_id(id)
        .public_folder()
        .map(|folder| FolderId(folder.to_string()))
}

/// Hydrate one public-folder item over EWS `GetItem`, routed by its folder's
/// `routing_map` headers - the single-id peer of `get.rs::fetch_ews_outcomes`.
pub(super) async fn public_message_hydrate(
    account: &GraphAccount,
    id: &ObjectId,
    folder: &FolderId,
    projection: HydrationProjection,
) -> Result<Message, AccountError> {
    // The routing map starts empty on every reopen and is filled by
    // public-folder discovery, which can skip a folder after a per-folder
    // failure, so a legitimately minted, persisted id can miss here. Refused
    // before any EWS request, and neither the caller's fault nor the
    // provider's: local state that no longer matches the id - until a
    // complete discovery pass has run without it, after which it is NotFound.
    let Some(routing) = account.public_folders.public_folder_routing(folder).await else {
        return Err(account.public_folders.missing_public_route_error(
            AccountOperation::HydrateMessage,
            id,
            folder,
        ));
    };
    let ews = crate::account::public_folder::ews_client(account).map_err(|error| {
        crate::account::graph_error::ews_error_to_account_error(
            error,
            GraphErrorContext::ews(AccountOperation::HydrateMessage).with_scope(
                ErrorScope::Message {
                    id: id.0.clone().into(),
                },
            ),
        )
    })?;
    let native = crate::account::foreign::parse_message_id(id)
        .native_id()
        .to_string();
    // Same class-conditional property shape the batch door uses, so both
    // doors ask a non-mail public-folder item for a set it accepts.
    let shape = account.public_folders.public_item_shape(id, folder).await;
    let item = ews
        .get_item(&native, shape, &routing.headers())
        .await
        .map_err(|error| {
            crate::account::graph_error::ews_error_to_account_error(
                error,
                GraphErrorContext::ews(AccountOperation::HydrateMessage).with_scope(
                    ErrorScope::Message {
                        id: id.0.clone().into(),
                    },
                ),
            )
        })?;
    if !item.is_mail() {
        return Err(crate::account::graph_error::unsupported_item_error(
            AccountOperation::HydrateMessage,
            ErrorScope::Message {
                id: id.0.clone().into(),
            },
        ));
    }
    Ok(message_from_ews_item(id.clone(), &item, folder, projection))
}

/// Project an EWS `GetItem` result into the user-facing `Message` shape.
///
/// EWS returns a parsed body, not MIME octets, so `body_html` carries the
/// HTML part and `body_text` the `BodyPreview` text. Attachments ride out as
/// metadata plus EWS blob handles (`GetAttachment` fetches the bytes), and
/// the containing public folder is the item's one membership. Pure over the
/// already-fetched item so the projection is unit-pinnable without a live EWS
/// server.
pub(super) fn message_from_ews_item(
    id: ObjectId,
    item: &crate::ews::EwsItem,
    folder: &FolderId,
    projection: HydrationProjection,
) -> Message {
    let (body_text, body_html) = match projection {
        HydrationProjection::Headers => (None, None),
        HydrationProjection::Preview(limit) => (
            item.body_preview
                .as_ref()
                .map(|preview| preview.chars().take(limit).collect()),
            None,
        ),
        _ => (item.body_preview.clone(), item.body_html.clone()),
    };
    let attachments = if includes_attachment_metadata(projection) {
        item.attachments
            .iter()
            .map(|attachment| message_attachment_from_ews_attachment(&id, attachment))
            .collect()
    } else {
        Vec::new()
    };
    // The same token projection the bulk `FlagsOnly` door uses, lenient as
    // the REST typed projection is: an unknown read bit reads as unread.
    let flags = crate::account::get::ews_flag_tokens(item);
    Message {
        id,
        // EWS `GetItem` on the message shape returns no conversation id,
        // and a public item has no Graph conversation to join.
        thread_id: None,
        from: item
            .sender_email
            .iter()
            .map(|address| Address {
                name: item.sender_name.clone(),
                address: address.clone(),
            })
            .collect(),
        to: item.to_recipients.iter().map(ews_address).collect(),
        cc: item.cc_recipients.iter().map(ews_address).collect(),
        bcc: Vec::new(),
        reply_to: Vec::new(),
        subject: item.subject.clone(),
        date: item.received_at.as_deref().and_then(parse_graph_datetime),
        memberships: vec![MembershipScope::Folder(
            super::super::foreign::public_folder_id(&folder.0),
        )],
        flags,
        // No importance field is requested, so every public item is Normal.
        importance: Importance::Normal,
        body_text,
        body_html,
        attachments,
        draft_parts: Vec::new(),
        incomplete: false,
        size_bytes: None,
        in_reply_to: item.threading.in_reply_to.clone(),
        references: item.threading.references.clone(),
    }
}

pub(super) fn ews_address(recipient: &crate::ews::EwsRecipient) -> Address {
    Address {
        name: recipient.name.clone(),
        address: recipient.email.clone(),
    }
}

/// Some typed reads supply an expand clause as well as a select list.
pub(crate) fn select_query(select: &str) -> String {
    if select.contains("$expand") {
        select.to_string()
    } else {
        format!("$select={select}")
    }
}

pub(super) fn hydrate_select(include_attachments: bool) -> &'static str {
    if include_attachments {
        "$select=id,conversationId,subject,bodyPreview,body,uniqueBody,from,toRecipients,ccRecipients,bccRecipients,replyTo,receivedDateTime,sentDateTime,parentFolderId,isRead,importance,categories,flag,internetMessageHeaders,internetMessageId,hasAttachments,isDraft,changeKey&$expand=attachments"
    } else {
        "id,conversationId,subject,bodyPreview,body,uniqueBody,from,toRecipients,ccRecipients,bccRecipients,replyTo,receivedDateTime,sentDateTime,parentFolderId,isRead,importance,categories,flag,internetMessageHeaders,internetMessageId,hasAttachments,isDraft,changeKey"
    }
}

pub(super) fn includes_attachment_metadata(projection: HydrationProjection) -> bool {
    matches!(
        projection,
        HydrationProjection::Full | HydrationProjection::FullWithBlobs
    )
}

pub(super) fn message_from_value(
    value: &Value,
    projection: HydrationProjection,
    owner: Option<&str>,
) -> Result<Message, AccountError> {
    let id = object_id_from_value(
        value,
        AccountOperation::HydrateMessage,
        owner,
        acknowledged(),
    )?;
    let body = value.get("body");
    let (mut body_text, mut body_html) = match body {
        Some(body) => body_parts_from_graph_body(body),
        None => (None, None),
    };
    if matches!(projection, HydrationProjection::Headers) {
        body_text = None;
        body_html = None;
    }
    if let HydrationProjection::Preview(limit) = projection {
        body_text = value
            .get("bodyPreview")
            .and_then(Value::as_str)
            .map(|preview| preview.chars().take(limit).collect());
        body_html = None;
    }
    if matches!(
        projection,
        HydrationProjection::FullWithBlobs | HydrationProjection::Full
    ) {
        body_text = body_text.or_else(|| {
            value
                .get("bodyPreview")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    }
    let attachments = if includes_attachment_metadata(projection) {
        value
            .get("attachments")
            .and_then(Value::as_array)
            .map(|attachments| {
                attachments
                    .iter()
                    .filter_map(|attachment| {
                        message_attachment_from_graph_attachment(&id, attachment)
                    })
                    .collect()
            })
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Ok(Message {
        id,
        thread_id: value
            .get("conversationId")
            .and_then(Value::as_str)
            .map(|id| ThreadId(crate::account::foreign::qualify_with_owner(owner, id))),
        from: value
            .get("from")
            .and_then(address_from_recipient)
            .into_iter()
            .collect(),
        to: addresses_from_array(value.get("toRecipients")),
        cc: addresses_from_array(value.get("ccRecipients")),
        bcc: addresses_from_array(value.get("bccRecipients")),
        reply_to: addresses_from_array(value.get("replyTo")),
        subject: value
            .get("subject")
            .and_then(Value::as_str)
            .map(str::to_string),
        date: graph_message_date(value),
        // `parentFolderId` arrives bare from Graph even when the request
        // went to `/users/{owner}`, so it must be re-qualified here.
        // `containers_list` emits a shared mailbox's folders as
        // `encode_foreign(mailbox, folderId)`; a bare id could neither join
        // that list nor be told apart from a primary folder carrying the
        // same bytes.
        memberships: value
            .get("parentFolderId")
            .and_then(Value::as_str)
            .map(|id| {
                vec![MembershipScope::Folder(FolderId(
                    crate::account::foreign::qualify_with_owner(owner, id),
                ))]
            })
            .unwrap_or_default(),
        flags: flags_from_message(value),
        importance: importance_from_graph(value),
        body_text,
        body_html,
        attachments,
        draft_parts: Vec::new(),
        incomplete: false,
        size_bytes: value.get("size").and_then(Value::as_u64),
        in_reply_to: internet_header(value, "In-Reply-To"),
        references: internet_header(value, "References")
            .map(|header| header.split_whitespace().map(str::to_string).collect())
            .unwrap_or_default(),
    })
}

/// Map Graph's attachment descriptor onto the user-facing attachment shape.
///
/// Graph exposes attachment bytes through `open_blob`, so both full hydration
/// projections retain the handle instead of inlining potentially large files.
/// Metadata is carried separately because `BlobHandle` deliberately describes
/// only the byte-fetch capability, not a rendered attachment.
pub(super) fn message_attachment_from_graph_attachment(
    message_id: &ObjectId,
    attachment: &Value,
) -> Option<MessageAttachment> {
    let handle = blob_handle_from_graph_attachment(message_id, attachment)?;
    Some(MessageAttachment {
        filename: attachment
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string),
        content_type: attachment
            .get("contentType")
            .and_then(Value::as_str)
            .map(str::to_string),
        content_id: attachment
            .get("contentId")
            .and_then(Value::as_str)
            .map(str::to_string),
        inline: attachment
            .get("isInline")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        size: attachment.get("size").and_then(Value::as_u64),
        source: AttachmentSource::Blob(handle),
        truncated: false,
    })
}

/// Map an EWS public-folder attachment descriptor onto the shared attachment
/// shape. EWS exposes the same filename, media type, inline flag, and size as
/// Graph REST, but its `GetItem` descriptor has no Content-ID field.
pub(super) fn message_attachment_from_ews_attachment(
    message_id: &ObjectId,
    attachment: &crate::ews::EwsAttachment,
) -> MessageAttachment {
    MessageAttachment {
        filename: attachment.name.clone(),
        content_type: attachment.content_type.clone(),
        content_id: None,
        inline: attachment.is_inline,
        size: attachment.size,
        source: AttachmentSource::Blob(crate::account::blob::blob_handle_from_ews_attachment(
            message_id, attachment,
        )),
        truncated: false,
    }
}

/// Map Graph's single-valued `importance` wire field
/// (`low|normal|high`) onto the uniform `Importance` enum. Absent or
/// unrecognized -> `Normal`.
pub(super) fn importance_from_graph(value: &Value) -> Importance {
    match value.get("importance").and_then(Value::as_str) {
        Some(level) if level.eq_ignore_ascii_case("low") => Importance::Low,
        Some(level) if level.eq_ignore_ascii_case("high") => Importance::High,
        _ => Importance::Normal,
    }
}

pub(super) fn body_parts_from_graph_body(body: &Value) -> (Option<String>, Option<String>) {
    let content = body
        .get("content")
        .and_then(Value::as_str)
        .map(str::to_string);
    let content_type = body
        .get("contentType")
        .and_then(Value::as_str)
        .unwrap_or("text");
    if content_type.eq_ignore_ascii_case("html") {
        (None, content)
    } else {
        (content, None)
    }
}

pub(super) fn address_from_recipient(value: &Value) -> Option<Address> {
    let email = value.get("emailAddress")?;
    let address = email.get("address")?.as_str()?.to_string();
    let name = email
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    Some(Address { name, address })
}

pub(super) fn addresses_from_array(value: Option<&Value>) -> Vec<Address> {
    value
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(address_from_recipient).collect())
        .unwrap_or_default()
}

pub(super) fn graph_message_date(value: &Value) -> Option<SystemTime> {
    value
        .get("receivedDateTime")
        .and_then(Value::as_str)
        .or_else(|| value.get("sentDateTime").and_then(Value::as_str))
        .and_then(parse_graph_datetime)
}

pub(super) fn flags_from_message(value: &Value) -> FlagSet {
    let mut flags = FlagSet::new();
    if value
        .get("isRead")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        flags.insert(crate::account::flags::GraphFlag::Read.token());
    }
    if value
        .get("flag")
        .and_then(|flag| flag.get("flagStatus"))
        .and_then(Value::as_str)
        .is_some_and(|status| status.eq_ignore_ascii_case("flagged"))
    {
        flags.insert(crate::account::flags::GraphFlag::Flagged.token());
    }
    for category in categories_from_value(value) {
        flags.insert(crate::account::flags::GraphFlag::Category(&category).token());
    }
    flags
}

/// The MAPI tag of PidTagInReplyToId, the property draft writes carry
/// In-Reply-To in (`drafts.rs`, `IN_REPLY_TO_PROPERTY_ID`).
const IN_REPLY_TO_TAG: u32 = 0x1042;
/// The MAPI tag of PidTagInternetReferences (`REFERENCES_PROPERTY_ID`).
const REFERENCES_TAG: u32 = 0x1039;

/// Replace a DRAFT's threading with what its extended properties hold.
///
/// Draft writes carry In-Reply-To and References as the MAPI properties
/// `String 0x1042` / `String 0x1039`, and Exchange renders those into
/// headers only when the message is sent, so `internetMessageHeaders` on an
/// unsent draft shows none of it. Reading the headers alone made a draft
/// saved with threading reopen without it, and a consumer saving a full
/// patch built from that reopened draft sent a clear. An Outlook user
/// reopening a reply draft expects it still to be a reply, so for a draft
/// the properties are the source of truth: a confirmed-absent property
/// reads as no threading even if a header says otherwise (a DELETE-cleared
/// value must not come back), and a read that cannot confirm the state
/// fails the hydration rather than return a clear the caller could save.
///
/// Non-drafts keep the header projection: that is what was on the wire.
/// Each property is read by the documented by-id GET with a single-id
/// filtered `$expand`, one request per property, kept apart from ordinary
/// hydration so a server refusing the shape costs only draft reopens. The
/// two reads are not one snapshot; a concurrent edit between them can mix.
/// No etag is recorded from them, so they cannot freshen a validator for a
/// body this hydration read earlier.
pub(super) async fn apply_draft_threading(
    account: &GraphAccount,
    value: &Value,
    message: &mut Message,
) -> Result<(), AccountError> {
    if value.get("isDraft").and_then(Value::as_bool) != Some(true) {
        return Ok(());
    }
    let in_reply_to = fetch_threading_property(account, &message.id, IN_REPLY_TO_TAG).await?;
    let references = fetch_threading_property(account, &message.id, REFERENCES_TAG).await?;
    message.in_reply_to = in_reply_to;
    message.references = references
        .map(|value| value.split_whitespace().map(str::to_string).collect())
        .unwrap_or_default();
    Ok(())
}

async fn fetch_threading_property(
    account: &GraphAccount,
    id: &ObjectId,
    tag: u32,
) -> Result<Option<String>, AccountError> {
    let scope = ErrorScope::Message { id: id.clone() };
    let context =
        GraphErrorContext::graph(AccountOperation::HydrateMessage).with_scope(scope.clone());
    let parsed = crate::account::foreign::parse_message_id(id);
    let client = account
        .mailboxes
        .client_for_owner(parsed.owner())
        .map_err(|error| crate::account::graph_error::into_account_error(error, context.clone()))?;
    let expand = format!("singleValueExtendedProperties($filter=id eq 'String {tag:#06x}')");
    let path = format!(
        "{}/messages/{}?$select=id&$expand={}",
        client.api_path_prefix(),
        bifrost_net::url::encode_path_component(parsed.native_id()),
        bifrost_net::url::encode_query_value(&expand),
    );
    let response = client
        .get_json(crate::client::Resource::Outlook, &path)
        .await
        .map_err(|error| crate::account::graph_error::into_account_error(error, context))?;
    threading_property_from_value(&response, parsed.native_id(), tag).map_err(|detail| {
        pim_protocol_error(
            AccountOperation::HydrateMessage,
            Some(scope),
            acknowledged(),
            detail,
        )
    })
}

/// Decode one threading property from a by-id GET that expanded it.
///
/// The answer must be the requested message (its `id` equal to `native`),
/// or nothing in it says anything about that draft. On that message, an
/// omitted `singleValueExtendedProperties` is read as absence: Graph omits
/// an expansion that matched nothing, though that it never silently drops
/// the expansion itself is not hermetically confirmable. A present key must
/// be a well-formed array holding at most one row for `tag`; anything else
/// cannot establish the property's state and is refused. The property id is
/// matched by type token (case-insensitively) and numeric tag, so a server
/// spelling `string 0x1042` or `String 0x00001042` still matches.
pub(super) fn threading_property_from_value(
    value: &Value,
    native: &str,
    tag: u32,
) -> Result<Option<String>, &'static str> {
    if value.get("id").and_then(Value::as_str) != Some(native) {
        return Err("extended property read answered for a different or no message");
    }
    let Some(properties) = value.get("singleValueExtendedProperties") else {
        return Ok(None);
    };
    let rows = properties
        .as_array()
        .ok_or("singleValueExtendedProperties is not an array")?;
    let mut found = None;
    for row in rows {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .ok_or("extended property row has no string id")?;
        if !is_string_property(id, tag) {
            return Err("extended property row names a property that was not asked for");
        }
        let text = row
            .get("value")
            .and_then(Value::as_str)
            .ok_or("extended property row has no string value")?;
        if found.replace(text.to_string()).is_some() {
            return Err("extended property returned twice");
        }
    }
    Ok(found)
}

fn is_string_property(id: &str, tag: u32) -> bool {
    let mut parts = id.split_whitespace();
    let (Some(kind), Some(number), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let digits = number
        .strip_prefix("0x")
        .or_else(|| number.strip_prefix("0X"));
    kind.eq_ignore_ascii_case("String")
        && digits.is_some_and(|digits| u32::from_str_radix(digits, 16) == Ok(tag))
}

pub(super) fn internet_header(value: &Value, name: &str) -> Option<String> {
    value
        .get("internetMessageHeaders")?
        .as_array()?
        .iter()
        .find_map(|header| {
            let header_name = header.get("name")?.as_str()?;
            header_name.eq_ignore_ascii_case(name).then(|| {
                header
                    .get("value")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            })
        })
}
