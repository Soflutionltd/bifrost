//! EWS read operations: `FindFolder`, `GetFolder`, `FindItem`,
//! `GetItem`. SOAP bodies are the ratatoskr request bodies verbatim;
//! the only reshape is the error boundary (`EwsError` not `String`) and
//! the transport (`AccountNet`, with the Bearer supplied by the net
//! layer, never a hand-built header). Routing headers thread through
//! every call via `EwsHeaders`.
//!
//! The pure body builders are factored out so their shape (the
//! `DateTimeReceived` restriction, distinguished-vs-opaque folder id) is
//! unit-pinnable without a live request.

use super::xml_helpers::{
    check_response_error, check_soap_fault, is_distinguished_folder_id, xml_escape,
};
use super::{
    EwsAttachmentContent, EwsClient, EwsError, EwsFolder, EwsHeaders, EwsItem, FindItemsResult,
};
use super::{
    parse_find_items_response, parse_get_attachment_response, parse_get_folder_response,
    parse_get_item_response,
};

fn parse_single_get_item(xml: &str, item_id: &str) -> Result<EwsItem, EwsError> {
    let response_error = check_soap_fault(xml).and_then(|()| check_response_error(xml));
    if matches!(
        &response_error,
        Err(EwsError::SoapFault {
            code: super::SoapFaultCode::ErrorItemNotFound,
            ..
        })
    ) && !crate::account::get_item_reply_correlates_not_found(xml, item_id)
    {
        // An unrelated error in the envelope cannot describe the requested
        // item. Even a correlated ErrorItemNotFound can mask denied access.
        return Err(EwsError::MalformedXml(
            bifrost_types::DiagnosticText::support_only("uncorrelated GetItem refusal"),
        ));
    }
    response_error?;
    parse_get_item_response(xml)
}

impl EwsClient {
    /// Browse child folders under a parent. Pass `"publicfoldersroot"`
    /// for the top of the public-folder hierarchy. The boolean certifies
    /// that the response covered the entire child listing.
    pub(crate) async fn find_folder(
        &self,
        parent_folder_id: &str,
        headers: &EwsHeaders,
    ) -> Result<(Vec<EwsFolder>, bool), EwsError> {
        let body = find_folder_body(parent_folder_id);
        let xml = self
            .execute(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        super::parse::parse_find_folder_listing(&xml)
    }

    /// Fetch detailed info for one folder, including `PR_REPLICA_LIST`
    /// (used to resolve the content-mailbox routing for a public
    /// folder).
    pub(crate) async fn get_folder(
        &self,
        folder_id: &str,
        headers: &EwsHeaders,
    ) -> Result<EwsFolder, EwsError> {
        let body = get_folder_body(folder_id);
        let xml = self
            .execute(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        parse_get_folder_response(&xml)
    }

    /// Find one page of a folder's items over `range` (see `ItemRange`).
    pub(crate) async fn find_items(
        &self,
        folder_id: &str,
        range: ItemRange<'_>,
        offset: u32,
        max_entries: u32,
        headers: &EwsHeaders,
    ) -> Result<FindItemsResult, EwsError> {
        let body = find_items_body(folder_id, range, offset, max_entries);
        let xml = self
            .execute(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        parse_find_items_response(&xml)
    }

    /// Fetch the full body, headers, recipients, and attachment metadata of
    /// a single item. This is the public-folder hydration read: a public
    /// folder's items are raw EWS `ItemId`s that Graph REST
    /// (`/me/messages/{id}`) cannot address at all, so the hydration path
    /// dispatches here for a `Folder` scope present in the routing map.
    /// `headers` carries the folder's `X-AnchorMailbox` /
    /// `X-PublicFolderMailbox` routing pair.
    ///
    /// Cached classes select additional properties only. Unknown classes use
    /// the neutral shape; callers must verify the returned domain before
    /// projecting it. Default supplies properties appropriate to the actual
    /// wire type without imposing message field URIs on non-mail items.
    pub(crate) async fn get_item(
        &self,
        item_id: &str,
        shape: super::EwsItemShape,
        headers: &EwsHeaders,
    ) -> Result<EwsItem, EwsError> {
        let body = get_item_body(item_id, shape);
        let xml = self
            .execute_correlated(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        let item = parse_single_get_item(&xml, item_id)?;
        // The caller wraps the answer in the id it ASKED for, so a read-back
        // that checks the wrapper cannot notice a different item coming
        // back. The native identity is checked here, once, for every door.
        if item.item_id != item_id {
            return Err(EwsError::MalformedXml(
                bifrost_types::DiagnosticText::support_only(
                    "GetItem answered a different item than the one requested".to_string(),
                ),
            ));
        }
        Ok(item)
    }

    /// Point-read one item's identity, class and parent folder for the
    /// public-folder deletion probe. A paged `FindItem` scan can omit a live
    /// row when the folder shifts between pages, so an id the scan did not
    /// list is judged here before anything is destroyed. Same correlation and
    /// identity checks as `get_item`: an uncorrelated refusal or a different
    /// item answering is `MalformedXml`, never a not-found.
    pub(crate) async fn item_presence(
        &self,
        item_id: &str,
        headers: &EwsHeaders,
    ) -> Result<EwsItem, EwsError> {
        let body = item_presence_body(item_id);
        let xml = self
            .execute_correlated(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        let item = parse_single_get_item(&xml, item_id)?;
        if item.item_id != item_id {
            return Err(EwsError::MalformedXml(
                bifrost_types::DiagnosticText::support_only(
                    "GetItem answered a different item than the one requested".to_string(),
                ),
            ));
        }
        Ok(item)
    }

    /// Fetch one attachment's bytes. EWS has no byte-stream attachment
    /// endpoint (unlike Graph REST's `/attachments/{id}/$value`), so the
    /// content arrives base64-inline in the SOAP body and the parser decodes
    /// it. `headers` carries the same public-folder routing pair as the
    /// enclosing `GetItem`.
    pub(crate) async fn get_attachment(
        &self,
        attachment_id: &str,
        headers: &EwsHeaders,
    ) -> Result<EwsAttachmentContent, EwsError> {
        let body = get_attachment_body(attachment_id);
        let xml = self
            .execute(&body, headers, bifrost_net::ReplayPolicy::Idempotent)
            .await?;
        parse_get_attachment_response(&xml)
    }
}

// ── SOAP body builders (pure) ───────────────────────────────

fn find_folder_body(parent_folder_id: &str) -> String {
    let escaped_id = xml_escape(parent_folder_id);
    let parent_xml = if is_distinguished_folder_id(parent_folder_id) {
        format!(r#"<t:DistinguishedFolderId Id="{escaped_id}"/>"#)
    } else {
        format!(r#"<t:FolderId Id="{escaped_id}"/>"#)
    };
    format!(
        r#"<m:FindFolder Traversal="Shallow">
  <m:FolderShape>
    <t:BaseShape>Default</t:BaseShape>
    <t:AdditionalProperties>
      <t:FieldURI FieldURI="folder:EffectiveRights"/>
      <t:FieldURI FieldURI="folder:FolderClass"/>
    </t:AdditionalProperties>
  </m:FolderShape>
  <m:ParentFolderIds>
    {parent_xml}
  </m:ParentFolderIds>
</m:FindFolder>"#
    )
}

fn get_folder_body(folder_id: &str) -> String {
    let escaped_id = xml_escape(folder_id);
    format!(
        r#"<m:GetFolder>
  <m:FolderShape>
    <t:BaseShape>Default</t:BaseShape>
    <t:AdditionalProperties>
      <t:FieldURI FieldURI="folder:EffectiveRights"/>
      <t:FieldURI FieldURI="folder:FolderClass"/>
      <t:ExtendedFieldURI PropertyTag="0x6698" PropertyType="Binary"/>
    </t:AdditionalProperties>
  </m:FolderShape>
  <m:FolderIds>
    <t:FolderId Id="{escaped_id}"/>
  </m:FolderIds>
</m:GetFolder>"#
    )
}

/// Which rows of a folder a `FindItem` page reads, and in what order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ItemRange<'a> {
    /// Rows that carry a `DateTimeReceived`, at or after the bound when one
    /// is given, OLDEST first: the keyset walk. Ascending order puts new
    /// arrivals behind the read frontier and each page is a fresh query from
    /// offset zero, so a deletion between pages cannot shift an unread row
    /// out of reach the way an offset walk does. The `Exists` guard is
    /// explicit because a comparison against a missing property is
    /// provider-dependent in MAPI restrictions.
    Received(Option<&'a str>),
    /// Rows with no `DateTimeReceived` (the complement of `Received(None)`),
    /// keyset-walked the same way on `DateTimeCreated`, at or after the bound
    /// when one is given, oldest first. The store stamps a creation time on
    /// every item, so the complement carries the same no-skipped-row
    /// guarantee as the received walk instead of tearing under offset paging.
    Unreceived(Option<&'a str>),
    /// The rows of one segment whose sort time lies in the half-open window
    /// `[from, before)`, read by `part`: the dense-window fallback of the
    /// keyset walk, for a window too dense for its time keyset to page. Both
    /// ends are the exact `IsGreaterThanOrEqualTo` encoding the time keyset
    /// uses (the upper end negated), so the outer walk resuming at `before`
    /// partitions the segment with this window at whatever precision the
    /// server compares, never on a rendering of it.
    Window {
        segment: Segment,
        from: Option<&'a str>,
        before: &'a str,
        part: WindowPart,
    },
}

/// The two disjoint row segments a public-folder read covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Segment {
    /// Rows carrying a `DateTimeReceived`, on that time.
    Received,
    /// Rows with none, on `DateTimeCreated`.
    Unreceived,
}

/// Which partition of a dense window a page reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WindowPart {
    /// Rows carrying an internet article number (`ARTICLE_NUMBER_TAG`),
    /// at or after the given number when one is given, sorted on it: a
    /// unique per-folder key, so the window pages by keyset where its sort
    /// time cannot.
    Numbered(Option<i64>),
    /// Rows carrying no article number, which the numbered walk cannot see.
    Unnumbered,
}

/// `PidTagInternetArticleNumber` (`PR_INTERNET_ARTICLE_NUMBER`): the
/// number the store assigns each item on arrival in a folder, unique within
/// it and never changed while the item stays (the value Exchange's IMAP
/// UIDs come from). Unverified on a live public folder: a server that does
/// not project, sort or restrict on it leaves a dense window unpaged, the
/// walk's limit before this fallback existed.
pub(crate) const ARTICLE_NUMBER_TAG: &str = "0x0E23";

pub(super) const MESSAGE_ID_TAG: u32 = 0x1035;
pub(super) const IN_REPLY_TO_TAG: u32 = 0x1042;
pub(super) const REFERENCES_TAG: u32 = 0x1039;

// Extended string properties work on mixed item shapes, including a post
// whose class is unknown. Outlook users expect the same reply links in the
// folder view and on opening a message.
fn threading_properties() -> String {
    [MESSAGE_ID_TAG, IN_REPLY_TO_TAG, REFERENCES_TAG]
        .into_iter()
        .map(|tag| {
            format!(
                "\n      <t:ExtendedFieldURI PropertyTag=\"0x{tag:04X}\" PropertyType=\"String\"/>"
            )
        })
        .collect()
}

fn article_uri() -> String {
    format!(r#"<t:ExtendedFieldURI PropertyTag="{ARTICLE_NUMBER_TAG}" PropertyType="Integer"/>"#)
}

const RECEIVED_EXISTS: &str =
    r#"<t:Exists><t:FieldURI FieldURI="item:DateTimeReceived"/></t:Exists>"#;
const CREATED_EXISTS: &str =
    r#"<t:Exists><t:FieldURI FieldURI="item:DateTimeCreated"/></t:Exists>"#;

fn at_or_after(field: &str, bound: &str) -> String {
    let escaped = xml_escape(bound);
    format!(
        r#"<t:IsGreaterThanOrEqualTo>
        <t:FieldURI FieldURI="{field}"/>
        <t:FieldURIOrConstant>
          <t:Constant Value="{escaped}"/>
        </t:FieldURIOrConstant>
      </t:IsGreaterThanOrEqualTo>"#
    )
}

/// The restriction and sort path of a dense-window page.
fn window_shape(
    segment: Segment,
    from: Option<&str>,
    before: &str,
    part: WindowPart,
) -> (String, String) {
    let (guard, field) = match segment {
        Segment::Received => (RECEIVED_EXISTS.to_string(), "item:DateTimeReceived"),
        Segment::Unreceived => (
            format!("<t:Not>{RECEIVED_EXISTS}</t:Not>{CREATED_EXISTS}"),
            "item:DateTimeCreated",
        ),
    };
    let lower = from
        .map(|from| at_or_after(field, from))
        .unwrap_or_default();
    let upper = format!("<t:Not>{}</t:Not>", at_or_after(field, before));
    let article_exists = format!("<t:Exists>{}</t:Exists>", article_uri());
    let (article, sort) = match part {
        WindowPart::Numbered(after) => {
            let at_least = after
                .map(|after| {
                    format!(
                        r#"<t:IsGreaterThanOrEqualTo>{}<t:FieldURIOrConstant><t:Constant Value="{after}"/></t:FieldURIOrConstant></t:IsGreaterThanOrEqualTo>"#,
                        article_uri()
                    )
                })
                .unwrap_or_default();
            (format!("{article_exists}{at_least}"), article_uri())
        }
        WindowPart::Unnumbered => (
            format!("<t:Not>{article_exists}</t:Not>"),
            format!(r#"<t:FieldURI FieldURI="{field}"/>"#),
        ),
    };
    (
        format!("<m:Restriction><t:And>{guard}{lower}{upper}{article}</t:And></m:Restriction>"),
        sort,
    )
}

fn find_items_body(folder_id: &str, range: ItemRange<'_>, offset: u32, max_entries: u32) -> String {
    let (restriction, sort_field) = match range {
        ItemRange::Window {
            segment,
            from,
            before,
            part,
        } => {
            let (restriction, sort) = window_shape(segment, from, before, part);
            return find_items_envelope(folder_id, offset, max_entries, &restriction, &sort, true);
        }
        ItemRange::Received(None) => (
            format!("<m:Restriction>{RECEIVED_EXISTS}</m:Restriction>"),
            "item:DateTimeReceived",
        ),
        ItemRange::Received(Some(dt)) => (
            format!(
                r#"<m:Restriction>
    <t:And>
      {RECEIVED_EXISTS}
      {}
    </t:And>
  </m:Restriction>"#,
                at_or_after("item:DateTimeReceived", dt)
            ),
            "item:DateTimeReceived",
        ),
        ItemRange::Unreceived(None) => (
            format!(
                "<m:Restriction><t:And><t:Not>{RECEIVED_EXISTS}</t:Not>{CREATED_EXISTS}</t:And></m:Restriction>"
            ),
            "item:DateTimeCreated",
        ),
        ItemRange::Unreceived(Some(dt)) => (
            format!(
                r#"<m:Restriction>
    <t:And>
      <t:Not>{RECEIVED_EXISTS}</t:Not>
      {CREATED_EXISTS}
      {}
    </t:And>
  </m:Restriction>"#,
                at_or_after("item:DateTimeCreated", dt)
            ),
            "item:DateTimeCreated",
        ),
    };
    let sort = format!(r#"<t:FieldURI FieldURI="{sort_field}"/>"#);
    find_items_envelope(folder_id, offset, max_entries, &restriction, &sort, false)
}

/// One ascending `FindItem` page over `restriction`, sorted on `sort` (a
/// field path). `article` also asks for each row's article number.
fn find_items_envelope(
    folder_id: &str,
    offset: u32,
    max_entries: u32,
    restriction: &str,
    sort: &str,
    article: bool,
) -> String {
    let order = "Ascending";
    let escaped_folder_id = xml_escape(folder_id);
    let article_property = if article {
        format!("\n      {}", article_uri())
    } else {
        String::new()
    };
    format!(
        r#"<m:FindItem Traversal="Shallow">
  <m:ItemShape>
    <t:BaseShape>Default</t:BaseShape>
    <t:AdditionalProperties>
      <t:FieldURI FieldURI="item:Subject"/>
      <t:FieldURI FieldURI="item:DateTimeReceived"/>
      <t:FieldURI FieldURI="item:DateTimeCreated"/>
      <t:FieldURI FieldURI="item:Preview"/>
      <t:FieldURI FieldURI="item:Flag"/>
      <t:FieldURI FieldURI="item:Categories"/>
      <t:FieldURI FieldURI="item:ItemClass"/>{article_property}{threading}
    </t:AdditionalProperties>
  </m:ItemShape>
  <m:IndexedPageItemView MaxEntriesReturned="{max_entries}" Offset="{offset}" BasePoint="Beginning"/>
  {restriction}
  <m:SortOrder>
    <t:FieldOrder Order="{order}">
      {sort}
    </t:FieldOrder>
  </m:SortOrder>
  <m:ParentFolderIds>
    <t:FolderId Id="{escaped_folder_id}"/>
  </m:ParentFolderIds>
</m:FindItem>"#,
        threading = threading_properties(),
    )
}

// Recipients are Message-only. The IsRead field URI is shared by Message
// and PostItem, and FlagsOnly asks for it independently of the class cache.
fn get_item_body(item_id: &str, shape: super::EwsItemShape) -> String {
    let escaped_id = xml_escape(item_id);
    if shape == super::EwsItemShape::FlagsOnly {
        return format!(
            r#"<m:GetItem><m:ItemShape><t:BaseShape>IdOnly</t:BaseShape><t:AdditionalProperties><t:FieldURI FieldURI="item:ItemClass"/><t:FieldURI FieldURI="item:ParentFolderId"/><t:FieldURI FieldURI="message:IsRead"/><t:FieldURI FieldURI="item:Flag"/><t:FieldURI FieldURI="item:Categories"/></t:AdditionalProperties></m:ItemShape><m:ItemIds><t:ItemId Id="{escaped_id}"/></m:ItemIds></m:GetItem>"#
        );
    }
    let message_properties = match shape {
        super::EwsItemShape::Message => {
            "\n      <t:FieldURI FieldURI=\"message:IsRead\"/>\
             \n      <t:FieldURI FieldURI=\"message:ToRecipients\"/>\
             \n      <t:FieldURI FieldURI=\"message:CcRecipients\"/>"
        }
        super::EwsItemShape::Post => "\n      <t:FieldURI FieldURI=\"message:IsRead\"/>",
        super::EwsItemShape::NonMessage | super::EwsItemShape::FlagsOnly => "",
    };
    format!(
        r#"<m:GetItem>
  <m:ItemShape>
    <t:BaseShape>Default</t:BaseShape>
    <t:AdditionalProperties>
      <t:FieldURI FieldURI="item:ItemClass"/>
      <t:FieldURI FieldURI="item:Body"/>
      <t:FieldURI FieldURI="item:Attachments"/>
      <t:FieldURI FieldURI="item:Flag"/>
      <t:FieldURI FieldURI="item:Categories"/>{message_properties}{threading}
    </t:AdditionalProperties>
    <t:BodyType>HTML</t:BodyType>
  </m:ItemShape>
  <m:ItemIds>
    <t:ItemId Id="{escaped_id}"/>
  </m:ItemIds>
</m:GetItem>"#,
        threading = threading_properties(),
    )
}

// IdOnly plus the class: valid for every item type, so a probe of an item
// that turned into a contact or task is never refused over a property.
fn item_presence_body(item_id: &str) -> String {
    let escaped_id = xml_escape(item_id);
    format!(
        r#"<m:GetItem><m:ItemShape><t:BaseShape>IdOnly</t:BaseShape><t:AdditionalProperties><t:FieldURI FieldURI="item:ItemClass"/><t:FieldURI FieldURI="item:ParentFolderId"/></t:AdditionalProperties></m:ItemShape><m:ItemIds><t:ItemId Id="{escaped_id}"/></m:ItemIds></m:GetItem>"#
    )
}

fn get_attachment_body(attachment_id: &str) -> String {
    let escaped_id = xml_escape(attachment_id);
    format!(
        r#"<m:GetAttachment>
  <m:AttachmentShape>
    <t:IncludeMimeContent>false</t:IncludeMimeContent>
  </m:AttachmentShape>
  <m:AttachmentIds>
    <t:AttachmentId Id="{escaped_id}"/>
  </m:AttachmentIds>
</m:GetAttachment>"#
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_single_get_item_needs_a_correlated_absence_reply() {
        let reply = r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorItemNotFound</m:ResponseCode></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#;
        assert!(matches!(
            parse_single_get_item(reply, "message"),
            Err(EwsError::SoapFault {
                code: super::super::SoapFaultCode::ErrorItemNotFound,
                ..
            })
        ));
        for unrelated in [
            reply.replace("GetItemResponse", "UpdateItemResponse"),
            reply.replace("</m:ResponseMessages>", r#"<m:GetItemResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode></m:GetItemResponseMessage></m:ResponseMessages>"#),
        ] {
            assert!(matches!(
                parse_single_get_item(&unrelated, "message"),
                Err(EwsError::MalformedXml(_))
            ));
        }
    }

    #[test]
    fn nc2a_subclass_boundaries_and_domains() {
        use super::super::{EwsItemKind as Kind, EwsItemShape as Shape};
        for class in [
            "IPM.NoteBook",
            "IPM.Contactless",
            "IPM.AppointmentBook",
            "IPM.DistListing",
            "IPM.Schedule.Meetingish",
            "IPM.Unknown",
            "",
        ] {
            assert_eq!(Kind::from_item_class(class), Kind::Other, "{class}");
            assert_eq!(Shape::from_item_class(class), Shape::NonMessage, "{class}");
        }
        for class in [
            "IPM.Note",
            "IPM.Note.SMIME",
            "IPM.Schedule.Meeting.Request",
            "IPM.Schedule.Meeting.Resp.Pos",
            "IPM.Schedule.Meeting.Canceled",
        ] {
            assert_eq!(Kind::from_item_class(class), Kind::Mail, "{class}");
        }
        assert_eq!(Kind::from_item_class("IPM.Contact.Custom"), Kind::Contact);
        assert_eq!(Kind::from_item_class("IPM.DistList"), Kind::Contact);
        assert_eq!(
            Kind::from_item_class("IPM.Appointment.Custom"),
            Kind::Calendar
        );
        assert_eq!(Kind::from_folder_class("IPF.Note.Custom"), Kind::Mail);
        assert_eq!(Kind::from_folder_class("IPF.NoteBook"), Kind::Other);
    }

    #[test]
    fn nc2a_mixed_inventory_requests_no_message_properties() {
        let body = find_items_body("folder", ItemRange::Received(None), 0, 50);
        assert!(!body.contains("message:"));
        assert!(body.contains("item:ItemClass"));
        assert!(body.contains("<t:BaseShape>Default</t:BaseShape>"));
    }

    #[test]
    fn find_items_body_shapes_each_range() {
        let from = find_items_body(
            "AAMk=",
            ItemRange::Received(Some("2026-03-01T10:00:00Z")),
            0,
            50,
        );
        assert!(from.contains("<t:And>"));
        assert!(from.contains("<t:Exists>"));
        assert!(from.contains("IsGreaterThanOrEqualTo"));
        assert!(from.contains(r#"Value="2026-03-01T10:00:00Z""#));
        assert!(from.contains(r#"Order="Ascending""#));

        let received = find_items_body("AAMk=", ItemRange::Received(None), 0, 50);
        assert!(received.contains("<m:Restriction><t:Exists>"));
        assert!(!received.contains("IsGreaterThanOrEqualTo"));
        assert!(received.contains(r#"Order="Ascending""#));

        assert!(received.contains(
            r#"<t:FieldURI FieldURI="item:DateTimeReceived"/>
    </t:FieldOrder>"#
        ));

        // The complement is keyset-walked on the creation time: excluded
        // from the received walk, guarded on `DateTimeCreated`, sorted and
        // bounded on it, oldest first.
        let unreceived = find_items_body("AAMk=", ItemRange::Unreceived(None), 0, 1000);
        assert!(unreceived.contains("<t:Not><t:Exists>"));
        assert!(unreceived.contains(r#"<t:Exists><t:FieldURI FieldURI="item:DateTimeCreated"/>"#));
        assert!(!unreceived.contains("IsGreaterThanOrEqualTo"));
        assert!(unreceived.contains(
            r#"<t:FieldURI FieldURI="item:DateTimeCreated"/>
    </t:FieldOrder>"#
        ));
        assert!(unreceived.contains(r#"Order="Ascending""#));
        assert!(unreceived.contains(r#"MaxEntriesReturned="1000""#));

        let after = find_items_body(
            "AAMk=",
            ItemRange::Unreceived(Some("2026-03-01T10:00:00Z")),
            0,
            1000,
        );
        assert!(after.contains("<t:Not><t:Exists>"));
        assert!(after.contains(
            r#"<t:FieldURI FieldURI="item:DateTimeCreated"/>
        <t:FieldURIOrConstant>"#
        ));
        assert!(after.contains(r#"Value="2026-03-01T10:00:00Z""#));
    }

    /// A dense window is bounded below and above by the one `>=` encoding
    /// the time keyset uses (the upper end negated), so the outer walk
    /// resuming at the upper end partitions with it exactly; the numbered
    /// part sorts and restricts on the article number, the unnumbered part
    /// reads its complement.
    #[test]
    fn find_items_body_shapes_a_dense_window() {
        let numbered = find_items_body(
            "AAMk=",
            ItemRange::Window {
                segment: Segment::Received,
                from: Some("2026-03-01T10:00:00Z"),
                before: "2026-03-01T10:00:02Z",
                part: WindowPart::Numbered(Some(41)),
            },
            0,
            1000,
        );
        assert!(numbered.contains(&format!(
            "<t:Not>{}</t:Not>",
            at_or_after("item:DateTimeReceived", "2026-03-01T10:00:02Z")
        )));
        assert!(numbered.contains(&at_or_after(
            "item:DateTimeReceived",
            "2026-03-01T10:00:00Z"
        )));
        assert!(numbered.contains(RECEIVED_EXISTS));
        assert!(numbered.contains(&format!("<t:Exists>{}</t:Exists>", article_uri())));
        assert!(numbered.contains(r#"<t:Constant Value="41"/>"#));
        assert!(numbered.contains(&format!(
            r#"<t:FieldOrder Order="Ascending">
      {}
    </t:FieldOrder>"#,
            article_uri()
        )));
        assert!(numbered.contains(&format!(
            "<t:FieldURI FieldURI=\"item:ItemClass\"/>\n      {}",
            article_uri()
        )));

        let unnumbered = find_items_body(
            "AAMk=",
            ItemRange::Window {
                segment: Segment::Unreceived,
                from: None,
                before: "2026-03-01T10:00:02Z",
                part: WindowPart::Unnumbered,
            },
            0,
            1000,
        );
        assert!(unnumbered.contains(&format!("<t:Not>{RECEIVED_EXISTS}</t:Not>{CREATED_EXISTS}")));
        assert!(unnumbered.contains(&format!(
            "<t:Not><t:Exists>{}</t:Exists></t:Not>",
            article_uri()
        )));
        assert!(unnumbered.contains(&format!(
            "<t:Not>{}</t:Not>",
            at_or_after("item:DateTimeCreated", "2026-03-01T10:00:02Z")
        )));
        assert_eq!(unnumbered.matches("IsGreaterThanOrEqualTo>").count(), 2);
        assert!(!unnumbered.contains("Constant Value=\"41\""));
    }

    #[test]
    fn find_folder_distinguished_vs_id() {
        let distinguished = find_folder_body("publicfoldersroot");
        assert!(distinguished.contains(r#"<t:DistinguishedFolderId Id="publicfoldersroot"/>"#));
        assert!(!distinguished.contains("<t:FolderId"));

        let opaque = find_folder_body("AAMkAGFk=");
        assert!(opaque.contains(r#"<t:FolderId Id="AAMkAGFk="/>"#));
        assert!(!opaque.contains("DistinguishedFolderId"));
    }

    #[test]
    fn get_item_body_requests_body_recipients_and_attachments() {
        let body = get_item_body("AAMkItem=", super::super::EwsItemShape::Message);
        assert!(body.contains(r#"<t:ItemId Id="AAMkItem="/>"#));
        assert!(body.contains(r#"FieldURI="item:Body""#));
        assert!(body.contains(r#"FieldURI="item:Attachments""#));
        assert!(body.contains(r#"FieldURI="message:ToRecipients""#));
        assert!(body.contains(r#"FieldURI="message:CcRecipients""#));
        assert!(body.contains("<t:BodyType>HTML</t:BodyType>"));
    }

    #[test]
    fn public_folder_reply_threading_uses_class_neutral_properties() {
        use super::super::EwsItemShape;

        for body in [
            find_items_body("folder", ItemRange::Received(None), 0, 50),
            get_item_body("item", EwsItemShape::Post),
            get_item_body("item", EwsItemShape::NonMessage),
        ] {
            for tag in ["0x1035", "0x1042", "0x1039"] {
                assert!(body.contains(&format!(r#"PropertyTag="{tag}" PropertyType="String""#)));
            }
        }
        assert!(!get_item_body("item", EwsItemShape::FlagsOnly).contains("ExtendedFieldURI"));
    }

    /// The message arm, pinned verbatim: the historical body plus the flag
    /// vocabulary (`item:Flag`, `item:Categories`, `message:IsRead`) a
    /// `FlagsOnly` observation must carry whole.
    #[test]
    fn the_message_shape_is_pinned_verbatim() {
        let expected = r#"<m:GetItem>
  <m:ItemShape>
    <t:BaseShape>Default</t:BaseShape>
    <t:AdditionalProperties>
      <t:FieldURI FieldURI="item:ItemClass"/>
      <t:FieldURI FieldURI="item:Body"/>
      <t:FieldURI FieldURI="item:Attachments"/>
      <t:FieldURI FieldURI="item:Flag"/>
      <t:FieldURI FieldURI="item:Categories"/>
      <t:FieldURI FieldURI="message:IsRead"/>
      <t:FieldURI FieldURI="message:ToRecipients"/>
      <t:FieldURI FieldURI="message:CcRecipients"/>
      <t:ExtendedFieldURI PropertyTag="0x1035" PropertyType="String"/>
      <t:ExtendedFieldURI PropertyTag="0x1042" PropertyType="String"/>
      <t:ExtendedFieldURI PropertyTag="0x1039" PropertyType="String"/>
    </t:AdditionalProperties>
    <t:BodyType>HTML</t:BodyType>
  </m:ItemShape>
  <m:ItemIds>
    <t:ItemId Id="AAMkItem="/>
  </m:ItemIds>
</m:GetItem>"#;
        assert_eq!(
            get_item_body("AAMkItem=", super::super::EwsItemShape::Message),
            expected
        );
        // And an unknown class resolves to exactly that shape, so an item
        // whose class hydration could not learn behaves as it always did.
        assert_eq!(
            super::super::EwsItemShape::default(),
            super::super::EwsItemShape::NonMessage
        );
    }

    /// A contact / calendar item must not be asked for `message:` fields -
    /// that request is what EWS answers with `ErrorInvalidPropertyRequest`.
    #[test]
    fn the_non_message_shape_asks_for_no_message_properties() {
        let body = get_item_body("AAMkItem=", super::super::EwsItemShape::NonMessage);
        assert!(
            !body.contains("message:"),
            "leaked a message property: {body}"
        );
        // Still the properties both projections actually read, flags included.
        assert!(body.contains(r#"FieldURI="item:Flag""#));
        assert!(body.contains(r#"FieldURI="item:Categories""#));
        assert!(body.contains(r#"FieldURI="item:Body""#));
        assert!(body.contains(r#"FieldURI="item:Attachments""#));
        assert!(body.contains("<t:BodyType>HTML</t:BodyType>"));
        assert!(body.contains(r#"<t:ItemId Id="AAMkItem="/>"#));
    }

    #[test]
    fn item_and_folder_classes_map_onto_shapes() {
        use super::super::{EwsItemKind as Kind, EwsItemShape as Shape};
        for mail in ["IPM.Note", "IPM.Note.SMIME", "IPM.Schedule.Meeting.Request"] {
            assert_eq!(Shape::from_item_class(mail), Shape::Message, "{mail}");
        }
        for other in [
            "IPM.Contact",
            "IPM.DistList",
            "IPM.Appointment",
            "IPM.Whatever",
            "",
            "IPM.Task",
            "IPM.StickyNote",
        ] {
            assert_eq!(Shape::from_item_class(other), Shape::NonMessage, "{other}");
        }
        assert_eq!(Kind::from_folder_class("IPF.Note"), Kind::Mail);
        assert_eq!(Kind::from_folder_class(""), Kind::Other);
        for (class, kind) in [
            ("IPF.Contact", Kind::Contact),
            ("IPF.Appointment", Kind::Calendar),
            ("IPF.Task", Kind::Other),
        ] {
            assert_eq!(Kind::from_folder_class(class), kind, "{class}");
        }
    }

    #[test]
    fn get_attachment_body_names_the_attachment() {
        let body = get_attachment_body("AAMkAtt=");
        assert!(body.contains("<m:GetAttachment>"));
        assert!(body.contains(r#"<t:AttachmentId Id="AAMkAtt="/>"#));
    }

    #[test]
    fn get_folder_body_requests_replica_list() {
        let body = get_folder_body("AAMkPF=");
        assert!(body.contains(r#"PropertyTag="0x6698""#));
        assert!(body.contains(r#"<t:FolderId Id="AAMkPF="/>"#));
    }

    /// Every read this crate issues names exactly one id on the surface EWS
    /// answers per id. The whole-response error scan
    /// (`check_response_error`) and the single-result operation parsers are
    /// exact only under that invariant, so it is pinned per builder rather
    /// than left to inspection.
    #[test]
    fn every_ews_read_body_names_exactly_one_per_answer_id() {
        for body in [
            find_folder_body("publicfoldersroot"),
            find_folder_body("AAMkAGFk="),
            get_folder_body("AAMkPF="),
            find_items_body("AAMk=", ItemRange::Received(None), 0, 50),
            find_items_body(
                "AAMk=",
                ItemRange::Received(Some("2026-03-01T10:00:00Z")),
                0,
                50,
            ),
            find_items_body("AAMk=", ItemRange::Unreceived(None), 0, 50),
            find_items_body(
                "AAMk=",
                ItemRange::Unreceived(Some("2026-03-01T10:00:00Z")),
                0,
                50,
            ),
            get_item_body("AAMkItem=", super::super::EwsItemShape::Message),
            get_item_body("AAMkItem=", super::super::EwsItemShape::NonMessage),
            get_attachment_body("AAMkAtt="),
            item_presence_body("AAMkItem="),
        ] {
            assert_eq!(
                super::super::per_answer_request_ids(&body),
                1,
                "not a single-answer request: {body}"
            );
        }
    }

    #[test]
    fn routing_headers_pairs() {
        let both = EwsHeaders {
            anchor_mailbox: Some("anchor@contoso.com".to_string()),
            public_folder_mailbox: Some("pf@contoso.com".to_string()),
        };
        let pairs = both.pairs();
        assert_eq!(pairs.len(), 2);
        assert!(
            pairs
                .iter()
                .any(|(k, v)| *k == "X-AnchorMailbox" && v == "anchor@contoso.com")
        );
        assert!(
            pairs
                .iter()
                .any(|(k, v)| *k == "X-PublicFolderMailbox" && v == "pf@contoso.com")
        );

        let anchor_only = EwsHeaders {
            anchor_mailbox: Some("a@contoso.com".to_string()),
            public_folder_mailbox: None,
        };
        let pairs = anchor_only.pairs();
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "X-AnchorMailbox");

        assert!(EwsHeaders::default().pairs().is_empty());
    }
}
