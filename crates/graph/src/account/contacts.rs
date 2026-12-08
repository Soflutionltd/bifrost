mod public;

use bifrost_types::{
    AccountError, AccountOperation, AddressBook, AddressBookId, ContactAddress, ContactCard,
    ContactCorpus, ContactCreate, ContactEmail, ContactId, ContactOrganization, ContactPatch,
    ContactPhone, ContactPhoto, ContactProvenance, ContactSearchRequest, ContactUpdated,
    DirectoryCard, Page, ProtocolKind,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::client::Resource;
use crate::etag::GraphETag;
use crate::origin::AdmittedUrl;

use crate::types::ODataCollection;

use super::GraphAccount;
use super::graph_error::{self, GraphErrorContext};

/// The synthetic id of the default Contacts folder, which `/contactFolders`
/// never lists. Typed doors and the sync scope share it, so one book has one
/// identity; REST paths map it to `{prefix}/contacts`.
pub(crate) const DEFAULT_CONTACTS_ID: &str = "contacts";
// Typed contact reads need detail fields omitted from the sync identity projection.
const CONTACT_READ_SELECT: &str = "id,displayName,emailAddresses,businessPhones,homePhones,mobilePhone,homeAddress,businessAddress,otherAddress,companyName,jobTitle,personalNotes,parentFolderId";

pub(crate) async fn address_books_list(
    account: GraphAccount,
) -> Result<Vec<AddressBook>, AccountError> {
    let mut books = primary_address_books(&account).await?;
    books.extend(public::books(&account).await);
    Ok(books)
}

/// The primary mailbox's REST address books, without the EWS public leg: the
/// synthetic default book, then every contact folder at any depth.
///
/// `/contactFolders` lists only the folders directly inside the default
/// Contacts folder, and contact delta is per folder, so a book nested as
/// `Contacts / Customers / Europe` is reached only by walking `childFolders`.
/// An Outlook user sees nested contact folders and expects them listed and
/// synced. One `PageWalk` bounds the whole tree, and a visited set stops a
/// server that reports a folder twice from looping. Cursor-scope discovery
/// reads this: public books are typed read-only doors, not sync scopes.
pub(crate) async fn primary_address_books(
    account: &GraphAccount,
) -> Result<Vec<AddressBook>, AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let mut books = vec![AddressBook {
        id: AddressBookId(DEFAULT_CONTACTS_ID.to_string()),
        native_id: DEFAULT_CONTACTS_ID.to_string(),
        name: "Contacts".to_string(),
        provenance: ContactProvenance {
            provider: ProtocolKind::Graph,
            native: DEFAULT_CONTACTS_ID.to_string(),
            address_book_native: None,
        },
        corpus: ContactCorpus::Main,
        is_default: true,
        can_create_contacts: true,
        can_update_contacts: true,
        can_delete_contacts: true,
    }];
    let operation = AccountOperation::AddressBooksList;
    let mut walk = crate::paging::PageWalk::new("contactFolders");
    let mut visited = std::collections::HashSet::new();
    let mut pending = std::collections::VecDeque::from([format!(
        "{prefix}/contactFolders?$select=id,displayName,parentFolderId&$top=250"
    )]);
    while let Some(first) = pending.pop_front() {
        let mut next = Some(
            account
                .mailboxes
                .primary()
                .api_url(&first)
                .map_err(|error| into_error(error, operation))?,
        );
        while let Some(url) = next {
            walk.enter(&url)
                .map_err(|error| into_error(error, operation))?;
            let page: ODataCollection<GraphContactFolder> =
                get_page(account, Resource::Outlook, &url, operation).await?;
            next = admit_next(account, &page, operation)?;
            for folder in page.value {
                if !visited.insert(folder.id.clone()) {
                    continue;
                }
                let encoded = bifrost_net::url::encode_path_component(&folder.id);
                pending.push_back(format!(
                    "{prefix}/contactFolders/{encoded}/childFolders?$select=id,displayName,parentFolderId&$top=250"
                ));
                books.push(folder_to_address_book(folder));
            }
        }
    }
    Ok(books)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum DirectoryMode {
    Search,
    Filter,
}

pub(crate) async fn list(
    account: GraphAccount,
    address_book: Option<AddressBookId>,
    page_cursor: Option<bifrost_types::PageCursor>,
) -> Result<Page<ContactCard>, AccountError> {
    contact_page(account, address_book, page_cursor, 250).await
}

async fn contact_page(
    account: GraphAccount,
    address_book: Option<AddressBookId>,
    page_cursor: Option<bifrost_types::PageCursor>,
    top: u32,
) -> Result<Page<ContactCard>, AccountError> {
    if let Some(folder) = address_book
        .as_ref()
        .and_then(|id| super::foreign::parse_public_address_book(&id.0))
    {
        return public::list(&account, folder, page_cursor).await;
    }
    let operation = AccountOperation::ContactsList;
    let url = match decode_link_cursor(&account, page_cursor, operation)? {
        Some(url) => url,
        None => account
            .mailboxes
            .primary()
            .api_url(&contacts_url(&account, address_book.as_ref(), top))
            .map_err(|error| into_error(error, operation))?,
    };
    let page: ODataCollection<GraphContact> =
        get_page(&account, Resource::Outlook, &url, operation).await?;
    let next_cursor = link_cursor(&account, admit_next(&account, &page, operation)?, operation);
    Ok(Page {
        truncated: false,
        items: page.value.into_iter().map(contact_from_graph).collect(),
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

pub(crate) async fn get(
    account: GraphAccount,
    contact: ContactId,
) -> Result<ContactCard, AccountError> {
    if super::foreign::parse_public_address_book(&contact.0).is_some() {
        let (folder, item) = super::foreign::parse_public_contact(&contact.0).ok_or_else(|| {
            graph_error::invalid_account_error(
                AccountOperation::ContactGet,
                "public contact id requires a folder and item id",
            )
        })?;
        return public::get(&account, folder, item).await;
    }
    let mut card = read_card(&account, &contact, AccountOperation::ContactGet).await?;
    // An Outlook user expects the card to open during a photo outage, so a
    // photo that cannot be read leaves the card readable and says so in its
    // photo state rather than failing the read or reporting no photo.
    card.photo = match read_photo(&account, &contact).await {
        Ok(Some(photo)) => bifrost_types::ContactPhotoState::Present(photo),
        Ok(None) => bifrost_types::ContactPhotoState::Absent,
        Err(error) => {
            // Keep enough classification for support to distinguish a
            // permission refusal from a retryable outage without logging
            // contact identity, the request URL or provider response text.
            tracing::warn!(
                kind = ?error.kind(),
                message_key = error.message_key(),
                retryable = error.recovery().is_retryable(),
                "Graph contact photo unavailable"
            );
            bifrost_types::ContactPhotoState::Unavailable
        }
    };
    Ok(card)
}

/// The error context of a read that names one contact, so a 404 classifies
/// as that contact missing and a refusal carries the contact it hit.
fn contact_context(operation: AccountOperation, contact: &ContactId) -> GraphErrorContext {
    GraphErrorContext::graph(operation).with_scope(bifrost_types::ErrorScope::Contact {
        id: contact.clone(),
    })
}

/// The card without its photo: the etag reads ahead of an update or a delete
/// need only the version, so they never pay for the photo GET, and a failure
/// there is attributed to the operation that asked.
async fn read_card(
    account: &GraphAccount,
    contact: &ContactId,
    operation: AccountOperation,
) -> Result<ContactCard, AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}?$select={CONTACT_READ_SELECT}");
    let card = account
        .mailboxes
        .primary()
        .get_json::<GraphContact>(Resource::Outlook, &path)
        .await
        .map_err(|error| {
            graph_error::into_account_error(error, contact_context(operation, contact))
        })?;
    Ok(contact_from_graph(card))
}

/// The photo an opened card shows: `GET .../contacts/{id}/photo/$value`.
/// Only the single-card read fetches it; list, search and public-folder
/// cards stay photo-less and report `ContactPhotoState::NotRead`.
///
/// A 404 means the photo endpoint returned no image, which Graph documents
/// for a contact without a photo, so it is `Ok(None)` and the card reports
/// `Absent`. Any other failure, after the transport's retries, is an error the
/// caller turns into `Unavailable`, never `Absent`: absent would tell a
/// consumer verifying an uncertain upload that the photo is gone when it is
/// unknown. A success that is not a whole image (a status other than 200, an
/// empty body, or a declared non-image media type) is an error the same way,
/// since projecting it would report a photo that is not one; the bytes of an
/// accepted answer are not decoded. The two GETs are not one snapshot: a
/// contact deleted between them reads as having no photo.
async fn read_photo(
    account: &GraphAccount,
    contact: &ContactId,
) -> Result<Option<ContactPhoto>, AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}/photo/$value");
    let (status, data, media_type) = match account
        .mailboxes
        .primary()
        .get_binary(Resource::Outlook, &path)
        .await
    {
        Ok(answer) => answer,
        Err(error) if error.response_status() == Some(reqwest::StatusCode::NOT_FOUND) => {
            return Ok(None);
        }
        Err(error) => {
            return Err(graph_error::into_account_error(
                error,
                contact_context(AccountOperation::ContactGet, contact),
            ));
        }
    };
    let unreadable = |detail: String| {
        graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::ParseFailed,
            AccountOperation::ContactGet,
            Some(bifrost_types::ErrorScope::Contact {
                id: contact.clone(),
            }),
            bifrost_types::AttemptCause::unreadable_success(),
            detail,
        )
    };
    if status != reqwest::StatusCode::OK {
        return Err(unreadable(format!(
            "Graph contact photo answered {status} to a whole-image read"
        )));
    }
    if data.is_empty() {
        return Err(unreadable(
            "Graph contact photo answered with an empty body".to_owned(),
        ));
    }
    if let Some(media_type) = media_type.as_deref()
        && !media_type
            .trim_start()
            .get(..6)
            .is_some_and(|head| head.eq_ignore_ascii_case("image/"))
    {
        return Err(unreadable(format!(
            "Graph contact photo answered a non-image body ({media_type})"
        )));
    }
    Ok(Some(ContactPhoto {
        data: data.to_vec(),
        media_type,
    }))
}

/// Everything a create checks before any I/O, shared with the preview door so
/// the two cannot disagree: the destination's eligibility first, then the
/// payload mapping that names every field Graph cannot store.
fn prepare_create(contact: &ContactCreate) -> Result<GraphContactPatch, AccountError> {
    if contact
        .address_book_id
        .as_ref()
        .is_some_and(|id| super::foreign::parse_public_address_book(&id.0).is_some())
    {
        return Err(read_only_book_error(AccountOperation::ContactCreate));
    }
    graph_contact_from_create(contact)
        .map_err(|violations| violations_error(AccountOperation::ContactCreate, violations))
}

/// The create preview: [`prepare_create`] alone, with no request.
pub(crate) fn create_preflight(contact: &ContactCreate) -> Result<(), AccountError> {
    prepare_create(contact).map(drop)
}

pub(crate) async fn create(
    account: GraphAccount,
    contact: ContactCreate,
) -> Result<bifrost_types::Created<ContactId>, AccountError> {
    let body = prepare_create(&contact)?;
    let path = create_url(&account, contact.address_book_id.as_ref());
    let created = account
        .mailboxes
        .primary()
        .post::<super::created::CreateAnswer, _>(
            Resource::Outlook,
            &path,
            &body,
            bifrost_net::ReplayPolicy::Never,
        )
        .await
        .map_err(|error| into_error(error, AccountOperation::ContactCreate))?;
    Ok(super::created::created_or_unidentified(
        created.id,
        AccountOperation::ContactCreate,
        "created Graph contact has no usable id",
    )
    .map(ContactId))
}

pub(crate) async fn update(
    account: GraphAccount,
    contact: ContactId,
    patch: ContactPatch,
) -> Result<ContactUpdated, AccountError> {
    if super::foreign::parse_public_address_book(&contact.0).is_some()
        || patch
            .address_book_id
            .as_ref()
            .is_some_and(|id| super::foreign::parse_public_address_book(&id.0).is_some())
    {
        return Err(read_only_book_error(AccountOperation::ContactUpdate));
    }
    // Every local refusal runs before any I/O, so a move is never committed
    // for an edit that was always going to be refused, and the refusal names
    // every part of the patch Graph cannot store at once.
    let (body, photo) = graph_contact_from_patch(&patch)
        .map_err(|violations| violations_error(AccountOperation::ContactUpdate, violations))?;
    // Users expect caller versions to require the advertised atomic update
    // door as well as a native If-Match guard, before any content read or write.
    account.capabilities.mutation.concurrency.gate_version(
        AccountOperation::ContactUpdate,
        patch.expected_version.as_ref(),
        bifrost_types::Protocol::Graph,
    )?;
    let caller_etag = if let Some(version) = &patch.expected_version {
        Some(
            version
                .expected_etag(
                    bifrost_types::error::Protocol::Graph,
                    AccountOperation::ContactUpdate,
                    false,
                )?
                .to_string(),
        )
    } else {
        None
    };
    if let Some(destination) = patch.address_book_id.clone() {
        let applied = move_contact(
            account.clone(),
            contact,
            &body,
            photo.is_some(),
            caller_etag,
            destination,
        )
        .await?;
        return upload_photo_after(&account, applied, photo).await;
    }
    if let Some(photo) = photo.as_ref()
        && !body_changes_content(&body)
    {
        // A photo-only edit: no field PATCH, so no read etag that would guard
        // nothing. The PUT targets the contact identity the caller named,
        // and a photo never changes it.
        put_photo(&account, &contact, photo.clone()).await?;
        return Ok(ContactUpdated::identified(contact));
    }
    let etag = match caller_etag {
        Some(etag) => Some(etag),
        None => read_etag(read_card(&account, &contact, AccountOperation::ContactUpdate).await?),
    };
    patch_fields(&account, &contact, &body, etag.as_deref()).await?;
    upload_photo_after(
        &account,
        Applied {
            id: AppliedId::Known(contact),
            moved_from: None,
            fields: true,
        },
        photo,
    )
    .await
}

fn read_etag(card: ContactCard) -> Option<String> {
    card.version
        .and_then(|version| version.entity_tag().map(|tag| tag.as_str().to_owned()))
}

/// Whether the field leg would send anything: the encoded field PATCH body is
/// non-empty. Reading the encoder rather than the patch keeps the two in step,
/// so a patch field the encoder does not write never earns an empty second
/// PATCH after a move.
fn body_changes_content(body: &GraphContactPatchBody) -> bool {
    serde_json::to_value(body)
        .ok()
        .is_some_and(|body| body.as_object().is_some_and(|fields| !fields.is_empty()))
}

/// What an update committed before its photo leg: the contact's identity
/// after any move, the identity it was moved from, and whether the field
/// PATCH landed.
struct Applied {
    id: AppliedId,
    moved_from: Option<ContactId>,
    fields: bool,
}

/// The contact's identity after the committed legs.
enum AppliedId {
    Known(ContactId),
    /// The move committed but its answer named no usable id: the evidence
    /// leaf that says so. Only a move with nothing left to send ends here; a
    /// leg that still needs the id is refused as a partial commit instead.
    Unknown(AccountError),
}

impl Applied {
    fn into_updated(self) -> ContactUpdated {
        match self.id {
            AppliedId::Known(id) => ContactUpdated::identified(id),
            AppliedId::Unknown(evidence) => ContactUpdated::unidentified_because(
                bifrost_types::DiagnosticText::support_only(
                    "Graph moved the contact but did not name it afterwards",
                ),
                Some(evidence),
            ),
        }
    }
}

/// Graph's documented photo upload: `PUT .../contacts/{id}/photo/$value`
/// with JPEG bytes. The PUT carries no `If-Match` (none is documented for
/// the photo subresource), which is why a photo cannot ride a caller version.
async fn put_photo(
    account: &GraphAccount,
    contact: &ContactId,
    jpeg: Vec<u8>,
) -> Result<(), AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}/photo/$value");
    account
        .mailboxes
        .primary()
        .put_jpeg(
            Resource::Outlook,
            &path,
            bytes::Bytes::from(jpeg),
            // The same bytes PUT twice leave the same photo.
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
        .map_err(|error| {
            into_error(error, AccountOperation::ContactUpdate)
                .into_builder()
                .scope(bifrost_types::ErrorScope::Contact {
                    id: contact.clone(),
                })
                .try_build()
                .expect("valid account error classification")
        })
}

/// Run the photo leg last, on the contact's final identity. A failure there
/// reports every leg that already committed: the move stays `Blocking` (a
/// replay of the original request could address a different item), the
/// field write is `Blocking` after a move (it consumed the answered etag) and
/// `Repeatable` without one (absolute values, and versioned photo patches are
/// refused up front). The photo leg itself is `Repeatable` on the final id.
async fn upload_photo_after(
    account: &GraphAccount,
    applied: Applied,
    photo: Option<Vec<u8>>,
) -> Result<ContactUpdated, AccountError> {
    let Some(photo) = photo else {
        return Ok(applied.into_updated());
    };
    let AppliedId::Known(id) = &applied.id else {
        unreachable!("move_contact refuses an unidentified move while a photo follows")
    };
    let id = id.clone();
    put_photo(account, &id, photo)
        .await
        .map(|()| ContactUpdated::identified(id.clone()))
        .map_err(|error| {
            if applied.moved_from.is_none() && !applied.fields {
                return error;
            }
            let subject = || {
                bifrost_types::StepTargets::complete(vec![bifrost_types::TargetRef::new(
                    bifrost_types::TargetRole::Subject,
                    bifrost_types::ErrorScope::Contact { id: id.clone() },
                )])
            };
            let mut record =
                bifrost_types::PartialCommitBuilder::new(bifrost_types::PrimaryLeg::new(
                    bifrost_types::StepEffect::Updated,
                    subject(),
                    bifrost_types::StepReplay::Repeatable,
                    bifrost_types::Application::from_leaf(&error),
                ));
            if let Some(source) = &applied.moved_from {
                record.committed(
                    bifrost_types::StepEffect::Moved,
                    bifrost_types::StepTargets::complete(vec![
                        bifrost_types::TargetRef::new(
                            bifrost_types::TargetRole::Source,
                            bifrost_types::ErrorScope::Contact { id: source.clone() },
                        ),
                        bifrost_types::TargetRef::new(
                            bifrost_types::TargetRole::Destination,
                            bifrost_types::ErrorScope::Contact { id: id.clone() },
                        ),
                    ]),
                    bifrost_types::StepReplay::Blocking,
                );
            }
            if applied.fields {
                record.committed(
                    bifrost_types::StepEffect::Updated,
                    subject(),
                    if applied.moved_from.is_some() {
                        bifrost_types::StepReplay::Blocking
                    } else {
                        bifrost_types::StepReplay::Repeatable
                    },
                );
            }
            error
                .into_builder()
                .partial_commit(record)
                .try_build()
                .expect("valid contact photo record")
        })
}

/// A Graph public-folder address book is read-only on the typed contact
/// doors. Reported as a container refusal with no field violations: no edit
/// to the payload makes the book writable.
fn read_only_book_error(operation: AccountOperation) -> AccountError {
    graph_error::unsupported_account_error(operation)
        .into_builder()
        .unsupported_reason(bifrost_types::UnsupportedReason::ContainerKind)
        .try_build()
        .expect("valid account error classification")
}

/// Refuse a write whose payload Graph cannot store, naming every violation.
fn violations_error(
    operation: AccountOperation,
    violations: Vec<bifrost_types::FieldViolation>,
) -> AccountError {
    let detail = format!("Graph cannot store this contact payload: {violations:?}");
    graph_error::unsupported_account_error(operation)
        .into_builder()
        .unsupported_reason(bifrost_types::UnsupportedReason::DataRepresentation)
        .field_violations(violations)
        .text(bifrost_types::DiagnosticText::support_only(detail))
        .try_build()
        .expect("valid account error classification")
}

/// The answer to a move PATCH, decoded loosely so a wrong-typed id or etag
/// cannot fail the decode and erase the evidence of where the contact now
/// lives.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphMovedContact {
    id: Option<Value>,
    #[serde(rename = "@odata.etag")]
    etag: Option<Value>,
    parent_folder_id: Option<Value>,
}

/// A server-answered etag usable as `If-Match`: one entity tag, through the
/// same validation a caller version gets, so a wildcard or a tag list can
/// never stand in for the version the server just reported.
fn single_etag(tag: Option<String>) -> Option<String> {
    let tag = tag?;
    bifrost_types::ServerVersion::etag(
        bifrost_types::Protocol::Graph,
        bifrost_types::ObjectType::Contact,
        tag,
    )
    .expected_etag(
        bifrost_types::error::Protocol::Graph,
        AccountOperation::ContactUpdate,
        false,
    )
    .ok()
    .map(str::to_string)
}

/// A non-empty string, or nothing.
fn usable_string(value: Option<Value>) -> Option<String> {
    match value {
        Some(Value::String(text)) if !text.is_empty() => Some(text),
        _ => None,
    }
}

/// The source read of a move, attributed to the update it is part of.
async fn read_for_move(
    account: &GraphAccount,
    contact: &ContactId,
) -> Result<GraphContact, AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}?$select=id,parentFolderId");
    account
        .mailboxes
        .primary()
        .get_json::<GraphContact>(Resource::Outlook, &path)
        .await
        .map_err(|error| into_error(error, AccountOperation::ContactUpdate))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphParentOnly {
    parent_folder_id: Option<String>,
}

/// Move a primary-mailbox contact to another contact folder, then apply the
/// patch's field edits.
///
/// Graph has no contact `move` action; its contact update lists
/// `parentFolderId` as writable, so the move is a PATCH of that property
/// alone. An Outlook user who moves a contact expects it moved, and never a
/// false "moved", so the shape is:
///
/// - The source is read first: its `parentFolderId` decides a same-folder
///   request (no move is sent; field edits go under the caller's version or
///   that SAME read's etag, never a fresh one) and tells an ignored move from
///   a landed one.
/// - The move PATCH carries only `parentFolderId`, under the caller's version
///   or the read's etag, with `ReplayPolicy::Never`: the move can change the
///   contact id, so a blind replay could address a different item.
/// - The answer must report the destination as the parent. The source parent
///   back is `Protocol(ContractViolation)` (the contact did not move); any
///   other or missing parent may hide a landed move, so it is
///   `Protocol(PartialResponse)` (reconcile, not terminal) with an uncertain
///   `Moved` leg. Any move failure whose evidence says the write may have
///   landed carries the same uncertain leg.
/// - Field edits follow as a second PATCH on the returned id under the
///   returned etag, so an edit made between the two writes is a 412, not
///   overwritten. Its failure carries a partial-commit record of the
///   committed move, like a CardDAV MOVE followed by a failed PUT. The edit
///   leg is `Blocking`: it may have consumed the etag it was guarded by.
///
/// This function returns what committed, including the contact's id after
/// the move (Graph may change it), which `contact_update` hands the consumer
/// in `ContactUpdated` and the caller's photo leg (when `photo_follows`)
/// addresses, reporting the legs before it on failure. A photo needs the
/// answered id but not its etag. A move-only answer with no usable id is an
/// unidentified success, except where the source read already showed the
/// contact in the destination and the input id still names it.
async fn move_contact(
    account: GraphAccount,
    contact: ContactId,
    body: &GraphContactPatchBody,
    photo_follows: bool,
    caller_etag: Option<String>,
    destination: AddressBookId,
) -> Result<Applied, AccountError> {
    let has_fields = body_changes_content(body);
    let operation = AccountOperation::ContactUpdate;
    let scope = || bifrost_types::ErrorScope::Contact {
        id: contact.clone(),
    };
    let source = read_for_move(&account, &contact).await?;
    let Some(source_parent) = source.parent_folder_id.filter(|id| !id.is_empty()) else {
        return Err(graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::MissingField,
            operation,
            Some(scope()),
            bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
            "Graph contact read carried no parentFolderId to move from",
        ));
    };
    let destination_id = if destination.0 == DEFAULT_CONTACTS_ID {
        resolve_default_folder_id(&account).await?
    } else {
        destination.0
    };
    let read_etag = single_etag(source.etag);
    if source_parent == destination_id {
        // Already there: an Outlook user sees the contact where they asked.
        // A photo that follows is a separate guarantee: the folder check
        // and the field edit hold under the read's etag, the unguarded photo
        // PUT targets this contact identity wherever it is by then.
        if has_fields {
            // The edit must be guarded by the version that showed the
            // contact in the requested folder; unguarded, it could land on a
            // contact moved away in between and still answer "done".
            let Some(etag) = caller_etag.or(read_etag) else {
                return Err(graph_error::protocol_violation(
                    bifrost_types::ProtocolErrorKind::MissingField,
                    operation,
                    Some(scope()),
                    bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    "Graph contact read carried no usable etag to guard a same-folder edit",
                ));
            };
            patch_fields(&account, &contact, body, Some(&etag)).await?;
            return Ok(Applied {
                id: AppliedId::Known(contact),
                moved_from: None,
                fields: true,
            });
        }
        // Nothing to write. Without a caller version that is done; with
        // one, the version must still reach a native precondition, so the
        // same-folder PATCH below is sent under it and a stale version is a
        // 412 rather than a "done" it never guarded.
        if caller_etag.is_none() {
            return Ok(Applied {
                id: AppliedId::Known(contact),
                moved_from: None,
                fields: false,
            });
        }
    }
    let etag = caller_etag.or(read_etag);

    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}");
    let move_body = json!({ "parentFolderId": destination_id });
    let client = account.mailboxes.primary();
    let answer: Result<GraphMovedContact, _> = match etag.as_deref() {
        Some(etag) => {
            client
                .patch_json_if_match(
                    Resource::Outlook,
                    &path,
                    &GraphETag::from_odata_annotation(etag),
                    &move_body,
                    bifrost_net::ReplayPolicy::Never,
                )
                .await
        }
        None => {
            client
                .patch_json(
                    Resource::Outlook,
                    &path,
                    &move_body,
                    bifrost_net::ReplayPolicy::Never,
                )
                .await
        }
    };
    // A move leg that may have landed is recorded as an uncertain `Moved`,
    // so replay waits on observing where the contact is.
    // Where the contact landed is unproven, so the destination identity is
    // at best the answered id and the target list is never complete.
    let uncertain_move = |error: AccountError, answered: Option<ContactId>| {
        let error = error
            .into_builder()
            .scope(scope())
            .try_build()
            .expect("valid account error classification");
        let application = bifrost_types::Application::from_leaf(&error);
        if application != bifrost_types::Application::Uncertain {
            return error;
        }
        let refs = std::iter::once(bifrost_types::TargetRef::new(
            bifrost_types::TargetRole::Source,
            scope(),
        ))
        .chain(answered.map(|id| {
            bifrost_types::TargetRef::new(
                bifrost_types::TargetRole::Destination,
                bifrost_types::ErrorScope::Contact { id },
            )
        }))
        .collect();
        let record = bifrost_types::PartialCommitBuilder::new(bifrost_types::PrimaryLeg::new(
            bifrost_types::StepEffect::Moved,
            bifrost_types::StepTargets::at_least(refs),
            bifrost_types::StepReplay::Blocking,
            application,
        ));
        error
            .into_builder()
            .partial_commit(record)
            .try_build()
            .expect("valid contact move record")
    };
    let moved = answer.map_err(|error| uncertain_move(into_error(error, operation), None))?;
    let new_id = usable_string(moved.id).map(ContactId);
    match usable_string(moved.parent_folder_id).as_deref() {
        Some(parent) if parent == destination_id => {}
        // Proof the contact stayed put only when the answer is about the same
        // contact; an answer naming another id leaves the original unresolved.
        Some(parent)
            if parent == source_parent && new_id.as_ref().is_none_or(|id| *id == contact) =>
        {
            return Err(graph_error::protocol_violation(
                bifrost_types::ProtocolErrorKind::ContractViolation,
                operation,
                Some(scope()),
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
                "Graph acknowledged the contact move but the contact did not move",
            ));
        }
        _ => {
            return Err(uncertain_move(
                graph_error::protocol_violation(
                    bifrost_types::ProtocolErrorKind::PartialResponse,
                    operation,
                    Some(scope()),
                    bifrost_types::AttemptCause::unreadable_success(),
                    "Graph contact move answer does not place the contact in the destination",
                ),
                new_id,
            ));
        }
    }
    if !has_fields && !photo_follows {
        // The answer's id is the contact's id now. Without a usable one, the
        // input still names it only when the source read already showed it in
        // the destination (the guarded same-folder PATCH, which moves
        // nothing); after a real move Graph may have changed the id, so the
        // input is no answer. An Outlook user sees the move done either way:
        // the update is an unidentified success, never a failure that invites
        // moving it again.
        let id = new_id
            .clone()
            .or_else(|| (source_parent == destination_id).then(|| contact.clone()));
        let Some(id) = id else {
            let evidence = graph_error::protocol_violation(
                bifrost_types::ProtocolErrorKind::MissingField,
                operation,
                Some(scope()),
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
                "Graph contact move answer carries no usable id",
            );
            return Ok(Applied {
                id: AppliedId::Unknown(evidence),
                moved_from: Some(contact.clone()),
                fields: false,
            });
        };
        return Ok(Applied {
            id: AppliedId::Known(id),
            moved_from: Some(contact.clone()),
            fields: false,
        });
    }
    let moved_targets = |new: Option<&ContactId>| {
        let refs: Vec<_> = std::iter::once(bifrost_types::TargetRef::new(
            bifrost_types::TargetRole::Source,
            scope(),
        ))
        .chain(new.map(|id| {
            bifrost_types::TargetRef::new(
                bifrost_types::TargetRole::Destination,
                bifrost_types::ErrorScope::Contact { id: id.clone() },
            )
        }))
        .collect();
        if new.is_some() {
            bifrost_types::StepTargets::complete(refs)
        } else {
            bifrost_types::StepTargets::at_least(refs)
        }
    };
    let new_etag = single_etag(usable_string(moved.etag));
    // Field edits need the answered id and etag; a photo alone needs only
    // the id, since its PUT carries no If-Match.
    let addressable = match (new_id.clone(), new_etag) {
        (Some(id), Some(etag)) => Some((id, Some(etag))),
        (Some(id), None) if !has_fields => Some((id, None)),
        _ => None,
    };
    let Some((new_id, new_etag)) = addressable else {
        let error = graph_error::protocol_violation(
            bifrost_types::ProtocolErrorKind::MissingField,
            operation,
            Some(scope()),
            bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
            "Graph contact move answer lacks the id or etag the following edits need",
        );
        let mut record = bifrost_types::PartialCommitBuilder::new(
            bifrost_types::PrimaryLeg::effectless(bifrost_types::StepTargets::unknown()),
        );
        record.committed(
            bifrost_types::StepEffect::Moved,
            moved_targets(new_id.as_ref()),
            bifrost_types::StepReplay::Blocking,
        );
        return Err(error
            .into_builder()
            .partial_commit(record)
            .try_build()
            .expect("valid contact move record"));
    };
    let Some(new_etag) = new_etag.filter(|_| has_fields) else {
        return Ok(Applied {
            id: AppliedId::Known(new_id),
            moved_from: Some(contact),
            fields: false,
        });
    };
    patch_fields(&account, &new_id, body, Some(&new_etag))
        .await
        .map_err(|error| {
            let mut record =
                bifrost_types::PartialCommitBuilder::new(bifrost_types::PrimaryLeg::new(
                    bifrost_types::StepEffect::Updated,
                    bifrost_types::StepTargets::complete(vec![bifrost_types::TargetRef::new(
                        bifrost_types::TargetRole::Subject,
                        bifrost_types::ErrorScope::Contact { id: new_id.clone() },
                    )]),
                    bifrost_types::StepReplay::Blocking,
                    bifrost_types::Application::from_leaf(&error),
                ));
            record.committed(
                bifrost_types::StepEffect::Moved,
                moved_targets(Some(&new_id)),
                bifrost_types::StepReplay::Blocking,
            );
            error
                .into_builder()
                .partial_commit(record)
                .try_build()
                .expect("valid contact move record")
        })?;
    Ok(Applied {
        id: AppliedId::Known(new_id),
        moved_from: Some(contact),
        fields: true,
    })
}

/// The real id of the default Contacts folder, which address books name by
/// the synthetic `contacts` id. A top-level contact folder's parent is the
/// default folder, and so is a default-collection contact's parent. With
/// neither to read, the move is refused before writing rather than guessed:
/// contact folders can also live outside Contacts, so "no folders" does not
/// prove the source is already in the default book.
async fn resolve_default_folder_id(account: &GraphAccount) -> Result<String, AccountError> {
    let operation = AccountOperation::ContactUpdate;
    let prefix = account.mailboxes.primary().api_path_prefix();
    for path in [
        format!("{prefix}/contactFolders?$select=parentFolderId&$top=1"),
        format!("{prefix}/contacts?$select=parentFolderId&$top=1"),
    ] {
        let page = account
            .mailboxes
            .primary()
            .get_json::<ODataCollection<GraphParentOnly>>(Resource::Outlook, &path)
            .await
            .map_err(|error| into_error(error, operation))?;
        if let Some(parent) = page
            .value
            .into_iter()
            .find_map(|item| item.parent_folder_id.filter(|id| !id.is_empty()))
        {
            return Ok(parent);
        }
    }
    Err(graph_error::unsupported_account_error(operation)
        .into_builder()
        .text(bifrost_types::DiagnosticText::support_only(
            "the default Contacts folder id could not be resolved for a move".to_string(),
        ))
        .try_build()
        .expect("valid account error classification"))
}

/// The ordinary field PATCH, under `etag` when one is known.
async fn patch_fields(
    account: &GraphAccount,
    contact: &ContactId,
    body: &GraphContactPatchBody,
    etag: Option<&str>,
) -> Result<(), AccountError> {
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}");
    let result = if let Some(etag) = etag {
        account
            .mailboxes
            .primary()
            .patch_if_match(
                Resource::Outlook,
                &path,
                &GraphETag::from_odata_annotation(etag),
                &body,
                bifrost_net::ReplayPolicy::IdempotentUnlessConditional,
            )
            .await
    } else {
        account
            .mailboxes
            .primary()
            .patch(
                Resource::Outlook,
                &path,
                &body,
                bifrost_net::ReplayPolicy::IdempotentUnlessConditional,
            )
            .await
    };
    result.map_err(|error| into_error(error, AccountOperation::ContactUpdate))
}

pub(crate) async fn delete(account: GraphAccount, contact: ContactId) -> Result<(), AccountError> {
    delete_if_version(account, contact, None).await
}

pub(crate) async fn delete_if_version(
    account: GraphAccount,
    contact: ContactId,
    expected_version: Option<bifrost_types::ServerVersion>,
) -> Result<(), AccountError> {
    if super::foreign::parse_public_address_book(&contact.0).is_some() {
        return Err(graph_error::unsupported_account_error(
            AccountOperation::ContactDelete,
        ));
    }
    // Users expect caller versions to be enforced only by advertised atomic
    // operations, even if the account's capability declaration changes later.
    account.capabilities.mutation.concurrency.gate_version(
        AccountOperation::ContactDelete,
        expected_version.as_ref(),
        bifrost_types::Protocol::Graph,
    )?;
    let etag = if let Some(version) = &expected_version {
        Some(
            version
                .expected_etag(
                    bifrost_types::error::Protocol::Graph,
                    AccountOperation::ContactDelete,
                    false,
                )?
                .to_string(),
        )
    } else {
        // As the event delete: the versionless door deletes this card by
        // identity and the read only lends it a guard. An `@odata.etag` Graph
        // omitted (absent or empty) leaves the DELETE unguarded rather than
        // refused, since an Outlook user deleting a card expects it gone; one
        // that came back but is no valid HTTP entity tag is a broken answer,
        // refused before the DELETE rather than wrapped into `If-Match`.
        let read = read_card(&account, &contact, AccountOperation::ContactDelete).await?;
        match read
            .version
            .as_ref()
            .and_then(|version| version.entity_tag())
        {
            None => None,
            Some(tag) if tag.as_str().is_empty() => None,
            Some(tag) if tag.valid_http(false) => Some(tag.as_str().to_owned()),
            Some(_) => {
                return Err(graph_error::protocol_violation(
                    bifrost_types::ProtocolErrorKind::MissingField,
                    AccountOperation::ContactDelete,
                    Some(bifrost_types::ErrorScope::Contact {
                        id: contact.clone(),
                    }),
                    bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
                    "Graph contact read carried an @odata.etag that is not a usable entity tag",
                ));
            }
        }
    };
    let prefix = account.mailboxes.primary().api_path_prefix();
    let encoded = bifrost_net::url::encode_path_component(&contact.0);
    let path = format!("{prefix}/contacts/{encoded}");
    let result = if let Some(etag) = etag.as_deref() {
        account
            .mailboxes
            .primary()
            .delete_if_match(
                Resource::Outlook,
                &path,
                &GraphETag::from_odata_annotation(etag),
                bifrost_net::ReplayPolicy::Never,
            )
            .await
    } else {
        account
            .mailboxes
            .primary()
            .delete(Resource::Outlook, &path, bifrost_net::ReplayPolicy::Never)
            .await
    };
    // A contact already gone stays a NotFound scoped to that contact, at the
    // etag read and at the DELETE alike, so a contact vanishing between the
    // two legs answers the same as one gone before the call. The shared
    // absent-subject policy keeps NotFound for every non-mail edit, and every
    // provider answers a contact delete that way: an Outlook user deleting a
    // card removed elsewhere expects it gone from view, which the consumer
    // does when `permits_absence_inference(Contact)` holds, while an `Ok(())`
    // would claim this call deleted it.
    result.map_err(|error| {
        graph_error::into_account_error(
            error,
            contact_context(AccountOperation::ContactDelete, &contact),
        )
    })
}

pub(crate) async fn search(
    account: GraphAccount,
    request: ContactSearchRequest,
) -> Result<Page<ContactCard>, AccountError> {
    if let Some(folder) = request
        .address_book_id
        .as_ref()
        .and_then(|id| super::foreign::parse_public_address_book(&id.0))
    {
        return public::search(&account, folder, &request).await;
    }
    let limit = request
        .limit
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(250)
        .max(1);
    let operation = AccountOperation::ContactSearch;
    let (mut url, mut skip) = match decode_paged_cursor(&account, request.page_cursor, operation)? {
        Some(position) => position,
        None => {
            let first = account
                .mailboxes
                .primary()
                .api_url(&contact_search_url(
                    &account,
                    request.address_book_id.as_ref(),
                    &request.query,
                    top_for_limit(request.limit, 250),
                ))
                .map_err(|error| into_error(error, operation))?;
            (first, 0)
        }
    };
    // A zero limit: the empty terminal page after the cursor checks and
    // before any request, as on every search surface
    // (reference/types/mail.md, "Zero-limit search").
    if request.limit == Some(0) {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let needle = request.query.to_ascii_lowercase();
    let mut items = Vec::new();
    let mut walk = crate::paging::PageWalk::new("contact search");
    let next_cursor;
    loop {
        walk.enter(&url).map_err(|error| {
            graph_error::into_account_error(
                error,
                graph_error::GraphErrorContext::graph(AccountOperation::ContactSearch),
            )
        })?;
        let page: ODataCollection<GraphContact> =
            get_page(&account, Resource::Outlook, &url, operation).await?;
        let next_link = admit_next(&account, &page, operation)?;
        let page_len = page.value.len();
        for (index, value) in page.value.into_iter().enumerate().skip(skip) {
            let contact = contact_from_graph(value);
            if contact_matches(&contact, &needle) {
                items.push(contact);
                if items.len() == limit {
                    let consumed = index + 1;
                    next_cursor = if consumed < page_len {
                        Some(crate::paging::encode_paged_cursor(
                            &account.page_owner,
                            &url,
                            consumed,
                            operation,
                        ))
                    } else {
                        next_link.as_ref().map(|next| {
                            crate::paging::encode_paged_cursor(
                                &account.page_owner,
                                next,
                                0,
                                operation,
                            )
                        })
                    };
                    return Ok(Page {
                        truncated: false,
                        items,
                        next_cursor,
                        estimated_total: None,
                        failed_ids: Vec::new(),
                        skipped_scopes: Vec::new(),
                    });
                }
            }
        }
        let Some(next) = next_link else {
            next_cursor = None;
            break;
        };
        url = next;
        skip = 0;
    }
    Ok(Page {
        truncated: false,
        items,
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

const DIRECTORY_SELECT: &str =
    "displayName,mail,otherMails,proxyAddresses,businessPhones,companyName,jobTitle,department";

/// Organization-directory (Global Address List) search over `/users`.
///
/// An empty `query` enumerates the directory; a non-empty `query` pushes
/// a provider-side advanced `$search` with eventual consistency; only an
/// initial unsupported-query rejection retries with a startswith filter. A 403 from a tenant that has not granted directory read
/// (`User.ReadBasic.All` / `User.Read.All`) maps through `into_error` to
/// a real `NoPermission` `AccountError` - unlike Google, an unauthorized
/// directory is an error here, not an empty result.
pub(crate) async fn directory_search(
    account: GraphAccount,
    query: String,
    limit: Option<u32>,
    page_cursor: Option<bifrost_types::PageCursor>,
) -> Result<Page<DirectoryCard>, AccountError> {
    let limit_cap = limit
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(250)
        .max(1);
    let operation = AccountOperation::DirectorySearch;
    let resumed = page_cursor.is_some();
    let top = top_for_limit(limit, 999);
    let (mut url, mut skip, mut mode) = match crate::paging::decode_directory_cursor(
        account.mailboxes.primary(),
        &account.page_owner,
        page_cursor,
    )
    .map_err(|detail| {
        AccountError::invalid_page_cursor(operation, bifrost_types::Protocol::Graph, detail)
    })? {
        Some(position) => position,
        None => {
            let mode = if query.trim().is_empty() {
                DirectoryMode::Filter
            } else {
                DirectoryMode::Search
            };
            let first = account
                .mailboxes
                .primary()
                .api_url(&directory_search_path(&query, top, mode))
                .map_err(|error| into_error(error, operation))?;
            (first, 0, mode)
        }
    };
    // A zero limit: the empty terminal page after the cursor checks and
    // before any request, as on every search surface
    // (reference/types/mail.md, "Zero-limit search").
    if limit == Some(0) {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let mut initial = !resumed;
    let mut items = Vec::new();
    let mut walk = crate::paging::PageWalk::new("directory search");
    let next_cursor;
    loop {
        walk.enter(&url).map_err(|error| {
            graph_error::into_account_error(
                error,
                graph_error::GraphErrorContext::graph(AccountOperation::DirectorySearch),
            )
        })?;
        let page: ODataCollection<GraphDirectoryUser> = match get_page_with_consistency(
            &account,
            Resource::Unmetered,
            &url,
            mode == DirectoryMode::Search,
        )
        .await
        {
            Ok(page) => page,
            Err(error)
                if initial && mode == DirectoryMode::Search && advanced_query_rejected(&error) =>
            {
                tracing::warn!(
                    status = 400,
                    code = "Request_UnsupportedQuery",
                    "Graph directory advanced query rejected; retrying with startswith filter"
                );
                mode = DirectoryMode::Filter;
                url = account
                    .mailboxes
                    .primary()
                    .api_url(&directory_search_path(&query, top, mode))
                    .map_err(|error| into_error(error, operation))?;
                walk = crate::paging::PageWalk::new("directory search");
                items.clear();
                skip = 0;
                initial = false;
                continue;
            }
            Err(error) => return Err(into_error(error, operation)),
        };
        initial = false;
        let next_link = admit_next(&account, &page, operation)?;
        let page_len = page.value.len();
        for (index, value) in page.value.into_iter().enumerate().skip(skip) {
            if let Some(card) = directory_user_to_card(value) {
                items.push(card);
                if items.len() == limit_cap {
                    let consumed = index + 1;
                    next_cursor = if consumed < page_len {
                        Some(crate::paging::encode_directory_cursor(
                            &account.page_owner,
                            &url,
                            consumed,
                            mode,
                        ))
                    } else {
                        next_link.as_ref().map(|next| {
                            crate::paging::encode_directory_cursor(
                                &account.page_owner,
                                next,
                                0,
                                mode,
                            )
                        })
                    };
                    return Ok(Page {
                        truncated: false,
                        items,
                        next_cursor,
                        estimated_total: None,
                        failed_ids: Vec::new(),
                        skipped_scopes: Vec::new(),
                    });
                }
            }
        }
        let Some(next) = next_link else {
            next_cursor = None;
            break;
        };
        url = next;
        skip = 0;
    }
    Ok(Page {
        truncated: false,
        items,
        next_cursor,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

// Only this provider code denotes an unsupported advanced query. A generic
// 400, an invalid search expression, or a local malformed request must surface.
fn advanced_query_rejected(error: &crate::error::GraphError) -> bool {
    use crate::error::GraphError;
    let evidence = match error.terminal() {
        GraphError::Response(response) => Some((response.status, response.body.clone())),
        GraphError::Net(net) => match net.terminal() {
            bifrost_net::Error::Status { code, body, .. } => Some((*code, body.clone())),
            _ => None,
        },
        _ => None,
    };
    evidence.is_some_and(|(status, body)| {
        status == reqwest::StatusCode::BAD_REQUEST
            && serde_json::from_slice::<Value>(&body)
                .ok()
                .and_then(|value| value.get("error")?.get("code")?.as_str().map(str::to_owned))
                .as_deref()
                == Some("Request_UnsupportedQuery")
    })
}

fn directory_search_path(query: &str, top: u32, mode: DirectoryMode) -> String {
    let base = format!("/users?$select={DIRECTORY_SELECT}&$top={top}");
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return base;
    }
    let (parameter, expression) = match mode {
        DirectoryMode::Search => {
            let escaped = trimmed.replace('\\', "\\\\").replace('"', "\\\"");
            let expression = [
                "displayName",
                "givenName",
                "surname",
                "mail",
                "userPrincipalName",
            ]
            .map(|field| format!("\"{field}:{escaped}\""))
            .join(" OR ");
            ("$search", expression)
        }
        DirectoryMode::Filter => {
            let escaped = trimmed.replace('\'', "''");
            (
                "$filter",
                format!("startswith(displayName,'{escaped}') or startswith(mail,'{escaped}')"),
            )
        }
    };
    let encoded = bifrost_net::url::encode_query_value(&expression);
    // Graph v1.0 decodes ampersands twice in directory $search.
    // Apply its documented workaround only to search values.
    let encoded = if mode == DirectoryMode::Search {
        encoded.replace("%26", "%2526")
    } else {
        encoded
    };
    format!("{base}&{parameter}={encoded}")
}

/// Which half of the mailbox one SMTP `proxyAddresses` entry names.
///
/// The distinction is carried by the CASE of the type prefix and nothing
/// else, so it has to be read at parse time and preserved: once the prefix
/// is stripped, `SMTP:ada@x` and `smtp:ada@x` are indistinguishable, and
/// the `mail`-versus-primary rule below needs to tell them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyKind {
    /// Upper-case `SMTP:` - the mailbox's primary SMTP address.
    Primary,
    /// Lower-case `smtp:` - a secondary alias.
    Alias,
}

/// Strip the address-type prefix off one `proxyAddresses` entry, keeping
/// only the SMTP ones and reporting which kind the prefix named.
///
/// A Graph proxy address is `TYPE:value`, and the type prefix is not
/// decoration: `SMTP:` (upper) marks the mailbox's PRIMARY address, `smtp:`
/// (lower) a secondary alias, and the remaining types - `X500:`, `x500:`,
/// `SIP:`, `EUM:`, `SPO:` and friends - are directory/routing identifiers
/// that are not email addresses at all and must never reach a field a
/// consumer will put in a To: header.
///
/// Only an exactly upper-case `SMTP` is read as primary; every other SMTP
/// spelling is an alias. Guessing "primary" from a mixed-case prefix would
/// feed the suppression rule below on evidence the provider never gave.
///
/// An entry with no `:` at all carries no type, so its kind is unknowable
/// and it is DROPPED rather than guessed at - the same silent-drop rule the
/// mail-less row takes. So is an empty value after the prefix.
fn smtp_proxy_address(entry: &str) -> Option<(ProxyKind, &str)> {
    let (kind, value) = entry.split_once(':')?;
    if !kind.eq_ignore_ascii_case("smtp") {
        return None;
    }
    let kind = if kind == "SMTP" {
        ProxyKind::Primary
    } else {
        ProxyKind::Alias
    };
    let value = value.trim();
    (!value.is_empty()).then_some((kind, value))
}

/// Comparison key for the UNIVERSAL de-duplication pass: the domain half
/// ASCII-lowercased, the local part left exactly as spelled.
///
/// The split is the whole point. A domain is case-insensitive by DNS, but
/// RFC 5321 s2.4 requires the local part's case to be PRESERVED and leaves
/// its interpretation to the destination host - so `User@ext.example` and
/// `user@ext.example` may be two different mailboxes. `otherMails` is a
/// free-form list that can name any external system, so folding its local
/// parts would silently drop one of a pair.
///
/// The two error directions are not symmetric, and that is the tie-breaker
/// wherever case-sensitivity is uncertain. Folding too aggressively DROPS
/// an address, and this layer cannot reconstruct it: the consumer never
/// learns it existed. Folding too little emits a near-duplicate, which is
/// visible and which a consumer can collapse using knowledge this layer
/// does not have. So when in doubt, keep both.
///
/// Only ASCII case is folded (see `directory_additional_emails` for why),
/// and an address with no `@` has no domain half, so it is compared whole
/// and unfolded - the same conservative direction.
fn address_fold_key(address: &str) -> String {
    match address.rsplit_once('@') {
        Some((local, domain)) => format!("{local}@{}", domain.to_ascii_lowercase()),
        None => address.to_string(),
    }
}

/// Build `DirectoryCard::additional_emails` from `otherMails` plus the SMTP
/// half of `proxyAddresses`.
///
/// Order is deterministic and provider-driven: every `otherMails` entry in
/// server order, then every SMTP `proxyAddresses` entry in server order.
/// `otherMails` leads because it is the tenant-curated "other addresses"
/// list an admin typed, while `proxyAddresses` is the routing table Exchange
/// maintains, so the former is the more useful head of a truncated list.
///
/// De-duplication runs two comparisons, because the two source lists carry
/// different guarantees:
///
/// - UNIVERSAL, across everything: `address_fold_key`, which folds the
///   domain only and compares the local part as spelled. This is the safe
///   rule for `otherMails`, which can name an external system where the
///   local part really is case-sensitive.
/// - PROXY-ONLY, between `proxyAddresses` entries: whole-address ASCII
///   case-insensitive. Exchange refuses two proxy entries that differ only
///   by case, so a fold here can only ever collapse what the provider
///   already considers one address. That guarantee is about Exchange's own
///   proxy table and does not extend to `otherMails`.
///
/// A proxy entry that is suppressed still enters the proxy comparison set.
/// Otherwise "de-duplicate within proxies" would quietly become
/// "de-duplicate within EMITTED proxies", and a case variant of an entry
/// already covered by `otherMails` would survive.
///
/// `mail` versus the primary proxy entry gets its own explicit ASCII
/// case-insensitive comparison: the universal rule alone would leave
/// `mail = Ada@example.test` and `SMTP:ada@example.test` standing as two
/// entries for one mailbox. Only an entry that actually matches under that
/// comparison is suppressed - Graph documents guest accounts whose `SMTP:`
/// entry is NOT `mail`, so dropping every primary on the assumption would
/// lose a real address. That exception is scoped to the proxy list and does
/// not reach back into `otherMails`, which keeps a local-part variant of
/// the primary under the universal rule.
///
/// Folding is ASCII-only, and Unicode/IDNA equivalence is explicitly
/// outside the promise: ASCII folding is right for ASCII spellings
/// (punycode A-labels included), while general Unicode case folding is not
/// a correct substitute for IDNA processing, and half-done normalisation
/// would turn into address loss. Unexpected non-ASCII spellings are
/// preserved rather than folded.
///
/// The FIRST retained spelling wins - after surrounding whitespace is
/// trimmed; only the comparison is folded. The literal `mail` string can
/// never recur in `additional_emails`, though a local-part case VARIANT of
/// it legitimately can when `otherMails` names one.
fn directory_additional_emails(
    primary: &str,
    other_mails: Option<Vec<String>>,
    proxy_addresses: Option<Vec<String>>,
) -> Vec<String> {
    // Universal set, seeded with the primary so no list can restate it.
    let mut seen = vec![address_fold_key(primary)];
    // Proxy-only set, whole-address folded, fed by every proxy entry
    // considered - emitted or suppressed.
    let mut proxy_seen: Vec<String> = Vec::new();
    let mut out = Vec::new();
    let others = other_mails.unwrap_or_default();
    let proxies = proxy_addresses.unwrap_or_default();

    for candidate in others.iter().map(|mail| mail.trim()) {
        if candidate.is_empty() {
            continue;
        }
        let key = address_fold_key(candidate);
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);
        out.push(candidate.to_string());
    }

    for (kind, candidate) in proxies.iter().filter_map(|entry| smtp_proxy_address(entry)) {
        let proxy_key = candidate.to_ascii_lowercase();
        let key = address_fold_key(candidate);
        // The primary proxy is the same mailbox as `mail` only when the
        // values actually match; guest accounts are the documented case
        // where they do not.
        let restates_primary =
            kind == ProxyKind::Primary && candidate.eq_ignore_ascii_case(primary);
        let duplicate = restates_primary || proxy_seen.contains(&proxy_key) || seen.contains(&key);
        // Recorded even when suppressed, so the proxy-only fold sees the
        // whole proxy list rather than only its emitted part.
        if !proxy_seen.contains(&proxy_key) {
            proxy_seen.push(proxy_key);
        }
        if duplicate {
            continue;
        }
        seen.push(key);
        out.push(candidate.to_string());
    }
    out
}

/// Project one `/users` directory row into a `DirectoryCard`. Returns
/// `None` when `mail` is absent or empty (matching ratatoskr's mail-less
/// drop). `additional_emails` carries `otherMails` plus the SMTP
/// `proxyAddresses`, de-duplicated against `mail` - see
/// `directory_additional_emails`.
fn directory_user_to_card(user: GraphDirectoryUser) -> Option<DirectoryCard> {
    let email = user.mail.filter(|mail| !mail.is_empty())?;
    let additional_emails =
        directory_additional_emails(&email, user.other_mails, user.proxy_addresses);
    Some(DirectoryCard {
        email,
        display_name: user.display_name,
        additional_emails,
        phones: user.business_phones.unwrap_or_default(),
        company: user.company_name,
        title: user.job_title,
        department: user.department,
        provider: ProtocolKind::Graph,
    })
}

pub(crate) async fn get_page<T: serde::de::DeserializeOwned>(
    account: &GraphAccount,
    resource: Resource,
    url: &AdmittedUrl,
    operation: AccountOperation,
) -> Result<ODataCollection<T>, AccountError> {
    get_page_with_consistency(account, resource, url, false)
        .await
        .map_err(|error| into_error(error, operation))
}

/// Keep the provider error until directory search has decided whether the
/// initial advanced query is eligible for its one filter retry.
async fn get_page_with_consistency<T: serde::de::DeserializeOwned>(
    account: &GraphAccount,
    resource: Resource,
    url: &AdmittedUrl,
    eventual: bool,
) -> Result<ODataCollection<T>, crate::error::GraphError> {
    account
        .mailboxes
        .primary()
        .get_eventual(resource, url, eventual)
        .await
}

/// Admit a page's `@odata.nextLink` at receipt, before it is followed or
/// minted into the caller's cursor.
pub(crate) fn admit_next<T>(
    account: &GraphAccount,
    page: &ODataCollection<T>,
    operation: AccountOperation,
) -> Result<Option<AdmittedUrl>, AccountError> {
    account
        .mailboxes
        .primary()
        .admit_next(page.next_link.as_ref())
        .map_err(|error| into_error(error, operation))
}

/// A list surface's `next_cursor`: its tagged, admitted link.
pub(crate) fn link_cursor(
    account: &GraphAccount,
    next: Option<AdmittedUrl>,
    operation: AccountOperation,
) -> Option<bifrost_types::PageCursor> {
    next.map(|next| crate::paging::encode_cursor(&account.page_owner, operation, &next.as_str()))
}

/// Decode a caller's tagged link cursor; a refusal is the caller's malformed
/// input.
pub(crate) fn decode_link_cursor(
    account: &GraphAccount,
    page_cursor: Option<bifrost_types::PageCursor>,
    operation: AccountOperation,
) -> Result<Option<AdmittedUrl>, AccountError> {
    crate::paging::decode_link_cursor(
        account.mailboxes.primary(),
        &account.page_owner,
        page_cursor,
        operation,
    )
    .map_err(|detail| {
        AccountError::invalid_page_cursor(operation, bifrost_types::Protocol::Graph, detail)
    })
}

fn decode_paged_cursor(
    account: &GraphAccount,
    page_cursor: Option<bifrost_types::PageCursor>,
    operation: AccountOperation,
) -> Result<Option<(AdmittedUrl, usize)>, AccountError> {
    crate::paging::decode_paged_cursor(
        account.mailboxes.primary(),
        &account.page_owner,
        page_cursor,
        operation,
    )
    .map_err(|detail| {
        AccountError::invalid_page_cursor(operation, bifrost_types::Protocol::Graph, detail)
    })
}

fn contacts_url(account: &GraphAccount, address_book: Option<&AddressBookId>, top: u32) -> String {
    let prefix = account.mailboxes.primary().api_path_prefix();
    contacts_path(&prefix, address_book, top)
}

fn contact_search_url(
    account: &GraphAccount,
    address_book: Option<&AddressBookId>,
    query: &str,
    top: u32,
) -> String {
    let prefix = account.mailboxes.primary().api_path_prefix();
    contact_search_path(&prefix, address_book, query, top)
}

fn contacts_path(prefix: &str, address_book: Option<&AddressBookId>, top: u32) -> String {
    match address_book.map(|id| id.0.as_str()) {
        Some(DEFAULT_CONTACTS_ID) | None => {
            format!("{prefix}/contacts?$select={CONTACT_READ_SELECT}&$top={top}")
        }
        Some(folder) => {
            let encoded = bifrost_net::url::encode_path_component(folder);
            format!(
                "{prefix}/contactFolders/{encoded}/contacts?$select={CONTACT_READ_SELECT}&$top={top}"
            )
        }
    }
}

fn contact_search_path(
    prefix: &str,
    address_book: Option<&AddressBookId>,
    query: &str,
    top: u32,
) -> String {
    let base = contacts_path(prefix, address_book, top);
    let trimmed = query.trim();
    if !is_exact_email_query(trimmed) {
        return base;
    }
    let escaped = trimmed.replace('\'', "''");
    let filter = format!("emailAddresses/any(a:a/address eq '{escaped}')");
    format!(
        "{base}&$filter={}",
        bifrost_net::url::encode_query_value(&filter)
    )
}

fn is_exact_email_query(query: &str) -> bool {
    !query.is_empty() && query.contains('@') && !query.chars().any(char::is_whitespace)
}

/// Resolve the Graph `$top` page size from a caller `limit`, capped at the
/// provider ceiling. Both callers answer a zero limit before any request, so
/// the floor at 1 only keeps this function total: `$top=0` is never sent.
fn top_for_limit(limit: Option<u32>, ceiling: u32) -> u32 {
    limit.unwrap_or(250).clamp(1, ceiling)
}

fn create_url(account: &GraphAccount, address_book: Option<&AddressBookId>) -> String {
    let prefix = account.mailboxes.primary().api_path_prefix();
    match address_book.map(|id| id.0.as_str()) {
        Some(DEFAULT_CONTACTS_ID) | None => format!("{prefix}/contacts"),
        Some(folder) => {
            let encoded = bifrost_net::url::encode_path_component(folder);
            format!("{prefix}/contactFolders/{encoded}/contacts")
        }
    }
}

fn folder_to_address_book(folder: GraphContactFolder) -> AddressBook {
    AddressBook {
        id: AddressBookId(folder.id.clone()),
        native_id: folder.id.clone(),
        name: folder.display_name.unwrap_or(folder.id.clone()),
        provenance: ContactProvenance {
            provider: ProtocolKind::Graph,
            native: folder.id,
            address_book_native: None,
        },
        corpus: ContactCorpus::Main,
        is_default: false,
        can_create_contacts: true,
        can_update_contacts: true,
        can_delete_contacts: true,
    }
}

fn contact_from_graph(contact: GraphContact) -> ContactCard {
    let addresses = graph_addresses(&contact);
    let mut phones = contact
        .business_phones
        .unwrap_or_default()
        .into_iter()
        .filter(|value| !value.is_empty())
        .map(|value| ContactPhone {
            value,
            kind: Some("business".to_string()),
            is_primary: false,
        })
        .collect::<Vec<_>>();
    phones.extend(
        contact
            .home_phones
            .unwrap_or_default()
            .into_iter()
            .filter(|value| !value.is_empty())
            .map(|value| ContactPhone {
                value,
                kind: Some("home".to_string()),
                is_primary: false,
            }),
    );
    if let Some(mobile) = contact.mobile_phone.filter(|value| !value.is_empty()) {
        phones.push(ContactPhone {
            value: mobile,
            kind: Some("mobile".to_string()),
            // Graph has no primary flag on any phone, so none is claimed:
            // a lone number is not a stated preference, and the write
            // doors refuse a primary flag they cannot store. A card cached
            // from before this projection may still carry `true` on a lone
            // mobile; writing it back is refused until the card is re-read.
            is_primary: false,
        });
    }
    ContactCard {
        id: ContactId(contact.id.clone()),
        address_book_id: contact.parent_folder_id.clone().map(AddressBookId),
        native_id: contact.id.clone(),
        version: contact.etag.map(|tag| {
            bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::Contact,
                tag,
            )
        }),
        provenance: ContactProvenance {
            provider: ProtocolKind::Graph,
            native: contact.id,
            address_book_native: contact.parent_folder_id,
        },
        // Graph has no auto-collected corpus; every contact is personal.
        corpus: ContactCorpus::Main,
        display_name: contact.display_name,
        emails: contact
            .email_addresses
            .unwrap_or_default()
            .into_iter()
            .filter_map(|email| {
                Some(ContactEmail {
                    value: email.address?,
                    // ACCEPTED CONFLATION. `ContactEmail.kind` is a type
                    // label ("work", "home"); Graph's `emailAddress.name`
                    // is a display name for the address. Graph's contact
                    // schema carries no per-address type at all, so there is
                    // nothing better to map onto, and the alternative -
                    // dropping `kind` on the Graph backend - would lose the
                    // only per-address string the provider round-trips.
                    // The round trip IS consistent (`graph_contact_from_*`
                    // writes `kind` straight back into `name`, so nothing is
                    // lost or rewritten), it is only semantically wrong: a
                    // consumer must not read a Graph contact's `kind` as a
                    // type label, and a `kind` written here surfaces as the
                    // display name in Outlook. Revisit only if Graph grows a
                    // typed address field.
                    kind: email.name,
                    is_primary: false,
                })
            })
            .collect(),
        phones,
        // Outlook cards can carry a title independently of their company.
        organizations: match (contact.company_name, contact.job_title) {
            (None, None) => Vec::new(),
            (name, title) => vec![ContactOrganization {
                name: name.unwrap_or_default(),
                title,
            }],
        },
        addresses,
        notes: contact.personal_notes,
        photo_url: None,
        photo: bifrost_types::ContactPhotoState::NotRead,
    }
}

/// Graph's three phone properties. A phone `kind` maps here only when the
/// slot means the same thing: unlabelled defaults to business (Outlook's
/// first phone), `work` is business, `home` and `mobile` are themselves.
/// Any other label (`fax`, `pager`, `other`, ...) has no Graph property, and
/// filing it under business would hand back a number whose meaning changed,
/// so it is a violation, not a relabel.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PhoneSlot {
    Business,
    Home,
    Mobile,
}

fn phone_slot(kind: Option<&str>) -> Option<PhoneSlot> {
    match kind {
        None | Some("business" | "work") => Some(PhoneSlot::Business),
        Some("home") => Some(PhoneSlot::Home),
        Some("mobile") => Some(PhoneSlot::Mobile),
        Some(_) => None,
    }
}

/// Graph's three single-valued address properties. Unlabelled defaults to
/// `otherAddress`, as does `other`; `work` / `business` is
/// `businessAddress`. Any other label is a violation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AddressSlot {
    Home,
    Business,
    Other,
}

fn address_slot(kind: Option<&str>) -> Option<AddressSlot> {
    match kind {
        Some("home") => Some(AddressSlot::Home),
        Some("work" | "business") => Some(AddressSlot::Business),
        None | Some("other") => Some(AddressSlot::Other),
        Some(_) => None,
    }
}

fn map_emails(
    emails: &[ContactEmail],
    violations: &mut Vec<bifrost_types::FieldViolation>,
) -> Vec<GraphContactEmail> {
    primary_violation(
        bifrost_types::PayloadField::Emails,
        emails.iter().map(|email| email.is_primary),
        violations,
    );
    emails
        .iter()
        .map(|email| GraphContactEmail {
            // The outbound half of the accepted `kind` <-> `name` conflation
            // documented at the inbound projection in `contact_from_graph`.
            name: email.kind.clone(),
            address: Some(email.value.clone()),
        })
        .collect()
}

fn map_phones(
    phones: &[ContactPhone],
    violations: &mut Vec<bifrost_types::FieldViolation>,
) -> PhoneBuckets {
    use bifrost_types::{FieldConstraint, FieldViolation, PayloadField};
    primary_violation(
        PayloadField::Phones,
        phones.iter().map(|phone| phone.is_primary),
        violations,
    );
    let mut unlabelled = Vec::new();
    let (mut business, mut home, mut mobile) = (Vec::new(), Vec::new(), Vec::new());
    for (index, phone) in phones.iter().enumerate() {
        match phone_slot(phone.kind.as_deref()) {
            Some(PhoneSlot::Business) => business.push(phone.value.clone()),
            Some(PhoneSlot::Home) => home.push(phone.value.clone()),
            Some(PhoneSlot::Mobile) => mobile.push((index, phone.value.clone())),
            None => unlabelled.push(index),
        }
    }
    if !unlabelled.is_empty() {
        violations.push(FieldViolation::items(
            PayloadField::Phones,
            unlabelled,
            FieldConstraint::LabelUnsupported,
        ));
    }
    if mobile.len() > 1 {
        violations.push(FieldViolation::items(
            PayloadField::Phones,
            mobile.iter().map(|(index, _)| *index).collect(),
            FieldConstraint::MaxItems {
                slot: Some(bifrost_types::ContactSlot::MobilePhone),
                max: 1,
            },
        ));
    }
    (
        business,
        home,
        mobile.into_iter().next().map(|(_, value)| value),
    )
}

type AddressBuckets = (
    Option<GraphPhysicalAddress>,
    Option<GraphPhysicalAddress>,
    Option<GraphPhysicalAddress>,
);

fn map_addresses(
    addresses: &[ContactAddress],
    violations: &mut Vec<bifrost_types::FieldViolation>,
) -> AddressBuckets {
    use bifrost_types::{ContactSlot, FieldConstraint, FieldViolation, PayloadField};
    primary_violation(
        PayloadField::Addresses,
        addresses.iter().map(|address| address.is_primary),
        violations,
    );
    let formatted: Vec<usize> = addresses
        .iter()
        .enumerate()
        .filter(|(_, address)| address.formatted.is_some())
        .map(|(index, _)| index)
        .collect();
    if !formatted.is_empty() {
        violations.push(FieldViolation::items(
            PayloadField::Addresses,
            formatted,
            FieldConstraint::FormattedUnsupported,
        ));
    }
    let mut unlabelled = Vec::new();
    let mut slots: [(AddressSlot, ContactSlot, Vec<usize>); 3] = [
        (AddressSlot::Home, ContactSlot::HomeAddress, Vec::new()),
        (
            AddressSlot::Business,
            ContactSlot::BusinessAddress,
            Vec::new(),
        ),
        (AddressSlot::Other, ContactSlot::OtherAddress, Vec::new()),
    ];
    for (index, address) in addresses.iter().enumerate() {
        match address_slot(address.kind.as_deref()) {
            Some(slot) => {
                if let Some((_, _, members)) = slots.iter_mut().find(|(s, _, _)| *s == slot) {
                    members.push(index);
                }
            }
            None => unlabelled.push(index),
        }
    }
    if !unlabelled.is_empty() {
        violations.push(FieldViolation::items(
            PayloadField::Addresses,
            unlabelled,
            FieldConstraint::LabelUnsupported,
        ));
    }
    for (_, contact_slot, members) in &slots {
        if members.len() > 1 {
            violations.push(FieldViolation::items(
                PayloadField::Addresses,
                members.clone(),
                FieldConstraint::MaxItems {
                    slot: Some(*contact_slot),
                    max: 1,
                },
            ));
        }
    }
    let first = |slot: usize| {
        slots[slot]
            .2
            .first()
            .map(|index| graph_address(&addresses[*index]))
    };
    (first(0), first(1), first(2))
}

fn map_organizations(
    organizations: &[ContactOrganization],
    violations: &mut Vec<bifrost_types::FieldViolation>,
) -> Option<ContactOrganization> {
    if organizations.len() > 1 {
        violations.push(bifrost_types::FieldViolation::items(
            bifrost_types::PayloadField::Organizations,
            (0..organizations.len()).collect(),
            bifrost_types::FieldConstraint::MaxItems { slot: None, max: 1 },
        ));
    }
    organizations.first().cloned()
}

/// Graph has no primary flag on contact emails, phones or addresses, so an
/// explicit preference cannot be stored. The order of `emailAddresses` is
/// not documented as a primacy carrier either, and the reader never claims
/// one, so writing primary-first would only fake a round trip.
fn primary_violation(
    field: bifrost_types::PayloadField,
    flags: impl Iterator<Item = bool>,
    violations: &mut Vec<bifrost_types::FieldViolation>,
) {
    let primary: Vec<usize> = flags
        .enumerate()
        .filter(|(_, is_primary)| *is_primary)
        .map(|(index, _)| index)
        .collect();
    if !primary.is_empty() {
        violations.push(bifrost_types::FieldViolation::items(
            field,
            primary,
            bifrost_types::FieldConstraint::PrimaryUnsupported,
        ));
    }
}

/// The repeated contact fields mapped onto Graph's properties, or the
/// reasons they cannot be. One mapper serves create and patch, so the two
/// write doors store and refuse exactly the same things. A `None`
/// collection maps to `None`: untouched on a patch, empty on a create.
///
/// Graph holds one mobile phone, one address per slot, one organization,
/// and has no carrier for an `is_primary` preference or an address's free
/// `formatted` text. The contract is that a write is never acknowledged
/// with part of it unwritten, so each of these is a `FieldViolation`
/// naming the submitted positions, and the write is refused whole before
/// any I/O. A card read from Graph never trips them: the reader emits
/// only labels these slots accept, at most one value per slot, no
/// `formatted`, and no primary flag.
fn map_graph_fields(
    emails: Option<&[ContactEmail]>,
    phones: Option<&[ContactPhone]>,
    organizations: Option<&[ContactOrganization]>,
    addresses: Option<&[ContactAddress]>,
    violations: &mut Vec<bifrost_types::FieldViolation>,
) -> MappedFields {
    MappedFields {
        emails: emails.map(|emails| map_emails(emails, violations)),
        phones: phones.map(|phones| map_phones(phones, violations)),
        organization: organizations.map(|orgs| map_organizations(orgs, violations)),
        addresses: addresses.map(|addresses| map_addresses(addresses, violations)),
    }
}

type PhoneBuckets = (Vec<String>, Vec<String>, Option<String>);

/// `map_graph_fields`'s output; each `None` is a collection the payload
/// did not carry.
struct MappedFields {
    emails: Option<Vec<GraphContactEmail>>,
    phones: Option<PhoneBuckets>,
    organization: Option<Option<ContactOrganization>>,
    addresses: Option<AddressBuckets>,
}

/// Graph's documented contact-photo upload accepts JPEG up to 4 MB.
const GRAPH_PHOTO_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Checks the photo for the upload leg, by its JPEG start-of-image
/// signature. A signature check rejects obvious non-JPEGs before any write;
/// a truncated JPEG can still be refused by Graph after earlier legs
/// committed, which the partial-commit record reports.
fn check_photo(
    photo: &bifrost_types::ContactPhoto,
    violations: &mut Vec<bifrost_types::FieldViolation>,
) {
    use bifrost_types::{FieldConstraint, FieldViolation, PayloadField};
    if !photo.data.starts_with(&[0xFF, 0xD8, 0xFF]) {
        violations.push(FieldViolation::field(
            PayloadField::Photo,
            FieldConstraint::MediaType(crate::client::JPEG_CONTENT_TYPE),
        ));
    }
    if u64::try_from(photo.data.len()).unwrap_or(u64::MAX) > GRAPH_PHOTO_MAX_BYTES {
        violations.push(FieldViolation::field(
            PayloadField::Photo,
            FieldConstraint::MaxBytes(GRAPH_PHOTO_MAX_BYTES),
        ));
    }
}

fn graph_contact_from_create(
    contact: &ContactCreate,
) -> Result<GraphContactPatch, Vec<bifrost_types::FieldViolation>> {
    let mut violations = Vec::new();
    // Graph has no URL-addressed contact photo, so a create naming one
    // would land a contact without the photo the user set.
    if contact.photo_url.is_some() {
        violations.push(bifrost_types::FieldViolation::field(
            bifrost_types::PayloadField::PhotoUrl,
            bifrost_types::FieldConstraint::Unwritable,
        ));
    }
    let MappedFields {
        emails,
        phones,
        organization,
        addresses,
    } = map_graph_fields(
        Some(&contact.emails),
        Some(&contact.phones),
        Some(&contact.organizations),
        Some(&contact.addresses),
        &mut violations,
    );
    if !violations.is_empty() {
        return Err(violations);
    }
    let (business_phones, home_phones, mobile_phone) = phones.unwrap_or_default();
    let (home_address, business_address, other_address) = addresses.unwrap_or_default();
    let organization = organization.flatten();
    Ok(GraphContactPatch {
        display_name: contact.display_name.clone(),
        email_addresses: emails.filter(|emails| !emails.is_empty()),
        business_phones: (!business_phones.is_empty()).then_some(business_phones),
        home_phones: (!home_phones.is_empty()).then_some(home_phones),
        mobile_phone,
        home_address,
        business_address,
        other_address,
        company_name: organization
            .as_ref()
            .filter(|org| !org.name.is_empty())
            .map(|org| org.name.clone()),
        job_title: organization.and_then(|org| org.title),
        personal_notes: contact.notes.clone(),
    })
}

fn graph_addresses(contact: &GraphContact) -> Vec<ContactAddress> {
    [
        ("home", contact.home_address.as_ref()),
        ("work", contact.business_address.as_ref()),
        ("other", contact.other_address.as_ref()),
    ]
    .into_iter()
    .filter_map(|(kind, address)| {
        let address = address?;
        Some(ContactAddress {
            kind: Some(kind.to_string()),
            formatted: None,
            street: address
                .street
                .as_deref()
                .map(|street| street.lines().map(ToString::to_string).collect())
                .unwrap_or_default(),
            locality: address.city.clone(),
            region: address.state.clone(),
            postal_code: address.postal_code.clone(),
            country: address.country_or_region.clone(),
            is_primary: false,
        })
    })
    .collect()
}

fn graph_address(address: &ContactAddress) -> GraphPhysicalAddress {
    GraphPhysicalAddress {
        street: (!address.street.is_empty()).then(|| address.street.join("\n")),
        city: address.locality.clone(),
        state: address.region.clone(),
        postal_code: address.postal_code.clone(),
        country_or_region: address.country.clone(),
    }
}

/// Build a sparse Graph PATCH body from a `ContactPatch`.
///
/// Graph PATCH leaves omitted properties untouched. A `None` field on
/// the patch is omitted; a `Some(None)` scalar clear emits JSON `null`
/// so the server actually drops the old value; a present repeated field
/// replaces the corresponding Graph property (or properties) wholesale,
/// emitting `null` / `[]` for buckets the new collection leaves empty.
///
/// Also validates the photo actions, so one pass yields every violation:
/// `photo_url` has no Graph carrier (set and clear both `Unwritable`), a
/// raw photo can be uploaded but not removed (`ClearUnsupported`; Graph
/// documents photo deletion for users and groups, not contacts), must be a
/// JPEG within the upload limit, and cannot ride a caller version (the
/// photo PUT has no documented `If-Match`). Returns the field body and the
/// JPEG bytes for the photo leg.
fn graph_contact_from_patch(
    patch: &ContactPatch,
) -> Result<(GraphContactPatchBody, Option<Vec<u8>>), Vec<bifrost_types::FieldViolation>> {
    use bifrost_types::{FieldConstraint, FieldViolation, PayloadField};
    let mut violations = Vec::new();
    // A reader's `photo_url: None` is not a clear: callers leave the patch
    // field omitted unless they mean one.
    if patch.photo_url.is_some() {
        violations.push(FieldViolation::field(
            PayloadField::PhotoUrl,
            FieldConstraint::Unwritable,
        ));
    }
    let photo = match &patch.photo {
        None => None,
        Some(None) => {
            violations.push(FieldViolation::field(
                PayloadField::Photo,
                FieldConstraint::ClearUnsupported,
            ));
            None
        }
        Some(Some(photo)) => {
            check_photo(photo, &mut violations);
            if patch.expected_version.is_some() {
                violations.push(FieldViolation::field(
                    PayloadField::Photo,
                    FieldConstraint::ExclusiveWith(PayloadField::ExpectedVersion),
                ));
            }
            Some(photo.data.clone())
        }
    };
    let MappedFields {
        emails,
        phones,
        organization,
        addresses,
    } = map_graph_fields(
        patch.emails.as_deref(),
        patch.phones.as_deref(),
        patch.organizations.as_deref(),
        patch.addresses.as_deref(),
        &mut violations,
    );
    if !violations.is_empty() {
        return Err(violations);
    }
    let mut body = GraphContactPatchBody::default();
    if let Some(display_name) = &patch.display_name {
        body.display_name = Some(scalar_or_null(display_name.clone()));
    }
    if let Some(notes) = &patch.notes {
        body.personal_notes = Some(scalar_or_null(notes.clone()));
    }
    if let Some(emails) = emails {
        body.email_addresses = Some(json!(emails));
    }
    if let Some((business, home, mobile)) = phones {
        body.business_phones = Some(json!(business));
        body.home_phones = Some(json!(home));
        body.mobile_phone = Some(scalar_or_null(mobile));
    }
    if let Some(organization) = organization {
        body.company_name = Some(scalar_or_null(
            organization
                .as_ref()
                .filter(|org| !org.name.is_empty())
                .map(|org| org.name.clone()),
        ));
        body.job_title = Some(scalar_or_null(organization.and_then(|org| org.title)));
    }
    if let Some((home, business, other)) = addresses {
        let bucket = |address: Option<GraphPhysicalAddress>| {
            address.map_or(Value::Null, |address| json!(address))
        };
        body.home_address = Some(bucket(home));
        body.business_address = Some(bucket(business));
        body.other_address = Some(bucket(other));
    }
    Ok((body, photo))
}

fn scalar_or_null(value: Option<String>) -> Value {
    value.map(Value::String).unwrap_or(Value::Null)
}

fn contact_matches(contact: &ContactCard, needle: &str) -> bool {
    needle.is_empty()
        || contact
            .display_name
            .as_deref()
            .is_some_and(|value| contains(value, needle))
        || contact
            .emails
            .iter()
            .any(|email| contains(&email.value, needle))
        || contact
            .phones
            .iter()
            .any(|phone| contains(&phone.value, needle))
        || contact.organizations.iter().any(|org| {
            contains(&org.name, needle)
                || org
                    .title
                    .as_deref()
                    .is_some_and(|title| contains(title, needle))
        })
        || contact.addresses.iter().any(|address| {
            address
                .formatted
                .as_deref()
                .is_some_and(|value| contains(value, needle))
                || address.street.iter().any(|value| contains(value, needle))
                || address
                    .locality
                    .as_deref()
                    .is_some_and(|value| contains(value, needle))
                || address
                    .region
                    .as_deref()
                    .is_some_and(|value| contains(value, needle))
                || address
                    .postal_code
                    .as_deref()
                    .is_some_and(|value| contains(value, needle))
                || address
                    .country
                    .as_deref()
                    .is_some_and(|value| contains(value, needle))
        })
}

fn contains(value: &str, needle: &str) -> bool {
    value.to_ascii_lowercase().contains(needle)
}

fn into_error(error: crate::error::GraphError, operation: AccountOperation) -> AccountError {
    graph_error::into_account_error(error, GraphErrorContext::graph(operation))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphContactFolder {
    id: String,
    display_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphDirectoryUser {
    display_name: Option<String>,
    mail: Option<String>,
    other_mails: Option<Vec<String>>,
    proxy_addresses: Option<Vec<String>>,
    business_phones: Option<Vec<String>>,
    company_name: Option<String>,
    job_title: Option<String>,
    department: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GraphContact {
    id: String,
    #[serde(rename = "@odata.etag")]
    etag: Option<String>,
    display_name: Option<String>,
    email_addresses: Option<Vec<GraphContactEmail>>,
    business_phones: Option<Vec<String>>,
    home_phones: Option<Vec<String>>,
    mobile_phone: Option<String>,
    home_address: Option<GraphPhysicalAddress>,
    business_address: Option<GraphPhysicalAddress>,
    other_address: Option<GraphPhysicalAddress>,
    company_name: Option<String>,
    job_title: Option<String>,
    personal_notes: Option<String>,
    parent_folder_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct GraphContactEmail {
    name: Option<String>,
    address: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct GraphPhysicalAddress {
    street: Option<String>,
    city: Option<String>,
    state: Option<String>,
    postal_code: Option<String>,
    country_or_region: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct GraphContactPatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    email_addresses: Option<Vec<GraphContactEmail>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    business_phones: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    home_phones: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mobile_phone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    home_address: Option<GraphPhysicalAddress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    business_address: Option<GraphPhysicalAddress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    other_address: Option<GraphPhysicalAddress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    company_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    personal_notes: Option<String>,
}

/// Sparse PATCH body for contact updates.
///
/// Distinct from `GraphContactPatch` (used on create) because update
/// must express scalar clears as JSON `null`. `None` omits the property
/// from the PATCH (untouched); `Some(Value::Null)` clears it on the
/// server; any other `Some` sets it.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct GraphContactPatchBody {
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    email_addresses: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    business_phones: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    home_phones: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mobile_phone: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    home_address: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    business_address: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    other_address: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    company_name: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job_title: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    personal_notes: Option<Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn malformed_public_item_reads_are_refused_before_io() {
        for tail in ["folder", "folder\u{1e}", "\u{1e}item"] {
            let client = crate::client::GraphClient::new("token");
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            let error = get(account, ContactId(format!("public-contacts\u{1e}{tail}")))
                .await
                .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed,
                )
            );
            assert!(client.take_rest_requests().is_empty());
        }
    }

    #[test]
    fn top_for_limit_floors_zero_to_one() {
        // limit=Some(0) must not produce $top=0, even though both callers
        // answer a zero limit before building a URL.
        assert_eq!(top_for_limit(Some(0), 250), 1);
        assert_eq!(top_for_limit(Some(10), 250), 10);
        assert_eq!(top_for_limit(Some(9999), 250), 250);
        assert_eq!(top_for_limit(None, 999), 250);
    }

    #[tokio::test]
    async fn caller_contact_update_version_requires_advertised_guard() {
        for concurrency in [
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::NONE,
            ),
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::EVENT_UPDATE,
            ),
        ] {
            let client = crate::client::GraphClient::new("token");
            let mut account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            account.capabilities.mutation.concurrency = concurrency;
            client.script_rest([crate::client::ScriptedRestResponse::empty(
                reqwest::StatusCode::NO_CONTENT,
            )]);
            let error = update(
                account,
                ContactId("one".into()),
                ContactPatch {
                    expected_version: Some(bifrost_types::ServerVersion::etag(
                        bifrost_types::Protocol::Graph,
                        bifrost_types::ObjectType::Contact,
                        "W/\"stale\"",
                    )),
                    display_name: Some(Some("changed".into())),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactUpdate)
            );
            assert!(client.take_rest_requests().is_empty());
        }
    }

    #[tokio::test]
    async fn caller_contact_delete_version_requires_advertised_guard() {
        let client = crate::client::GraphClient::new("token");
        let mut account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        account.capabilities.mutation.concurrency =
            bifrost_types::MutationConcurrency::ExpectedVersion(
                bifrost_types::VersionedDoors::NONE,
            );
        client.script_rest([crate::client::ScriptedRestResponse::empty(
            reqwest::StatusCode::NO_CONTENT,
        )]);
        let error = delete_if_version(
            account,
            ContactId("one".into()),
            Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::Contact,
                "W/\"stale\"",
            )),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactDelete)
        );
        assert!(client.take_rest_requests().is_empty());
    }

    #[tokio::test]
    async fn caller_contact_delete_version_reaches_the_wire_without_a_read() {
        use bifrost_types::Account;

        for expected in [Some("W/\"stale\""), None] {
            let client = crate::client::GraphClient::new("token");
            let account = GraphAccount::new_for_tests(
                client.clone(),
                super::super::PushMode::GraphSubscriptions,
            );
            if expected.is_none() {
                client.script_rest([
                    crate::client::ScriptedRestResponse::json(
                        reqwest::StatusCode::OK,
                        serde_json::json!({"id": "one", "@odata.etag": "W/\"fresh\"", "changeKey": "fresh"}),
                    ),
                    crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
                ]);
            } else {
                client.script_rest([crate::client::ScriptedRestResponse::empty(
                    reqwest::StatusCode::PRECONDITION_FAILED,
                )]);
            }
            let result = account
                .contact_delete_if_version(
                    ContactId("one".into()),
                    expected.map(|value| {
                        bifrost_types::ServerVersion::etag(
                            bifrost_types::Protocol::Graph,
                            bifrost_types::ObjectType::Contact,
                            value,
                        )
                    }),
                )
                .await;
            if expected.is_some() {
                assert_eq!(
                    *result.unwrap_err().kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                );
            } else {
                result.expect("absent version preserves the immediate-read delete");
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), if expected.is_some() { 1 } else { 2 });
            let write = requests.last().unwrap();
            assert_eq!(write.method, "DELETE");
            assert_eq!(write.if_match.as_deref(), expected.or(Some("W/\"fresh\"")));
        }
    }

    /// A page can over-deliver: Graph returns `$top` rows and several of
    /// them match, so the limit is reached PART WAY through a page. The
    /// walk used to hand back the page's `@odata.nextLink`, silently
    /// dropping every later match in the page it had already read. The
    /// resume cursor must point back INTO that page and the second call
    /// must return the matches the first one stopped short of.
    #[tokio::test]
    async fn a_search_resumes_inside_an_over_delivered_page_without_losing_matches() {
        fn row(id: &str) -> serde_json::Value {
            serde_json::json!({ "id": id, "displayName": "Ada Match" })
        }
        let page = serde_json::json!({
            "value": [row("c1"), row("c2"), row("c3")],
            "@odata.nextLink": "https://graph.microsoft.com/v1.0/next"
        });
        let client = crate::client::GraphClient::new("token");
        client.script_rest([
            crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, page.clone()),
            crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, page),
        ]);
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);

        let first = search(
            account.clone(),
            ContactSearchRequest {
                limit: Some(1),
                ..ContactSearchRequest::new("ada")
            },
        )
        .await
        .expect("first page");
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].id.0, "c1");
        let cursor = first.next_cursor.expect("two matches remain in this page");

        let second = search(
            account,
            ContactSearchRequest {
                limit: Some(1),
                page_cursor: Some(cursor),
                ..ContactSearchRequest::new("ada")
            },
        )
        .await
        .expect("second page");
        assert_eq!(
            second.items[0].id.0, "c2",
            "the resume picks up the match the first call stopped before, \
             not the first row of the NEXT page"
        );
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].url, requests[1].url,
            "the resume re-reads the same page rather than following nextLink"
        );
    }

    fn test_account() -> (crate::client::GraphClient, GraphAccount) {
        let client = crate::client::GraphClient::new("token");
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        (client, account)
    }

    #[tokio::test]
    async fn caller_contact_version_is_used_without_a_fresh_read() {
        for expected in [Some("W/\"stale\""), None] {
            let (client, account) = test_account();
            let status = if expected.is_some() {
                reqwest::StatusCode::PRECONDITION_FAILED
            } else {
                reqwest::StatusCode::NO_CONTENT
            };
            if expected.is_none() {
                client.script_rest([
                    crate::client::ScriptedRestResponse::json(
                        reqwest::StatusCode::OK,
                        serde_json::json!({"id": "contact-1", "@odata.etag": "W/\"fresh\""}),
                    ),
                    crate::client::ScriptedRestResponse::empty(status),
                ]);
            } else {
                client.script_rest([crate::client::ScriptedRestResponse::empty(status)]);
            }
            let result = update(
                account,
                ContactId("contact-1".into()),
                ContactPatch {
                    expected_version: expected.map(|etag| {
                        bifrost_types::ServerVersion::etag(
                            bifrost_types::Protocol::Graph,
                            bifrost_types::ObjectType::Contact,
                            etag,
                        )
                    }),
                    display_name: Some(Some("Ada".into())),
                    ..Default::default()
                },
            )
            .await;
            if expected.is_some() {
                assert_eq!(
                    *result.unwrap_err().kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                );
            } else {
                let _ = result.expect("an absent version keeps ordinary writes working");
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), if expected.is_some() { 1 } else { 2 });
            let write = requests.last().unwrap();
            assert_eq!(write.method, "PATCH");
            assert_eq!(write.if_match.as_deref(), expected.or(Some("W/\"fresh\"")));
        }
    }

    fn source_read(parent: &str) -> crate::client::ScriptedRestResponse {
        crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({"id": "contact-1", "@odata.etag": "W/\"read\"", "parentFolderId": parent}),
        )
    }

    fn move_answer(parent: &str) -> crate::client::ScriptedRestResponse {
        crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({"id": "contact-2", "@odata.etag": "W/\"moved\"", "parentFolderId": parent}),
        )
    }

    fn move_patch(display_name: Option<&str>) -> ContactPatch {
        ContactPatch {
            address_book_id: Some(AddressBookId("folder-2".into())),
            display_name: display_name.map(|name| Some(name.to_string())),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn create_with_a_photo_url_is_refused_before_io() {
        let (client, account) = test_account();
        let error = create(
            account,
            ContactCreate {
                display_name: Some("Ada".into()),
                photo_url: Some("https://example.test/a.jpg".into()),
                ..ContactCreate::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactCreate)
        );
        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::DataRepresentation)
        );
        assert_eq!(
            error.field_violations(),
            [FieldViolation::field(
                PayloadField::PhotoUrl,
                FieldConstraint::Unwritable
            )]
        );
        assert!(client.take_rest_requests().is_empty());
    }

    /// The create preview answers what the create would refuse, destination
    /// first, and a storable payload passes without a single request.
    #[tokio::test]
    async fn create_preflight_answers_the_create_refusal_without_io() {
        use bifrost_types::Account as _;
        let (client, account) = test_account();
        account
            .contact_create_preflight(ContactCreate {
                display_name: Some("Ada".into()),
                phones: vec![phone("+1 555 0100", Some("home"), false)],
                ..ContactCreate::default()
            })
            .await
            .expect("a storable payload previews clean");
        assert!(client.take_rest_requests().is_empty(), "no write was made");

        let unstorable = ContactCreate {
            photo_url: Some("https://example.test/a.jpg".into()),
            ..ContactCreate::default()
        };
        let previewed = account
            .contact_create_preflight(unstorable.clone())
            .await
            .expect_err("the preview names the refusal");
        let created = create(account.clone(), unstorable.clone())
            .await
            .expect_err("the create refuses the same way");
        assert_eq!(previewed.kind(), created.kind());
        assert_eq!(previewed.field_violations(), created.field_violations());
        assert_eq!(
            previewed.field_violations(),
            [FieldViolation::field(
                PayloadField::PhotoUrl,
                FieldConstraint::Unwritable
            )]
        );

        let public = account
            .contact_create_preflight(ContactCreate {
                address_book_id: Some(super::super::foreign::public_address_book("folder-1")),
                ..unstorable
            })
            .await
            .expect_err("a read-only book is refused first");
        assert_eq!(
            public.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::ContainerKind)
        );
        assert!(public.field_violations().is_empty());
        assert!(client.take_rest_requests().is_empty());
    }

    use bifrost_types::{ContactSlot, FieldConstraint, FieldViolation, PayloadField};

    fn phone(value: &str, kind: Option<&str>, is_primary: bool) -> ContactPhone {
        ContactPhone {
            value: value.into(),
            kind: kind.map(str::to_string),
            is_primary,
        }
    }

    fn address(kind: Option<&str>, formatted: Option<&str>) -> ContactAddress {
        ContactAddress {
            kind: kind.map(str::to_string),
            formatted: formatted.map(str::to_string),
            street: vec!["1 Example St".into()],
            locality: Some("London".into()),
            region: None,
            postal_code: None,
            country: None,
            is_primary: false,
        }
    }

    fn org(name: &str) -> ContactOrganization {
        ContactOrganization {
            name: name.into(),
            title: None,
        }
    }

    /// A create carrying values Graph's single-valued properties cannot
    /// hold is refused whole before any I/O, and the refusal names every
    /// violation at its submitted positions in one pass.
    #[tokio::test]
    async fn create_refuses_every_value_graph_cannot_store() {
        let (client, account) = test_account();
        let error = create(
            account,
            ContactCreate {
                emails: vec![ContactEmail {
                    value: "ada@example.test".into(),
                    kind: None,
                    is_primary: true,
                }],
                phones: vec![
                    phone("+1", Some("mobile"), false),
                    phone("+2", Some("fax"), false),
                    phone("+3", None, false),
                    phone("+4", Some("mobile"), false),
                ],
                organizations: vec![org("A"), org("B")],
                addresses: vec![
                    address(Some("home"), None),
                    address(Some("postal"), None),
                    address(None, None),
                    address(Some("other"), Some("1 Example St, London")),
                ],
                ..ContactCreate::default()
            },
        )
        .await
        .unwrap_err();

        assert_eq!(
            error.unsupported_reason(),
            Some(bifrost_types::UnsupportedReason::DataRepresentation)
        );
        assert_eq!(
            error.field_violations(),
            [
                FieldViolation::items(
                    PayloadField::Emails,
                    vec![0],
                    FieldConstraint::PrimaryUnsupported
                ),
                FieldViolation::items(
                    PayloadField::Phones,
                    vec![1],
                    FieldConstraint::LabelUnsupported
                ),
                FieldViolation::items(
                    PayloadField::Phones,
                    vec![0, 3],
                    FieldConstraint::MaxItems {
                        slot: Some(ContactSlot::MobilePhone),
                        max: 1
                    }
                ),
                FieldViolation::items(
                    PayloadField::Organizations,
                    vec![0, 1],
                    FieldConstraint::MaxItems { slot: None, max: 1 }
                ),
                FieldViolation::items(
                    PayloadField::Addresses,
                    vec![3],
                    FieldConstraint::FormattedUnsupported
                ),
                // The refused `postal` address is not counted toward a slot
                // it would never occupy.
                FieldViolation::items(
                    PayloadField::Addresses,
                    vec![1],
                    FieldConstraint::LabelUnsupported
                ),
                FieldViolation::items(
                    PayloadField::Addresses,
                    vec![2, 3],
                    FieldConstraint::MaxItems {
                        slot: Some(ContactSlot::OtherAddress),
                        max: 1
                    }
                ),
            ]
        );
        assert!(client.take_rest_requests().is_empty());
    }

    /// The patch door runs the same mapper: what create refuses, an update
    /// replacing the collection refuses too, before any read.
    #[tokio::test]
    async fn update_refuses_values_graph_cannot_store_before_io() {
        let (client, account) = test_account();
        let error = update(
            account,
            ContactId("contact-1".into()),
            ContactPatch {
                phones: Some(vec![
                    phone("+1", Some("mobile"), false),
                    phone("+2", Some("mobile"), false),
                ]),
                ..ContactPatch::default()
            },
        )
        .await
        .unwrap_err();

        assert_eq!(
            error.field_violations(),
            [FieldViolation::items(
                PayloadField::Phones,
                vec![0, 1],
                FieldConstraint::MaxItems {
                    slot: Some(ContactSlot::MobilePhone),
                    max: 1
                }
            )]
        );
        assert!(client.take_rest_requests().is_empty());
    }

    /// A card read from Graph passes the write validator: the reader emits
    /// only labels the slots accept, one value per slot, and no primary
    /// flag.
    #[test]
    fn a_graph_card_round_trips_through_the_patch_encoder() {
        let card = contact_from_graph(GraphContact {
            id: "contact-1".to_string(),
            etag: None,
            display_name: None,
            email_addresses: Some(vec![GraphContactEmail {
                name: Some("Ada".into()),
                address: Some("ada@example.test".into()),
            }]),
            business_phones: None,
            home_phones: None,
            mobile_phone: Some("+456".into()),
            home_address: Some(graph_address(&address(None, None))),
            business_address: Some(graph_address(&address(None, None))),
            other_address: Some(graph_address(&address(None, None))),
            company_name: Some("Analytical Engines".into()),
            job_title: None,
            personal_notes: None,
            parent_folder_id: None,
        });
        assert!(
            card.phones.iter().all(|phone| !phone.is_primary),
            "a lone mobile is not a stated preference"
        );

        let (body, photo) = graph_contact_from_patch(&ContactPatch {
            emails: Some(card.emails),
            phones: Some(card.phones),
            organizations: Some(card.organizations),
            addresses: Some(card.addresses),
            ..ContactPatch::default()
        })
        .expect("a Graph card is storable on Graph");
        assert!(photo.is_none());
        let value = serde_json::to_value(&body).expect("patch json");
        assert_eq!(value["mobilePhone"], "+456");
        assert!(value["otherAddress"].is_object());
    }

    #[test]
    fn a_title_without_a_company_survives_card_write_back() {
        let wire = serde_json::from_value(json!({"id": "contact-1", "jobTitle": "Programmer"}))
            .expect("Graph contact");
        let card = contact_from_graph(wire);
        assert_eq!(card.organizations[0].name, "");
        let (body, _) = graph_contact_from_patch(&ContactPatch {
            organizations: Some(card.organizations),
            ..ContactPatch::default()
        })
        .expect("storable organization");
        let value = serde_json::to_value(body).expect("patch json");
        assert_eq!(value["companyName"], Value::Null);
        assert_eq!(value["jobTitle"], "Programmer");
    }

    #[tokio::test]
    async fn photo_url_patch_is_refused_before_io() {
        for (photo_url, destination) in [
            (Some("https://example.test/a.jpg".to_string()), None),
            (None, None),
            (None, Some(AddressBookId("folder-2".into()))),
        ] {
            let (client, account) = test_account();
            let error = update(
                account,
                ContactId("contact-1".into()),
                ContactPatch {
                    address_book_id: destination,
                    photo_url: Some(photo_url),
                    ..ContactPatch::default()
                },
            )
            .await
            .unwrap_err();
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactUpdate)
            );
            assert!(client.take_rest_requests().is_empty());
        }
    }

    const JPEG: &[u8] = &[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10];

    fn jpeg_patch() -> ContactPatch {
        ContactPatch {
            photo: Some(Some(bifrost_types::ContactPhoto {
                data: JPEG.to_vec(),
                media_type: None,
            })),
            ..ContactPatch::default()
        }
    }

    fn put_is_photo_upload(request: &crate::client::RestRequest, id: &str) {
        assert_eq!(request.method, "PUT");
        assert!(
            request
                .url
                .ends_with(&format!("/contacts/{id}/photo/$value")),
            "{}",
            request.url
        );
        assert_eq!(request.content_type, "image/jpeg");
        assert_eq!(request.raw_body.as_deref(), Some(JPEG));
    }

    /// A photo-only edit is one PUT of the JPEG bytes: no read, no field
    /// PATCH.
    #[tokio::test]
    async fn photo_only_patch_is_one_jpeg_put() {
        let (client, account) = test_account();
        client.script_rest([crate::client::ScriptedRestResponse::empty(
            reqwest::StatusCode::OK,
        )]);

        let _ = update(account, ContactId("contact-1".into()), jpeg_patch())
            .await
            .expect("photo uploaded");

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 1);
        put_is_photo_upload(&requests[0], "contact-1");
    }

    fn contact_answer() -> crate::client::ScriptedRestResponse {
        crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            serde_json::json!({"id": "contact-1", "@odata.etag": "W/\"v\""}),
        )
    }

    /// An opened card carries the photo Graph stores, with its media type,
    /// read from the photo `$value` after the card.
    #[tokio::test]
    async fn contact_get_projects_the_stored_photo() {
        let (client, account) = test_account();
        client.script_rest([
            contact_answer(),
            crate::client::ScriptedRestResponse::bytes(reqwest::StatusCode::OK, JPEG)
                .with_header("content-type", "image/jpeg"),
        ]);

        let card = get(account, ContactId("contact-1".into()))
            .await
            .expect("card read");

        assert_eq!(
            card.photo,
            bifrost_types::ContactPhotoState::Present(bifrost_types::ContactPhoto {
                data: JPEG.to_vec(),
                media_type: Some("image/jpeg".into()),
            })
        );
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].method, "GET");
        assert!(
            requests[1]
                .url
                .ends_with("/contacts/contact-1/photo/$value"),
            "{}",
            requests[1].url
        );
    }

    /// A photo 404 is a contact without a photo, not a missing contact.
    #[tokio::test]
    async fn contact_get_without_a_photo_projects_none() {
        let (client, account) = test_account();
        client.script_rest([
            contact_answer(),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::NOT_FOUND,
                serde_json::json!({"error": {"code": "ErrorItemNotFound"}}),
            ),
        ]);

        let card = get(account, ContactId("contact-1".into()))
            .await
            .expect("card read");

        assert_eq!(card.id, ContactId("contact-1".into()));
        assert_eq!(card.photo, bifrost_types::ContactPhotoState::Absent);
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2, "the photo was asked for");
        assert!(
            requests[1]
                .url
                .ends_with("/contacts/contact-1/photo/$value")
        );
    }

    /// A contact already gone fails the delete as NotFound scoped to that
    /// contact, whether the etag read or the DELETE itself meets the 404.
    #[tokio::test]
    async fn contact_delete_of_a_gone_contact_is_scoped_not_found_at_either_leg() {
        let gone = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::NOT_FOUND,
                serde_json::json!({"error": {"code": "ErrorItemNotFound"}}),
            )
        };
        for script in [vec![gone()], vec![contact_answer(), gone()]] {
            let legs = script.len();
            let (client, account) = test_account();
            client.script_rest(script);
            let error = delete(account, ContactId("contact-1".into()))
                .await
                .expect_err("a gone contact is not reported deleted");
            assert_eq!(error.operation(), Some(AccountOperation::ContactDelete));
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Contact)
                ),
                "{legs} legs: {:?}",
                error.kind()
            );
            assert_eq!(
                error.scope(),
                Some(&bifrost_types::ErrorScope::Contact {
                    id: ContactId("contact-1".into()),
                })
            );
            assert!(
                error.permits_absence_inference(bifrost_types::ResourceKind::Contact),
                "a plain item miss lets the consumer settle the row"
            );
            assert_eq!(client.take_rest_requests().len(), legs);
        }
    }

    fn unreadable_photo_answers() -> Vec<crate::client::ScriptedRestResponse> {
        vec![
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::FORBIDDEN,
                serde_json::json!({"error": {"code": "Forbidden"}}),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::OK),
            crate::client::ScriptedRestResponse::bytes(reqwest::StatusCode::PARTIAL_CONTENT, JPEG),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({"not": "a photo"}),
            )
            .with_header("content-type", "application/json"),
        ]
    }

    /// A photo read that fails for any reason other than 404, or answers
    /// something that is not a whole image, still opens the card: its photo
    /// is `Unavailable`, never `Absent`, so an upload verifier is not told
    /// the photo is gone when it is unknown.
    #[tokio::test]
    async fn contact_get_opens_the_card_when_the_photo_is_unreadable() {
        for photo in unreadable_photo_answers() {
            let (client, account) = test_account();
            client.script_rest([contact_answer(), photo]);
            let card = get(account, ContactId("contact-1".into()))
                .await
                .expect("the card opens during a photo outage");
            assert_eq!(card.id, ContactId("contact-1".into()));
            assert_eq!(card.photo, bifrost_types::ContactPhotoState::Unavailable);
            assert_eq!(client.take_rest_requests().len(), 2);
        }
    }

    /// The photo leg's own failure keeps its classification and contact
    /// scope, so the reason stays inspectable below the card's state.
    #[tokio::test]
    async fn an_unreadable_photo_is_a_scoped_error_of_the_photo_leg() {
        let expected = [
            bifrost_types::AccountErrorKind::Authorization(
                bifrost_types::AccessErrorKind::PermissionDenied,
            ),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ParseFailed,
            ),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ParseFailed,
            ),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ParseFailed,
            ),
        ];
        for (photo, kind) in unreadable_photo_answers().into_iter().zip(expected) {
            let (client, account) = test_account();
            client.script_rest([photo]);
            let contact = ContactId("contact-1".into());
            let error = read_photo(&account, &contact)
                .await
                .expect_err("photo unknown");
            assert_eq!(*error.kind(), kind);
            assert_eq!(error.operation(), Some(AccountOperation::ContactGet));
            assert_eq!(
                error.scope(),
                Some(&bifrost_types::ErrorScope::Contact { id: contact })
            );
        }
    }

    /// Photo actions Graph cannot perform are refused before any I/O and
    /// named together: a removal, a non-JPEG, and an upload riding a caller
    /// version (the photo PUT has no documented If-Match).
    #[tokio::test]
    async fn unstorable_photo_actions_are_refused_before_io() {
        let version = || {
            Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::Contact,
                "W/\"v\"",
            ))
        };
        for (patch, expected) in [
            (
                ContactPatch {
                    photo: Some(None),
                    ..ContactPatch::default()
                },
                vec![FieldViolation::field(
                    PayloadField::Photo,
                    FieldConstraint::ClearUnsupported,
                )],
            ),
            (
                ContactPatch {
                    photo: Some(Some(bifrost_types::ContactPhoto {
                        data: b"\x89PNG\r\n".to_vec(),
                        media_type: Some("image/png".into()),
                    })),
                    expected_version: version(),
                    ..ContactPatch::default()
                },
                vec![
                    FieldViolation::field(
                        PayloadField::Photo,
                        FieldConstraint::MediaType("image/jpeg"),
                    ),
                    FieldViolation::field(
                        PayloadField::Photo,
                        FieldConstraint::ExclusiveWith(PayloadField::ExpectedVersion),
                    ),
                ],
            ),
            (
                ContactPatch {
                    photo: Some(Some(bifrost_types::ContactPhoto {
                        data: [JPEG, &vec![0; 4 * 1024 * 1024][..]].concat(),
                        media_type: None,
                    })),
                    ..ContactPatch::default()
                },
                vec![FieldViolation::field(
                    PayloadField::Photo,
                    FieldConstraint::MaxBytes(4 * 1024 * 1024),
                )],
            ),
        ] {
            let (client, account) = test_account();
            let error = update(account, ContactId("contact-1".into()), patch)
                .await
                .unwrap_err();
            assert_eq!(
                *error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactUpdate)
            );
            assert_eq!(error.field_violations(), expected);
            assert!(client.take_rest_requests().is_empty());
        }
    }

    /// Fields then photo: a failed upload reports the field write that
    /// already landed.
    #[tokio::test]
    async fn photo_failure_after_field_patch_records_the_committed_fields() {
        let (client, account) = test_account();
        client.script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "contact-1", "@odata.etag": "W/\"fresh\""}),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::FORBIDDEN),
        ]);
        let patch = ContactPatch {
            display_name: Some(Some("Ada".into())),
            ..jpeg_patch()
        };

        let error = update(account, ContactId("contact-1".into()), patch)
            .await
            .expect_err("the upload failed");

        let record = error.partial_commit().expect("the fields landed");
        assert_eq!(
            record.primary().effect,
            Some(bifrost_types::StepEffect::Updated)
        );
        assert_eq!(record.steps().len(), 1);
        assert_eq!(
            record.steps()[0].effect(),
            Some(bifrost_types::StepEffect::Updated)
        );
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].method, "PATCH");
        put_is_photo_upload(&requests[2], "contact-1");
    }

    /// Move, fields, then photo: a failed upload on the moved contact
    /// reports both committed legs, the move as never replayable.
    #[tokio::test]
    async fn photo_failure_after_move_and_fields_records_both_committed_legs() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            move_answer("folder-2"),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::FORBIDDEN),
        ]);
        let patch = ContactPatch {
            photo: jpeg_patch().photo,
            ..move_patch(Some("Ada"))
        };

        let error = update(account, ContactId("contact-1".into()), patch)
            .await
            .expect_err("the upload failed");

        let record = error.partial_commit().expect("move and fields landed");
        let effects: Vec<_> = record
            .steps()
            .iter()
            .map(bifrost_types::Step::effect)
            .collect();
        assert_eq!(
            effects,
            [
                Some(bifrost_types::StepEffect::Moved),
                Some(bifrost_types::StepEffect::Updated)
            ]
        );
        assert_eq!(
            record.steps()[0].replay(),
            bifrost_types::StepReplay::Blocking
        );
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 4);
        put_is_photo_upload(&requests[3], "contact-2");
    }

    /// Move then photo alone: the PUT needs only the answered id, so an
    /// answer without an etag still reaches the upload.
    #[tokio::test]
    async fn move_then_photo_needs_only_the_answered_id() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "contact-2", "parentFolderId": "folder-2"}),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::OK),
        ]);
        let patch = ContactPatch {
            photo: jpeg_patch().photo,
            ..move_patch(None)
        };

        let _ = update(account, ContactId("contact-1".into()), patch)
            .await
            .expect("moved and uploaded");

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 3);
        put_is_photo_upload(&requests[2], "contact-2");
    }

    /// A move-only patch sends one PATCH carrying only `parentFolderId`,
    /// under the source read's etag, and accepts the answer's parent.
    #[tokio::test]
    async fn contact_move_patches_only_the_parent_folder() {
        let (client, account) = test_account();
        client.script_rest([source_read("folder-1"), move_answer("folder-2")]);

        let updated = update(account, ContactId("contact-1".into()), move_patch(None))
            .await
            .expect("verified move");

        assert_eq!(
            updated.id(),
            Some(&ContactId("contact-2".into())),
            "the call reports the id Graph answered for the moved contact"
        );
        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[1].method, "PATCH");
        assert_eq!(requests[1].if_match.as_deref(), Some("W/\"read\""));
        assert_eq!(
            requests[1].body,
            Some(json!({"parentFolderId": "folder-2"}))
        );
    }

    /// Field edits follow the move on the returned id under the returned
    /// etag; the caller's version guards the move itself.
    #[tokio::test]
    async fn contact_move_with_edits_chains_the_move_answer_etag() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            move_answer("folder-2"),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
        ]);
        let patch = ContactPatch {
            expected_version: Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::Contact,
                "W/\"caller\"",
            )),
            ..move_patch(Some("Ada"))
        };

        let _ = update(account, ContactId("contact-1".into()), patch)
            .await
            .expect("moved and saved");

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].if_match.as_deref(), Some("W/\"caller\""));
        assert_eq!(requests[2].method, "PATCH");
        assert!(requests[2].url.contains("/contacts/contact-2"));
        assert_eq!(requests[2].if_match.as_deref(), Some("W/\"moved\""));
        let body = requests[2].body.as_ref().unwrap();
        assert_eq!(body["displayName"], "Ada");
        assert!(body.get("parentFolderId").is_none());
    }

    /// An answer that still names the source folder is an honest "did not
    /// move", and the field edits are never sent.
    #[tokio::test]
    async fn contact_move_ignored_by_the_server_is_not_reported_moved() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "contact-1", "@odata.etag": "W/\"same\"", "parentFolderId": "folder-1"}),
            ),
        ]);

        let error = update(
            account,
            ContactId("contact-1".into()),
            move_patch(Some("Ada")),
        )
        .await
        .expect_err("an ignored move is not success");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::ContractViolation
            )
        ));
        assert!(error.partial_commit().is_none());
        assert_eq!(client.wire_attempts(), 2);
    }

    /// An answer naming neither folder may hide a landed move, so the leg
    /// reads as uncertain rather than not applied.
    #[tokio::test]
    async fn contact_move_answer_with_an_unexpected_parent_is_uncertain() {
        let (client, account) = test_account();
        client.script_rest([source_read("folder-1"), move_answer("folder-9")]);

        let error = update(account, ContactId("contact-1".into()), move_patch(None))
            .await
            .expect_err("unverified move");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Protocol(
                bifrost_types::ProtocolErrorKind::PartialResponse
            )
        ));
        assert!(
            !matches!(
                error.leg_recovery(),
                bifrost_types::RecoveryClass::ProviderContractViolation
            ),
            "an unverified move is not a terminal contract violation"
        );
        let record = error.partial_commit().expect("the move may have landed");
        assert_eq!(
            record.primary().application,
            bifrost_types::Application::Uncertain
        );
        let targets = &record.primary().targets;
        assert!(!targets.complete, "the landing place is unproven");
        assert_eq!(targets.refs.len(), 2, "source and the answered id");
    }

    /// The move PATCH is never replayed: a retryable status is not retried.
    #[tokio::test]
    async fn contact_move_is_not_replayed() {
        let (client, account) = test_account();
        client.script_rest_with_retries([
            source_read("folder-1"),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::SERVICE_UNAVAILABLE),
            move_answer("folder-2"),
        ]);

        update(account, ContactId("contact-1".into()), move_patch(None))
            .await
            .expect_err("the 503 is reported, not replayed");

        assert_eq!(client.wire_attempts(), 2);
    }

    /// A same-folder request with nothing to write still sends the caller's
    /// version as a native precondition, so a stale one is a conflict.
    #[tokio::test]
    async fn contact_move_to_its_own_folder_checks_a_caller_version() {
        for (caller, conflict) in [("W/\"read\"", false), ("W/\"old\"", true)] {
            let (client, account) = test_account();
            client.script_rest([
                source_read("folder-2"),
                if conflict {
                    crate::client::ScriptedRestResponse::empty(
                        reqwest::StatusCode::PRECONDITION_FAILED,
                    )
                } else {
                    move_answer("folder-2")
                },
            ]);
            let patch = ContactPatch {
                expected_version: Some(bifrost_types::ServerVersion::etag(
                    bifrost_types::Protocol::Graph,
                    bifrost_types::ObjectType::Contact,
                    caller,
                )),
                ..move_patch(None)
            };

            let result = update(account, ContactId("contact-1".into()), patch).await;

            if conflict {
                assert_eq!(
                    *result.unwrap_err().kind(),
                    bifrost_types::AccountErrorKind::ConcurrencyConflict
                );
            } else {
                let _ = result.expect("unchanged and already there");
            }
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].if_match.as_deref(), Some(caller));
        }
    }

    /// A verified move whose answer has no usable id still reports the move
    /// as committed rather than failing the decode.
    #[tokio::test]
    async fn contact_move_answer_without_a_usable_id_records_the_move() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": 7, "@odata.etag": "W/\"moved\"", "parentFolderId": "folder-2"}),
            ),
        ]);

        let error = update(
            account,
            ContactId("contact-1".into()),
            move_patch(Some("Ada")),
        )
        .await
        .expect_err("the field leg cannot be addressed");

        let record = error.partial_commit().expect("the move committed");
        assert_eq!(
            record.steps()[0].effect(),
            Some(bifrost_types::StepEffect::Moved)
        );
        assert_eq!(client.wire_attempts(), 2, "no field PATCH");
    }

    /// A move-only patch whose verified answer names no usable id is a
    /// stored update with an unknown id: the move landed and must not be
    /// repeated, and the old id is never reported as the moved contact's.
    #[tokio::test]
    async fn contact_move_only_answer_without_a_usable_id_is_an_unidentified_success() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": 7, "@odata.etag": "W/\"moved\"", "parentFolderId": "folder-2"}),
            ),
        ]);

        let updated = update(account, ContactId("contact-1".into()), move_patch(None))
            .await
            .expect("the move committed");

        assert!(updated.id().is_none(), "no guessed id after a real move");
        assert_eq!(
            updated.warnings()[0].kind,
            bifrost_types::WarningKind::UpdatedWithoutIdentity
        );
        assert!(
            updated.warnings()[0].error.is_some(),
            "carries the evidence"
        );
    }

    /// A guarded same-folder request moves nothing, so an answer without a
    /// usable id still leaves the caller's id naming the contact.
    #[tokio::test]
    async fn contact_same_folder_guarded_answer_without_an_id_keeps_the_input_id() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-2"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"@odata.etag": "W/\"same\"", "parentFolderId": "folder-2"}),
            ),
        ]);
        let patch = ContactPatch {
            expected_version: Some(bifrost_types::ServerVersion::etag(
                bifrost_types::Protocol::Graph,
                bifrost_types::ObjectType::Contact,
                "W/\"read\"",
            )),
            ..move_patch(None)
        };

        let updated = update(account, ContactId("contact-1".into()), patch)
            .await
            .expect("already there");

        assert_eq!(updated.id(), Some(&ContactId("contact-1".into())));
        assert!(updated.warnings().is_empty());
    }

    /// A field leg rejected after a committed move reports the move.
    #[tokio::test]
    async fn contact_move_then_failed_edit_records_the_committed_move() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-1"),
            move_answer("folder-2"),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::PRECONDITION_FAILED),
        ]);

        let error = update(
            account,
            ContactId("contact-1".into()),
            move_patch(Some("Ada")),
        )
        .await
        .expect_err("field leg failed");

        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        );
        let record = error.partial_commit().expect("the move committed");
        assert_eq!(record.steps().len(), 1);
        assert_eq!(
            record.steps()[0].effect(),
            Some(bifrost_types::StepEffect::Moved)
        );
    }

    /// A request for the folder the contact is already in sends no move;
    /// its edits go under the same read's etag.
    #[tokio::test]
    async fn contact_move_to_its_own_folder_only_edits() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-2"),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
        ]);

        let updated = update(
            account,
            ContactId("contact-1".into()),
            move_patch(Some("Ada")),
        )
        .await
        .expect("same-folder edit");
        assert_eq!(updated.id(), Some(&ContactId("contact-1".into())));

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].if_match.as_deref(), Some("W/\"read\""));
        assert!(requests[1].url.contains("/contacts/contact-1"));
        assert!(
            requests[1]
                .body
                .as_ref()
                .unwrap()
                .get("parentFolderId")
                .is_none()
        );
    }

    /// The synthetic default book resolves to the real folder id through a
    /// top-level folder's parent before the move is sent.
    #[tokio::test]
    async fn contact_move_into_the_default_book_resolves_its_real_id() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-2"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"value": [{"parentFolderId": "default-real"}]}),
            ),
            move_answer("default-real"),
        ]);

        let _ = update(
            account,
            ContactId("contact-1".into()),
            ContactPatch {
                address_book_id: Some(AddressBookId(DEFAULT_CONTACTS_ID.into())),
                ..Default::default()
            },
        )
        .await
        .expect("moved home");

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[2].body,
            Some(json!({"parentFolderId": "default-real"}))
        );
    }

    /// With no folder and no default contact to name the default book, the
    /// move is refused before any write.
    #[tokio::test]
    async fn contact_move_into_an_unresolvable_default_book_is_refused() {
        let (client, account) = test_account();
        client.script_rest([
            source_read("folder-2"),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"value": []}),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"value": []}),
            ),
        ]);

        let error = update(
            account,
            ContactId("contact-1".into()),
            ContactPatch {
                address_book_id: Some(AddressBookId(DEFAULT_CONTACTS_ID.into())),
                ..Default::default()
            },
        )
        .await
        .expect_err("unresolvable destination");

        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::ContactUpdate)
        ));
        assert!(
            client
                .take_rest_requests()
                .iter()
                .all(|request| request.method == "GET")
        );
    }

    /// Without a caller version, preserve both immediate-read guards.
    #[tokio::test]
    async fn unversioned_contact_update_and_delete_keep_their_immediate_read_etag() {
        let client = crate::client::GraphClient::new("token");
        client.script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({
                    "id": "contact-1",
                    "@odata.etag": "W/\"update-version\""
                }),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({
                    "id": "contact-1",
                    "@odata.etag": "W/\"delete-version\""
                }),
            ),
            crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
        ]);
        let account =
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions);
        let contact = ContactId("contact-1".to_string());

        let _ = update(
            account.clone(),
            contact.clone(),
            ContactPatch {
                display_name: Some(Some("Ada".to_string())),
                ..ContactPatch::default()
            },
        )
        .await
        .expect("contact update");
        delete(account, contact).await.expect("contact delete");

        let requests = client.take_rest_requests();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[1].method, "PATCH");
        assert_eq!(
            requests[1].if_match.as_deref(),
            Some("W/\"update-version\"")
        );
        assert_eq!(requests[2].method, "GET");
        assert_eq!(requests[3].method, "DELETE");
        assert_eq!(
            requests[3].if_match.as_deref(),
            Some("W/\"delete-version\"")
        );
    }

    /// The versionless contact delete treats its read's etag as the event
    /// delete treats a change key: absent or empty deletes unguarded, one
    /// that is no valid entity tag is refused before the DELETE.
    #[tokio::test]
    async fn a_contact_delete_without_an_etag_proceeds_and_a_broken_one_is_refused() {
        for read in [
            json!({"id": "contact-1"}),
            json!({"id": "contact-1", "@odata.etag": ""}),
        ] {
            let (client, account) = test_account();
            client.script_rest([
                crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, read),
                crate::client::ScriptedRestResponse::empty(reqwest::StatusCode::NO_CONTENT),
            ]);
            delete(account, ContactId("contact-1".into()))
                .await
                .expect("an unguarded delete");
            let requests = client.take_rest_requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].method, "DELETE");
            assert_eq!(requests[1].if_match, None);
        }
        for tag in ["W/\"a\"b\"", "W/\"ck 1\"", "plain"] {
            let (client, account) = test_account();
            client.script_rest([crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                json!({"id": "contact-1", "@odata.etag": tag}),
            )]);
            let error = delete(account, ContactId("contact-1".into()))
                .await
                .expect_err("a broken etag");
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Protocol(
                        bifrost_types::ProtocolErrorKind::MissingField
                    )
                ),
                "{tag}: {error:?}"
            );
            assert_eq!(client.take_rest_requests().len(), 1, "{tag}");
        }
    }

    /// A valid contacts nextLink used to pass the directory decoder's
    /// bare-link fallback and select the wrong collection.
    #[tokio::test]
    async fn contact_list_cursor_cannot_resume_directory_search() {
        let (client, account) = test_account();
        client.script_rest([crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::OK,
            json!({"value": [], "@odata.nextLink": "https://graph.microsoft.com/v1.0/me/contacts?$skiptoken=next"}),
        )]);
        let cursor = list(account.clone(), None, None)
            .await
            .expect("contacts page")
            .next_cursor
            .expect("continuation");
        let error = directory_search(account, "Ada".into(), None, Some(cursor))
            .await
            .expect_err("a contacts cursor cannot select the directory request URL");
        assert_eq!(error.operation(), Some(AccountOperation::DirectorySearch));
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            bifrost_types::Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                field: Some("page_cursor"),
                ..
            })
        )));
        assert_eq!(
            client.wire_attempts(),
            1,
            "only the contacts page was fetched"
        );
    }

    /// The token leak: a caller's page cursor naming another origin was
    /// fetched verbatim with the account bearer. Every cursor-taking list
    /// and search surface refuses it before any request, as the caller's
    /// malformed input.
    #[tokio::test]
    async fn a_foreign_origin_page_cursor_is_refused_before_any_request() {
        let foreign: bifrost_types::PageCursor =
            b"https://elsewhere.example/v1.0/me/contacts?$skiptoken=x"
                .to_vec()
                .into();
        let paged: bifrost_types::PageCursor =
            br#"{"url":"HTTPS://elsewhere.example/v1.0/users","skip":1}"#
                .to_vec()
                .into();
        let (client, account) = test_account();
        client.script_rest([]);

        let errors = [
            list(account.clone(), None, Some(foreign.clone()))
                .await
                .expect_err("contacts list"),
            search(
                account.clone(),
                ContactSearchRequest {
                    page_cursor: Some(paged.clone()),
                    ..ContactSearchRequest::new("ada")
                },
            )
            .await
            .expect_err("contact search"),
            directory_search(account.clone(), "ada".to_string(), None, Some(paged))
                .await
                .expect_err("directory search"),
            super::super::groups::directory_groups_list(account.clone(), Some(foreign.clone()))
                .await
                .expect_err("groups list"),
            super::super::calendar::events_in_range(
                account,
                bifrost_types::EventRange {
                    calendar_id: bifrost_types::CalendarId("calendar".to_string()),
                    start: bifrost_types::EventTime::from_observed(
                        "2026-01-01T00:00:00Z".to_string(),
                        None,
                    ),
                    end: bifrost_types::EventTime::from_observed(
                        "2026-02-01T00:00:00Z".to_string(),
                        None,
                    ),
                    viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
                    page_cursor: Some(foreign),
                    limit: None,
                },
            )
            .await
            .expect_err("events in range"),
        ];
        for error in errors {
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Request(
                        bifrost_types::RequestErrorKind::Malformed
                    )
                ),
                "{:?}",
                error.kind()
            );
        }
        assert_eq!(client.wire_attempts(), 0, "nothing may be sent");
    }

    /// A well-formed same-origin `/me` cursor minted by another account is
    /// refused before any request on every surface: continued as is, it
    /// would walk this account's mailbox from the other account's position.
    #[tokio::test]
    async fn a_page_cursor_minted_by_another_account_is_refused_before_any_request() {
        let (client, mut account) = test_account();
        client.script_rest([]);
        let other = "another-account";
        let link = client
            .admit_target("https://graph.microsoft.com/v1.0/me/contacts?$skiptoken=x")
            .expect("same origin");
        let listed =
            crate::paging::encode_cursor(other, AccountOperation::ContactsList, &link.as_str());
        let paged =
            crate::paging::encode_paged_cursor(other, &link, 1, AccountOperation::ContactSearch);
        let directory = crate::paging::encode_directory_cursor(
            other,
            &link,
            1,
            crate::account::DirectoryMode::Search,
        );
        let groups = crate::paging::encode_cursor(
            other,
            AccountOperation::DirectoryGroupsList,
            &link.as_str(),
        );
        account.page_owner = "this-account".to_string();
        let errors = [
            list(account.clone(), None, Some(listed))
                .await
                .expect_err("contacts list"),
            search(
                account.clone(),
                ContactSearchRequest {
                    page_cursor: Some(paged),
                    ..ContactSearchRequest::new("ada")
                },
            )
            .await
            .expect_err("contact search"),
            directory_search(account.clone(), "ada".to_string(), None, Some(directory))
                .await
                .expect_err("directory search"),
            super::super::groups::directory_groups_list(account, Some(groups))
                .await
                .expect_err("groups list"),
        ];
        for error in errors {
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Request(
                        bifrost_types::RequestErrorKind::Malformed
                    )
                ),
                "{:?}",
                error.kind()
            );
        }
        assert_eq!(client.wire_attempts(), 0, "nothing may be sent");
    }

    /// A server `@odata.nextLink` on another origin is refused at receipt:
    /// it is neither followed nor handed to the caller as a cursor, and the
    /// refusal blames the response that carried it.
    #[tokio::test]
    async fn a_foreign_origin_next_link_is_refused_at_receipt() {
        let (client, account) = test_account();
        client.script_rest([
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({
                    "value": [{ "id": "c1", "displayName": "Ada" }],
                    "@odata.nextLink": "https://elsewhere.example/v1.0/me/contacts?$skiptoken=x"
                }),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({
                    "value": [],
                    "@odata.nextLink": "https://graph.microsoft.com@elsewhere.example/v1.0/x"
                }),
            ),
        ]);

        for error in [
            list(account.clone(), None, None)
                .await
                .expect_err("a foreign next link must not become the caller's cursor"),
            address_books_list(account)
                .await
                .expect_err("a foreign next link must not be followed"),
        ] {
            assert!(
                matches!(
                    error.kind(),
                    bifrost_types::AccountErrorKind::Protocol(
                        bifrost_types::ProtocolErrorKind::ContractViolation
                    )
                ),
                "{:?}",
                error.kind()
            );
            assert!(
                format!("{error:?}").contains("Acknowledged"),
                "the provider answered: {error:?}"
            );
        }
        assert_eq!(
            client.wire_attempts(),
            2,
            "one request per surface, nothing followed"
        );
    }

    #[test]
    fn graph_contact_maps_to_contact_card() {
        let card = contact_from_graph(GraphContact {
            id: "contact-1".to_string(),
            etag: Some("etag-1".to_string()),
            display_name: Some("Ada Lovelace".to_string()),
            email_addresses: Some(vec![GraphContactEmail {
                name: Some("work".to_string()),
                address: Some("ada@example.test".to_string()),
            }]),
            business_phones: Some(vec!["+123".to_string()]),
            home_phones: Some(vec!["+124".to_string()]),
            mobile_phone: Some("+456".to_string()),
            home_address: Some(GraphPhysicalAddress {
                street: Some("1 Example St\nUnit 2".to_string()),
                city: Some("London".to_string()),
                state: Some("England".to_string()),
                postal_code: Some("N1".to_string()),
                country_or_region: Some("UK".to_string()),
            }),
            business_address: None,
            other_address: None,
            company_name: Some("Analytical Engines".to_string()),
            job_title: Some("Programmer".to_string()),
            personal_notes: Some("notes".to_string()),
            parent_folder_id: Some("folder-1".to_string()),
        });

        assert_eq!(card.id.0, "contact-1");
        assert_eq!(card.display_name.as_deref(), Some("Ada Lovelace"));
        assert_eq!(
            card.version
                .as_ref()
                .and_then(bifrost_types::ServerVersion::entity_tag)
                .map(bifrost_types::EntityTag::as_str),
            Some("etag-1")
        );
        assert_eq!(card.emails[0].kind.as_deref(), Some("work"));
        assert_eq!(card.phones[0].kind.as_deref(), Some("business"));
        assert_eq!(card.phones[1].kind.as_deref(), Some("home"));
        assert_eq!(card.phones[2].kind.as_deref(), Some("mobile"));
        assert_eq!(card.addresses[0].kind.as_deref(), Some("home"));
        assert_eq!(card.addresses[0].street, vec!["1 Example St", "Unit 2"]);
        assert_eq!(card.addresses[0].locality.as_deref(), Some("London"));
        assert_eq!(card.organizations[0].title.as_deref(), Some("Programmer"));
        assert_eq!(card.notes.as_deref(), Some("notes"));
    }

    #[test]
    fn create_payload_maps_contact_fields() {
        let payload = graph_contact_from_create(&ContactCreate {
            display_name: Some("Ada".to_string()),
            emails: vec![ContactEmail {
                value: "ada@example.test".to_string(),
                kind: Some("work".to_string()),
                is_primary: false,
            }],
            phones: vec![
                ContactPhone {
                    value: "+456".to_string(),
                    kind: Some("mobile".to_string()),
                    is_primary: false,
                },
                ContactPhone {
                    value: "+123".to_string(),
                    kind: Some("home".to_string()),
                    is_primary: false,
                },
            ],
            notes: Some("notes".to_string()),
            addresses: vec![ContactAddress {
                kind: Some("work".to_string()),
                formatted: None,
                street: vec!["1 Analytical Way".to_string()],
                locality: Some("London".to_string()),
                region: None,
                postal_code: Some("N1".to_string()),
                country: Some("UK".to_string()),
                is_primary: false,
            }],
            ..ContactCreate::default()
        })
        .expect("every value has a Graph slot");

        assert_eq!(payload.display_name.as_deref(), Some("Ada"));
        assert_eq!(
            payload.email_addresses.unwrap()[0].address.as_deref(),
            Some("ada@example.test")
        );
        assert_eq!(payload.mobile_phone.as_deref(), Some("+456"));
        assert_eq!(
            payload
                .business_address
                .as_ref()
                .and_then(|address| address.street.as_deref()),
            Some("1 Analytical Way")
        );
        assert_eq!(payload.home_phones.unwrap()[0], "+123");
        assert_eq!(payload.personal_notes.as_deref(), Some("notes"));
    }

    #[test]
    fn graph_contact_patch_emits_null_for_scalar_clears() {
        let body = graph_contact_from_patch(&ContactPatch {
            display_name: Some(None),
            notes: Some(None),
            organizations: Some(Vec::new()),
            ..ContactPatch::default()
        })
        .expect("storable patch")
        .0;
        let value = serde_json::to_value(&body).expect("patch json");

        assert!(value.get("displayName").is_some_and(Value::is_null));
        assert!(value.get("personalNotes").is_some_and(Value::is_null));
        assert!(value.get("companyName").is_some_and(Value::is_null));
        assert!(value.get("jobTitle").is_some_and(Value::is_null));
    }

    #[test]
    fn graph_contact_patch_omits_untouched_fields() {
        let body = graph_contact_from_patch(&ContactPatch {
            display_name: Some(Some("Ada".to_string())),
            ..ContactPatch::default()
        })
        .expect("storable patch")
        .0;
        let value = serde_json::to_value(&body).expect("patch json");

        assert_eq!(
            value.get("displayName").and_then(Value::as_str),
            Some("Ada")
        );
        assert!(value.get("personalNotes").is_none());
        assert!(value.get("emailAddresses").is_none());
        assert!(value.get("mobilePhone").is_none());
    }

    #[test]
    fn graph_contact_patch_replaces_collections_and_clears_empty_buckets() {
        let body = graph_contact_from_patch(&ContactPatch {
            emails: Some(vec![ContactEmail {
                value: "ada@example.test".to_string(),
                kind: Some("work".to_string()),
                is_primary: false,
            }]),
            phones: Some(vec![ContactPhone {
                value: "+123".to_string(),
                kind: Some("home".to_string()),
                is_primary: false,
            }]),
            addresses: Some(Vec::new()),
            ..ContactPatch::default()
        })
        .expect("storable patch")
        .0;
        let value = serde_json::to_value(&body).expect("patch json");

        assert_eq!(
            value["emailAddresses"][0]["address"].as_str(),
            Some("ada@example.test")
        );
        assert_eq!(value["homePhones"][0].as_str(), Some("+123"));
        assert_eq!(value["businessPhones"], json!([]));
        assert!(value.get("mobilePhone").is_some_and(Value::is_null));
        assert!(value.get("homeAddress").is_some_and(Value::is_null));
        assert!(value.get("businessAddress").is_some_and(Value::is_null));
        assert!(value.get("otherAddress").is_some_and(Value::is_null));
    }

    #[test]
    fn contacts_path_uses_requested_page_size() {
        assert_eq!(
            contacts_path("/me", None, 25),
            format!("/me/contacts?$select={CONTACT_READ_SELECT}&$top=25")
        );
        assert_eq!(
            contacts_path(
                "/me",
                Some(&AddressBookId("folder with spaces".to_string())),
                10
            ),
            format!(
                "/me/contactFolders/folder%20with%20spaces/contacts?$select={CONTACT_READ_SELECT}&$top=10"
            )
        );
    }

    #[test]
    fn contact_search_path_filters_exact_email_queries() {
        assert_eq!(
            contact_search_path("/me", None, "ada@example.test", 25),
            format!(
                "/me/contacts?$select={CONTACT_READ_SELECT}&$top=25&$filter=emailAddresses%2Fany%28a%3Aa%2Faddress%20eq%20%27ada%40example.test%27%29"
            )
        );
        assert_eq!(
            contact_search_path(
                "/me",
                Some(&AddressBookId("folder".to_string())),
                "ada@example.test",
                10
            ),
            format!(
                "/me/contactFolders/folder/contacts?$select={CONTACT_READ_SELECT}&$top=10&$filter=emailAddresses%2Fany%28a%3Aa%2Faddress%20eq%20%27ada%40example.test%27%29"
            )
        );
    }

    #[test]
    fn contact_search_path_keeps_local_scan_for_substring_queries() {
        assert_eq!(
            contact_search_path("/me", None, "ada", 25),
            format!("/me/contacts?$select={CONTACT_READ_SELECT}&$top=25")
        );
        assert_eq!(
            contact_search_path("/me", None, "ada lovelace@example.test", 25),
            format!("/me/contacts?$select={CONTACT_READ_SELECT}&$top=25")
        );
    }

    #[test]
    fn directory_search_expression_escapes_special_terms() {
        let path = directory_search_path(r#"A\B"&C"#, 17, DirectoryMode::Search);
        assert!(path.starts_with(&format!(
            "/users?$select={DIRECTORY_SELECT}&$top=17&$search="
        )));
        let expected = r#""displayName:A\\B\"&C" OR "givenName:A\\B\"&C" OR "surname:A\\B\"&C" OR "mail:A\\B\"&C" OR "userPrincipalName:A\\B\"&C""#;
        assert_eq!(
            path.split_once("&$search=").unwrap().1,
            bifrost_net::url::encode_query_value(expected).replace("%26", "%2526")
        );
        assert!(path.contains("%2526"));
    }

    fn eventual(request: &bifrost_net::test_support::RequestSnapshot) -> bool {
        request
            .headers
            .get("ConsistencyLevel")
            .is_some_and(|value| value == "eventual")
    }

    fn directory_account(
        mailbox: bool,
        responses: impl IntoIterator<Item = crate::client::ScriptedRestResponse>,
    ) -> (GraphAccount, crate::client::GraphClient) {
        let client = crate::client::GraphClient::new("token");
        let client = if mailbox {
            client.for_shared_mailbox("shared@example.test")
        } else {
            client
        };
        client.script_rest(responses);
        (
            GraphAccount::new_for_tests(client.clone(), super::super::PushMode::GraphSubscriptions),
            client,
        )
    }

    fn directory_page(next: bool) -> crate::client::ScriptedRestResponse {
        let mut page = json!({"value": [
            {"displayName":"Ada", "mail":"ada@example.test"},
            {"displayName":"Grace", "mail":"grace@example.test"}
        ]});
        if next {
            page["@odata.nextLink"] = json!("https://graph.microsoft.com/v1.0/opaque-next");
        }
        crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, page)
    }

    fn directory_rejection(code: &str) -> crate::client::ScriptedRestResponse {
        crate::client::ScriptedRestResponse::json(
            reqwest::StatusCode::BAD_REQUEST,
            json!({"error":{"code":code,"message":"scripted rejection"}}),
        )
    }

    #[tokio::test]
    async fn directory_search_headers_follow_explicit_mode_and_tenant_root() {
        for shared in [false, true] {
            let (account, client) =
                directory_account(shared, [directory_page(true), directory_page(false)]);
            let result = directory_search(account, r#"A\B"&C"#.into(), Some(10), None)
                .await
                .unwrap();
            assert_eq!(result.items.len(), 4);
            let requests = client.rest_requests();
            assert_eq!(requests.len(), 2);
            assert!(
                requests[0]
                    .url
                    .as_str()
                    .starts_with("https://graph.microsoft.com/v1.0/users?")
            );
            assert!(requests[0].url.as_str().contains("$search="));
            assert!(requests[0].url.as_str().contains("%2526"));
            assert!(requests[0].url.as_str().contains("A%5C%5CB%5C%22%2526C"));
            assert!(requests.iter().all(eventual));
            assert!(requests[1].url.as_str().ends_with("/opaque-next"));
        }
    }

    #[tokio::test]
    async fn directory_search_resumed_header_comes_from_cursor_even_with_empty_query() {
        let (account, client) = directory_account(
            false,
            [
                directory_page(true),
                directory_page(true),
                directory_page(false),
            ],
        );
        let first = directory_search(account.clone(), "ada".into(), Some(1), None)
            .await
            .unwrap();
        let second = directory_search(account.clone(), String::new(), Some(1), first.next_cursor)
            .await
            .unwrap();
        assert_eq!(second.items[0].email, "grace@example.test");
        directory_search(account, String::new(), Some(10), second.next_cursor)
            .await
            .unwrap();
        assert!(client.rest_requests().iter().all(eventual));
    }

    #[tokio::test]
    async fn directory_search_empty_enumeration_has_no_search_or_header() {
        let (account, client) =
            directory_account(false, [directory_page(true), directory_page(false)]);
        directory_search(account, "  ".into(), None, None)
            .await
            .unwrap();
        for request in client.rest_requests() {
            assert!(!eventual(&request));
            assert!(!request.url.as_str().contains("$search"));
            assert!(!request.url.as_str().contains("$filter"));
        }
    }

    #[tokio::test]
    async fn directory_search_only_unsupported_initial_query_falls_back_once() {
        let (account, client) = directory_account(
            false,
            [
                directory_rejection("Request_UnsupportedQuery"),
                directory_page(true),
                directory_page(true),
                directory_page(false),
            ],
        );
        let first = directory_search(account.clone(), "O'Hara".into(), Some(1), None)
            .await
            .unwrap();
        let second = directory_search(
            account.clone(),
            "changed".into(),
            Some(1),
            first.next_cursor,
        )
        .await
        .unwrap();
        assert_eq!(second.items[0].email, "grace@example.test");
        directory_search(account, "changed".into(), None, second.next_cursor)
            .await
            .unwrap();
        let requests = client.rest_requests();
        assert_eq!(requests.len(), 4);
        assert!(eventual(&requests[0]));
        assert!(requests[1].url.as_str().contains("$filter=startswith"));
        assert!(!requests[1].url.as_str().contains("$search"));
        assert!(requests[1..].iter().all(|request| !eventual(request)));
        assert_eq!(requests[1].url, requests[2].url);
    }

    #[tokio::test]
    async fn directory_search_other_bad_requests_and_continuations_never_fall_back() {
        for code in [
            "BadRequest",
            "Request_BadRequest",
            "Request_UnsupportedQuery",
        ] {
            let (account, client) =
                directory_account(false, [directory_page(true), directory_rejection(code)]);
            assert!(
                directory_search(account, "ada".into(), None, None)
                    .await
                    .is_err()
            );
            assert_eq!(client.rest_requests().len(), 2);
            assert!(client.rest_requests().iter().all(eventual));
        }
        for code in ["BadRequest", "Request_BadRequest", "Request_InvalidQuery"] {
            let (account, client) = directory_account(false, [directory_rejection(code)]);
            assert!(
                directory_search(account, "ada".into(), None, None)
                    .await
                    .is_err()
            );
            assert_eq!(client.rest_requests().len(), 1);
        }
        let (account, client) = directory_account(
            false,
            [
                directory_page(true),
                directory_rejection("Request_UnsupportedQuery"),
            ],
        );
        let first = directory_search(account.clone(), "ada".into(), Some(1), None)
            .await
            .unwrap();
        assert!(
            directory_search(account, "ada".into(), None, first.next_cursor)
                .await
                .is_err()
        );
        assert_eq!(client.rest_requests().len(), 2);

        let (account, client) = directory_account(
            false,
            [
                directory_rejection("Request_UnsupportedQuery"),
                directory_rejection("Request_UnsupportedQuery"),
            ],
        );
        assert!(
            directory_search(account, "ada".into(), None, None)
                .await
                .is_err()
        );
        assert_eq!(client.rest_requests().len(), 2);
        assert!(!eventual(&client.rest_requests()[1]));
    }

    #[test]
    fn directory_search_url_escapes_query_into_startswith_filter() {
        let path = directory_search_path("O'Hara", 50, DirectoryMode::Filter);
        assert!(path.starts_with(&format!("/users?$select={DIRECTORY_SELECT}&$top=50")));
        // The single quote is doubled, and the whole filter is URL-encoded.
        let filter = "startswith(displayName,'O''Hara') or startswith(mail,'O''Hara')";
        assert!(path.contains(&format!(
            "&$filter={}",
            bifrost_net::url::encode_query_value(filter)
        )));
    }

    #[test]
    fn directory_search_empty_query_omits_filter() {
        assert_eq!(
            directory_search_path("", 999, DirectoryMode::Filter),
            format!("/users?$select={DIRECTORY_SELECT}&$top=999")
        );
        // Whitespace-only is treated as empty.
        assert_eq!(
            directory_search_path("   ", 999, DirectoryMode::Filter),
            format!("/users?$select={DIRECTORY_SELECT}&$top=999")
        );
    }

    #[test]
    fn directory_user_to_card_drops_mailless_and_maps_fields() {
        // No mail -> dropped.
        let mailless = GraphDirectoryUser {
            display_name: Some("No Mail".to_string()),
            mail: None,
            other_mails: None,
            proxy_addresses: None,
            business_phones: None,
            company_name: None,
            job_title: None,
            department: None,
        };
        assert!(directory_user_to_card(mailless).is_none());

        let user = GraphDirectoryUser {
            display_name: Some("Ada Lovelace".to_string()),
            mail: Some("ada@example.test".to_string()),
            other_mails: None,
            proxy_addresses: None,
            business_phones: Some(vec!["+15551234".to_string()]),
            company_name: Some("Analytical Engines".to_string()),
            job_title: Some("Programmer".to_string()),
            department: Some("Research".to_string()),
        };
        let card = directory_user_to_card(user).expect("maps to card");
        assert_eq!(card.email, "ada@example.test");
        assert_eq!(card.display_name.as_deref(), Some("Ada Lovelace"));
        assert!(card.additional_emails.is_empty());
        assert_eq!(card.phones, vec!["+15551234".to_string()]);
        assert_eq!(card.company.as_deref(), Some("Analytical Engines"));
        assert_eq!(card.title.as_deref(), Some("Programmer"));
        assert_eq!(card.department.as_deref(), Some("Research"));
        assert_eq!(card.provider, ProtocolKind::Graph);
    }

    #[test]
    fn directory_select_requests_the_alias_fields() {
        // Projecting a field nobody selected is a silent no-op: Graph omits
        // both of these from a /users row unless they are asked for.
        assert!(DIRECTORY_SELECT.contains("otherMails"));
        assert!(DIRECTORY_SELECT.contains("proxyAddresses"));
        assert!(
            directory_search_path("", 999, DirectoryMode::Filter)
                .contains("otherMails,proxyAddresses")
        );
    }

    #[test]
    fn directory_card_collects_aliases_from_a_canned_users_page() {
        // One canned Graph /users response carrying the whole shape:
        // the primary repeated as SMTP:, secondaries, non-SMTP routing
        // identifiers, an otherMails/proxyAddresses overlap, a local-part
        // case variant on each side, and an entry with no type prefix.
        let body = serde_json::json!({
            "value": [{
                "displayName": "Ada Lovelace",
                "mail": "ada@example.test",
                "otherMails": ["ada.personal@elsewhere.test", "shared@example.test"],
                "proxyAddresses": [
                    "SMTP:ada@example.test",
                    "smtp:a.lovelace@example.test",
                    "X500:/o=Contoso/ou=Exchange/cn=ada",
                    "SIP:ada@example.test",
                    "smtp:SHARED@example.test",
                    "smtp:A.Lovelace@example.test",
                    "smtp:",
                    "ada.bare@example.test"
                ],
                "businessPhones": ["+15551234"],
                "companyName": "Analytical Engines",
                "jobTitle": "Programmer",
                "department": "Research"
            }]
        });
        let page: ODataCollection<GraphDirectoryUser> =
            serde_json::from_value(body).expect("deserializes");
        let user = page.value.into_iter().next().expect("one row");
        let card = directory_user_to_card(user).expect("maps to card");

        assert_eq!(card.email, "ada@example.test");
        assert_eq!(
            card.additional_emails,
            vec![
                // otherMails in server order first, then SMTP proxies.
                "ada.personal@elsewhere.test".to_string(),
                "shared@example.test".to_string(),
                "a.lovelace@example.test".to_string(),
                // A local-part case variant is a possibly-distinct mailbox
                // and survives; the whole-address variant that follows it
                // inside proxyAddresses does not, because Exchange refuses
                // two proxy entries differing only by case.
                "SHARED@example.test".to_string(),
            ]
        );
        // The literal primary string never repeats, whichever list it came
        // from.
        assert!(!card.additional_emails.contains(&card.email));
        // X500/SIP are directory identifiers, not addresses.
        assert!(
            !card
                .additional_emails
                .iter()
                .any(|mail| mail.contains("X500") || mail.contains("/o="))
        );
    }

    #[test]
    fn smtp_proxy_address_reads_only_the_smtp_types_and_keeps_the_kind() {
        // Both SMTP casings are addresses; the prefix distinguishes primary
        // from alias, not address from non-address, and that distinction
        // has to survive parsing - nothing downstream can recover it.
        assert_eq!(
            smtp_proxy_address("SMTP:primary@example.test"),
            Some((ProxyKind::Primary, "primary@example.test"))
        );
        assert_eq!(
            smtp_proxy_address("smtp:alias@example.test"),
            Some((ProxyKind::Alias, "alias@example.test"))
        );
        // Only an exactly upper-case prefix asserts "primary".
        assert_eq!(
            smtp_proxy_address("Smtp:mixed@example.test"),
            Some((ProxyKind::Alias, "mixed@example.test"))
        );
        for entry in [
            "X500:/o=Contoso/ou=Exchange/cn=Recipients/cn=ada",
            "x500:/o=Contoso",
            "SIP:ada@example.test",
            "EUM:12345;phone-context=x",
            "SPO:SPO_abc@SPO_def",
        ] {
            assert_eq!(smtp_proxy_address(entry), None, "kept non-SMTP {entry}");
        }
        // No type prefix at all, and an empty value, both drop silently.
        assert_eq!(smtp_proxy_address("bare@example.test"), None);
        assert_eq!(smtp_proxy_address("smtp:"), None);
        assert_eq!(smtp_proxy_address("smtp:   "), None);
    }

    #[test]
    fn universal_dedup_folds_the_domain_and_keeps_local_part_case() {
        // RFC 5321 s2.4: the local part's case is preserved and its meaning
        // belongs to the destination host, so two otherMails entries that
        // differ only there may be two mailboxes on an external system.
        // Dropping one is unrecoverable here; emitting both is visible and
        // collapsible upstream, so both are kept.
        let emails = directory_additional_emails(
            "Ada@Example.TEST",
            Some(vec![
                "User@external.example".to_string(),
                "user@external.example".to_string(),
                // Domain-only case difference: one address, folded away.
                "user@EXTERNAL.example".to_string(),
                // A local-part variant of the primary is likewise kept.
                "ada@example.test".to_string(),
            ]),
            None,
        );
        assert_eq!(
            emails,
            vec![
                "User@external.example".to_string(),
                "user@external.example".to_string(),
                "ada@example.test".to_string(),
            ]
        );
    }

    #[test]
    fn proxy_entries_fold_on_the_whole_address() {
        // Exchange refuses two proxy entries differing only by case, so a
        // whole-address fold BETWEEN proxies can only collapse what the
        // provider already calls one address.
        //
        // Scope note, because the name used to claim more than this pins: with
        // no `otherMails` input, nothing here shows the licence STOPPING at the
        // proxy table. That boundary is pinned by
        // `universal_dedup_folds_the_domain_and_keeps_local_part_case`, where
        // the same case-variant pair inside `otherMails` survives, and by
        // `the_primary_proxy_exception_does_not_reach_into_other_mails`.
        let emails = directory_additional_emails(
            "ada@example.test",
            None,
            Some(vec![
                "smtp:One@example.test".to_string(),
                "smtp:ONE@example.test".to_string(),
                "smtp:one@Example.TEST".to_string(),
            ]),
        );
        assert_eq!(emails, vec!["One@example.test".to_string()]);
    }

    #[test]
    fn primary_proxy_is_suppressed_only_when_it_matches_mail() {
        // The universal rule alone leaves `mail` and a case-variant SMTP:
        // entry standing as two entries for one mailbox, so the pair gets
        // its own whole-address comparison.
        let matching = directory_additional_emails(
            "Ada@example.test",
            None,
            Some(vec!["SMTP:ada@EXAMPLE.test".to_string()]),
        );
        assert!(
            matching.is_empty(),
            "kept a restatement of mail: {matching:?}"
        );

        // ... but Graph documents guest accounts whose primary proxy is NOT
        // `mail`, so "it is SMTP:, therefore it is mail" would lose a real
        // address.
        let guest = directory_additional_emails(
            "ada@external.example",
            None,
            Some(vec![
                "SMTP:ada_external.example#EXT#@contoso.test".to_string(),
            ]),
        );
        assert_eq!(
            guest,
            vec!["ada_external.example#EXT#@contoso.test".to_string()]
        );
    }

    #[test]
    fn the_primary_proxy_exception_does_not_reach_into_other_mails() {
        // otherMails names a local-part variant of the primary, which the
        // universal rule keeps; the proxy entry that really does restate
        // the primary is the one suppressed. Suppressing the otherMails
        // entry instead would drop the only spelling a consumer had.
        let emails = directory_additional_emails(
            "Ada@example.test",
            Some(vec!["ada@example.test".to_string()]),
            Some(vec!["SMTP:ada@example.test".to_string()]),
        );
        assert_eq!(emails, vec!["ada@example.test".to_string()]);
    }

    #[test]
    fn a_suppressed_proxy_still_feeds_the_proxy_comparison_set() {
        // The first proxy is already represented by otherMails and is not
        // emitted - but it must still enter the proxy-only fold, or the
        // second one survives and "de-duplicate within proxies" has
        // quietly become "de-duplicate within EMITTED proxies".
        let emails = directory_additional_emails(
            "ada@example.test",
            Some(vec!["Alias@example.test".to_string()]),
            Some(vec![
                "smtp:Alias@example.test".to_string(),
                "smtp:ALIAS@example.test".to_string(),
            ]),
        );
        assert_eq!(emails, vec!["Alias@example.test".to_string()]);
    }

    #[test]
    fn folding_is_ascii_only_and_leaves_non_ascii_spellings_alone() {
        // IDNA equivalence is outside the promise: ASCII folding is right
        // for ASCII spellings including punycode A-labels, and general
        // Unicode case folding is not a substitute for IDNA processing.
        // Half-done normalisation would turn into address loss, so
        // unexpected non-ASCII spellings are preserved.
        let emails = directory_additional_emails(
            "ada@example.test",
            Some(vec![
                // Escaped rather than literal so the source stays ASCII:
                // U+00DC / U+00FC, the U-label pair for the A-label below.
                "user@B\u{00dc}CHER.test".to_string(),
                "user@b\u{00fc}cher.test".to_string(),
                // The punycode A-label is ASCII, so it folds normally.
                "user@XN--BCHER-KVA.test".to_string(),
                "user@xn--bcher-kva.test".to_string(),
            ]),
            None,
        );
        assert_eq!(
            emails,
            vec![
                "user@B\u{00dc}CHER.test".to_string(),
                "user@b\u{00fc}cher.test".to_string(),
                "user@XN--BCHER-KVA.test".to_string(),
            ]
        );
    }

    #[test]
    fn first_retained_spelling_wins_after_trimming() {
        // The promise is the first RETAINED spelling after surrounding
        // whitespace is trimmed - not the byte-for-byte server spelling.
        let emails = directory_additional_emails(
            "ada@example.test",
            Some(vec![
                "  Alias@Example.test  ".to_string(),
                "  ".to_string(),
                "Alias@example.TEST".to_string(),
            ]),
            Some(vec!["smtp:  third@example.test  ".to_string()]),
        );
        assert_eq!(
            emails,
            vec![
                "Alias@Example.test".to_string(),
                "third@example.test".to_string(),
            ]
        );
    }
}
