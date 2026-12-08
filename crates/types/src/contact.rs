//! Address book and contact-card primitives for the unified PIM surface.
//!
//! Providers expose different native shapes: JMAP has AddressBook and
//! JSContact ContactCard objects, Google has People API resources, Graph
//! has contact folders and contacts, and CardDAV has address books and
//! vCard resources. These types keep the shared surface small while
//! preserving native ids, etags, and protocol provenance for round trips.

use crate::cursor::ProtocolKind;

/// Engine-facing address book identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AddressBookId(pub String);

/// Engine-facing contact identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContactId(pub String);

impl From<String> for ContactId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ContactId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Which corpus an address book - and every contact under it - belongs
/// to.
///
/// Distinguishes a provider's primary personal contacts from
/// auto-collected "other" contacts. Google People exposes the latter as
/// the `otherContacts` corpus: addresses harvested from mail traffic
/// that the user never explicitly saved. A consumer routes each corpus
/// to its own local store by reading this flag - never by matching on
/// the provider. Every provider without a distinct auto-collected corpus
/// reports `Main`; Google reports `Main` for its `connections` and group
/// contacts and `OtherAutoCollected` for `otherContacts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum ContactCorpus {
    /// The provider's primary personal contacts (the default for every
    /// provider without an auto-collected corpus).
    #[default]
    Main,
    /// Auto-collected addresses harvested from mail traffic (Google
    /// People `otherContacts`), never explicitly saved by the user.
    OtherAutoCollected,
}

/// Wire-level provenance for an address book or contact id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContactProvenance {
    /// Which protocol family minted the native id.
    pub provider: ProtocolKind,
    /// Native id string used by the provider on the wire.
    pub native: String,
    /// Native address-book or folder id, when the provider scopes
    /// contacts under a collection.
    pub address_book_native: Option<String>,
}

/// Address book or contact folder exposed by a provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressBook {
    /// Engine-facing identifier.
    pub id: AddressBookId,
    /// Native id string, duplicated from `provenance.native` for
    /// ergonomic access.
    pub native_id: String,
    /// Display name surfaced by the provider.
    pub name: String,
    /// Wire-level metadata for round trips.
    pub provenance: ContactProvenance,
    /// Corpus this address book belongs to. Lets a consumer route the
    /// book (and the contacts it holds) to a distinct local store
    /// without matching on the provider - a synthetic auto-collected
    /// book carries `OtherAutoCollected`, every real personal book
    /// carries `Main`.
    pub corpus: ContactCorpus,
    /// True when this is the provider's default personal address book.
    pub is_default: bool,
    /// True when contacts can be created in this address book.
    pub can_create_contacts: bool,
    /// True when contacts in this address book can be updated.
    pub can_update_contacts: bool,
    /// True when contacts in this address book can be deleted.
    pub can_delete_contacts: bool,
}

/// A typed email address on a contact card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactEmail {
    pub value: String,
    /// Provider-native label such as `home`, `work`, or `other`.
    pub kind: Option<String>,
    pub is_primary: bool,
}

/// A typed phone number on a contact card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactPhone {
    pub value: String,
    /// Provider-native label such as `mobile`, `home`, or `work`.
    pub kind: Option<String>,
    pub is_primary: bool,
}

/// Organization data on a contact card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactOrganization {
    pub name: String,
    pub title: Option<String>,
}

/// Postal address on a contact card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactAddress {
    /// Provider-native label such as `home`, `work`, or `other`.
    pub kind: Option<String>,
    pub formatted: Option<String>,
    pub street: Vec<String>,
    pub locality: Option<String>,
    pub region: Option<String>,
    pub postal_code: Option<String>,
    pub country: Option<String>,
    pub is_primary: bool,
}

/// Inline binary photo data on a contact card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactPhoto {
    pub data: Vec<u8>,
    /// Provider-native media type or image type hint, when present.
    pub media_type: Option<String>,
}

/// What a read learned about a card's inline photo bytes. Independent of
/// `ContactCard::photo_url`: a card can carry a usable URL beside any state.
///
/// A consumer merging cards into a cache updates its inline photo only from
/// `Present` and `Absent`. `NotRead` and `Unavailable` say nothing about what
/// the server stores, so neither may clear a cached photo or be echoed into a
/// `ContactPatch::photo` removal; an upload verifier compares only against a
/// fresh `Present`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ContactPhotoState {
    /// This read did not fetch inline bytes: list, search and public-folder
    /// pages, and providers whose cards carry the photo only as a URL.
    #[default]
    NotRead,
    /// The read was authoritative for the photo and found none.
    Absent,
    /// The provider answered inline photo bytes that passed its read rules
    /// (see each provider's reference doc). The bytes are not decoded here,
    /// so they are not promised to be a renderable image.
    Present(ContactPhoto),
    /// The card was read but its photo could not be: an Outlook user expects
    /// the card to open during a photo outage, so the photo failure does not
    /// fail the card. Whether the server holds a photo is unknown.
    Unavailable,
}

impl ContactPhotoState {
    /// The photo bytes, when this read produced them.
    pub fn photo(&self) -> Option<&ContactPhoto> {
        match self {
            Self::Present(photo) => Some(photo),
            _ => None,
        }
    }
}

/// Unified contact card returned by contact primitives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactCard {
    /// Engine-facing identifier.
    pub id: ContactId,
    /// Address book containing this contact, when known.
    pub address_book_id: Option<AddressBookId>,
    /// Native contact id string, duplicated from `provenance.native`.
    pub native_id: String,
    /// Read-minted version to pass unchanged to conditional mutations.
    pub version: Option<crate::mutation::ServerVersion>,
    /// Wire-level metadata for round trips.
    pub provenance: ContactProvenance,
    /// Corpus this contact belongs to. Mirrors the `corpus` of its
    /// address book so a consumer can route a streamed page of cards to
    /// the right local store without a side lookup - `OtherAutoCollected`
    /// for Google `otherContacts`, `Main` everywhere else.
    pub corpus: ContactCorpus,
    pub display_name: Option<String>,
    pub emails: Vec<ContactEmail>,
    pub phones: Vec<ContactPhone>,
    pub organizations: Vec<ContactOrganization>,
    pub addresses: Vec<ContactAddress>,
    pub notes: Option<String>,
    pub photo_url: Option<String>,
    /// The inline photo as this read saw it; see [`ContactPhotoState`].
    pub photo: ContactPhotoState,
}

/// Contact creation payload.
///
/// Deliberately carries no inline `photo` (unlike `ContactCard` and
/// `ContactPatch`): Google People and Microsoft Graph both model photo
/// upload as a separate call against an EXISTING contact, so an inline
/// photo at create time would force those providers into a hidden
/// create-then-update whose second half can fail after the contact
/// exists. A consumer that wants an inline photo does the two-step
/// explicitly - `contact_create`, then `contact_update` with
/// `ContactPatch::photo` where the provider accepts one - and owns the
/// partial-failure handling.
///
/// When a photo upload was planned and the create is acknowledged without an
/// id (a [`crate::Created`] with none), the contact is saved and the photo is
/// pending: the second
/// step has nothing to address, and the create is never replayed to get an
/// id, since `ContactCreate` carries no idempotency key and a replay can
/// duplicate the card. The consumer uploads only once the card's
/// identity is established independently or the user picks the intended
/// card; a card that merely looks alike when sync next surfaces it may be a
/// concurrent duplicate. Until then it reports the contact saved and the
/// photo not set, as an Outlook user whose save worked expects.
///
/// A provider that cannot store part of the payload (a second value for a
/// single-valued slot, a label or a primary flag it has no carrier for)
/// refuses the whole create before any I/O with `Unsupported`, and
/// `AccountError::field_violations` names every such part at its submitted
/// position, so a caller can edit the payload and resubmit. It never
/// creates the contact with those parts dropped.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContactCreate {
    pub address_book_id: Option<AddressBookId>,
    pub display_name: Option<String>,
    pub emails: Vec<ContactEmail>,
    pub phones: Vec<ContactPhone>,
    pub organizations: Vec<ContactOrganization>,
    pub addresses: Vec<ContactAddress>,
    pub notes: Option<String>,
    /// `None` requests no photo. A provider that cannot write a photo URL
    /// refuses a `Some` with `Unsupported(ContactCreate)` before creating
    /// anything, never creates the contact without it; the refusal's field
    /// violations name `PhotoUrl` as `Unwritable`, which tells it apart from
    /// a destination book that takes no creates. A consumer copying a read
    /// card builds the payload from what the destination can write: a read
    /// `photo_url` is not always one it can.
    pub photo_url: Option<String>,
}

/// Partial contact update payload.
///
/// `None` means leave the field untouched. `Some(None)` clears a
/// nullable scalar. Repeated fields replace the full provider-side
/// collection when present. As on `ContactCreate`, a replacement the
/// provider cannot store in full is refused whole before any I/O, with
/// `AccountError::field_violations` naming every part it cannot store.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContactPatch {
    /// Caller-observed version. Providers must enforce this atomically or
    /// refuse with `Unsupported`; they must never silently discard it.
    /// `None` retains the provider's ordinary update behavior.
    pub expected_version: Option<crate::mutation::ServerVersion>,
    /// The address book the contact should live in: a move when it differs
    /// from the current one. `Some` asks for that book as the contact's sole
    /// location; a provider whose contacts can sit in several books (JMAP)
    /// replaces every membership, even when the book named is the one the card
    /// reports, so an edit that is not a move leaves this `None`. A provider
    /// that cannot perform the move must
    /// refuse it with `Unsupported`, never acknowledge it. A move may change
    /// the contact's id; the update call returns the new one in
    /// [`crate::ContactUpdated`].
    pub address_book_id: Option<AddressBookId>,
    pub display_name: Option<Option<String>>,
    pub emails: Option<Vec<ContactEmail>>,
    pub phones: Option<Vec<ContactPhone>>,
    pub organizations: Option<Vec<ContactOrganization>>,
    pub addresses: Option<Vec<ContactAddress>>,
    pub notes: Option<Option<String>>,
    /// Set (`Some(Some)`) or clear (`Some(None)`) the photo URL. A provider
    /// that cannot write it refuses either action with `Unsupported` rather
    /// than acknowledging it, so a card's `photo_url: None` from a read is not
    /// echoed here as a clear unless the caller means one.
    pub photo_url: Option<Option<String>>,
    /// Upload (`Some(Some)`) or remove (`Some(None)`) the contact's photo.
    /// A provider refuses, before any I/O and naming the `Photo` field, an
    /// action it cannot perform: a removal it has no verb for, image bytes
    /// outside its accepted media type or size, or a photo alongside
    /// `expected_version` when its photo write cannot honour the version.
    pub photo: Option<Option<ContactPhoto>>,
}

/// Search request for provider-side contact lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContactSearchRequest {
    pub query: String,
    pub address_book_id: Option<AddressBookId>,
    pub page_cursor: Option<crate::PageCursor>,
    pub limit: Option<u32>,
}

impl ContactSearchRequest {
    #[must_use]
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            address_book_id: None,
            page_cursor: None,
            limit: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contact_corpus_defaults_to_main() {
        // Providers without an auto-collected corpus rely on this default
        // so the consumer's provider-agnostic routing lands them in the
        // primary store.
        assert_eq!(ContactCorpus::default(), ContactCorpus::Main);
    }
}
