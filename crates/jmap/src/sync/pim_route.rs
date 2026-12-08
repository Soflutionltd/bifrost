//! Owner routing for the contact and calendar families.
//!
//! A colleague's address books and calendars live in a non-personal JMAP
//! account, and every JMAP PIM method addresses exactly one accountId. The
//! consumer-facing ids therefore carry their owner exactly as mail does
//! (`accountId` + U+001F + native id, see `foreign.rs`), the family
//! primary's ids included. This module turns an operand id into the account
//! handle to call plus the native id to put on the wire.
//!
//! The rules, each decided by what an enterprise Outlook user expects:
//!
//! - An absent container routes to the family primary. There is no implicit
//!   union for an unscoped search or listing, matching mail search: a search
//!   names the collection it runs in.
//! - An id routes to the account it names: the family primary, a share, or
//!   another account of this session serving the family (a primary demoted
//!   since the id was minted). The primary of THIS open plays no part in
//!   resolving it, so a reopen that finds a different primary cannot make a
//!   stored id name another object.
//! - An id with no usable route (its account is not in this session with the
//!   family, or it is an unqualified id minted before ids named their
//!   account) is answered as a scoped `NotFound` locally; no account is
//!   asked about it.
//! - A move between collections of different owners is refused before I/O,
//!   because one `/set` cannot span two accounts.
//!
//! The operations receive a [`PimRoute`] and qualify every id they hand back
//! (objects, collections, `failed_ids`, created ids, error scopes) through
//! it, at the caller-facing boundary only: projections, filters and patch
//! builders inside an operation keep working on native ids.

// A build with neither PIM feature keeps only the refusing half (the
// families exist, empty); qualification and listing have no caller there.
#![cfg_attr(
    not(any(feature = "contacts", feature = "calendars")),
    allow(dead_code)
)]

use bifrost_types::{AccountError, AccountOperation, ErrorScope, ResourceKind};

use crate::account::Account;
use crate::core::capability::Capability;

use super::foreign::{JmapRef, Owner};
use super::registry::{PimShares, Slot};

/// The account a PIM operation runs against. Its outward ids carry that
/// account whatever its role; `shared` only says whether it is a
/// colleague's (a shared collection never reports `is_default`).
pub(crate) struct PimRoute<C: Capability> {
    account: Account<C>,
    shared: bool,
}

impl<C: Capability> Clone for PimRoute<C> {
    fn clone(&self) -> Self {
        Self {
            account: self.account.clone(),
            shared: self.shared,
        }
    }
}

impl<C: Capability> PimRoute<C> {
    pub(crate) fn primary(account: Account<C>) -> Self {
        Self {
            account,
            shared: false,
        }
    }

    pub(crate) fn shared(account: Account<C>) -> Self {
        Self {
            account,
            shared: true,
        }
    }

    pub(crate) fn is_shared(&self) -> bool {
        self.shared
    }

    /// The consumer-facing form of a native id this route's account
    /// returned. An empty id stays empty: qualifying it would manufacture a
    /// routable `owner + U+001F` value for an id the server never gave.
    pub(crate) fn qualify(&self, native: &str) -> String {
        if native.is_empty() {
            return String::new();
        }
        JmapRef::encode(self.account.id_str(), native)
    }

    pub(crate) fn qualify_all(&self, natives: Vec<String>) -> Vec<String> {
        natives.iter().map(|id| self.qualify(id)).collect()
    }
}

impl<C: Capability> std::ops::Deref for PimRoute<C> {
    type Target = Account<C>;
    fn deref(&self) -> &Self::Target {
        &self.account
    }
}

/// How a family names the error for an operand it cannot route.
#[derive(Clone, Copy)]
pub(crate) enum Operand {
    AddressBook,
    Contact,
    Calendar,
    Event,
}

impl Operand {
    fn departed(self, operation: AccountOperation, raw: &str) -> AccountError {
        let (what, scope) = match self {
            Self::AddressBook => (ResourceKind::Contact, ErrorScope::ContactCollection),
            Self::Contact => (
                ResourceKind::Contact,
                ErrorScope::Contact {
                    id: bifrost_types::ContactId(raw.to_owned()),
                },
            ),
            Self::Calendar => (
                ResourceKind::Calendar,
                ErrorScope::Calendar {
                    id: bifrost_types::CalendarId(raw.to_owned()),
                },
            ),
            Self::Event => (
                ResourceKind::Event,
                ErrorScope::Event {
                    id: bifrost_types::EventId(raw.to_owned()),
                },
            ),
        };
        super::error::pim_departed(operation, what, raw, scope)
    }

    fn scope(self, raw: &str) -> ErrorScope {
        match self {
            Self::AddressBook => ErrorScope::ContactCollection,
            Self::Contact => ErrorScope::Contact {
                id: bifrost_types::ContactId(raw.to_owned()),
            },
            Self::Calendar => ErrorScope::Calendar {
                id: bifrost_types::CalendarId(raw.to_owned()),
            },
            Self::Event => ErrorScope::Event {
                id: bifrost_types::EventId(raw.to_owned()),
            },
        }
    }
}

/// One family's routing table: its primary slot and its shares.
pub(crate) struct PimFamily<'a, C: Capability> {
    primary: Option<&'a Slot<C>>,
    shares: &'a PimShares<C>,
    unavailable: &'static str,
}

impl<'a, C: Capability> PimFamily<'a, C> {
    pub(crate) fn new(
        primary: Option<&'a Slot<C>>,
        shares: &'a PimShares<C>,
        unavailable: &'static str,
    ) -> Self {
        Self {
            primary,
            shares,
            unavailable,
        }
    }

    /// The family primary, for a request that names no collection.
    pub(crate) fn unscoped(
        &self,
        operation: AccountOperation,
    ) -> Result<PimRoute<C>, AccountError> {
        self.primary
            .map(|slot| PimRoute::primary(slot.mail.clone()))
            .ok_or_else(|| {
                super::error::unsupported_error(
                    operation,
                    None,
                    bifrost_types::UnsupportedReason::CapabilityUnavailable,
                    self.unavailable,
                )
            })
    }

    /// Route one consumer id, returning the handle and the native wire id.
    pub(crate) fn route(
        &self,
        raw: &str,
        kind: Operand,
        operation: AccountOperation,
    ) -> Result<(PimRoute<C>, String), AccountError> {
        // With no route at all (the session serves no such family, or the
        // crate was built without its feature) a cached colleague id is not
        // a departed share: the whole family is unavailable, and saying so
        // matches the unscoped answer.
        if self.is_empty() {
            return Err(self.unavailable(operation));
        }
        let parsed = JmapRef::parse(raw);
        let Owner::Account(owner) = parsed.owner else {
            return Err(kind.departed(operation, raw));
        };
        let native = parsed.native.to_owned();
        if let Some(primary) = self.primary.filter(|slot| slot.id_str() == owner) {
            return Ok((PimRoute::primary(primary.mail.clone()), native));
        }
        if let Some(account) = self.shares.get(owner) {
            return Ok((PimRoute::shared(account.clone()), native));
        }
        match self.shares.other(owner) {
            Some(account) => Ok((PimRoute::primary(account.clone()), native)),
            None => Err(kind.departed(operation, raw)),
        }
    }

    /// Route an optional collection operand: `None` is the family primary.
    pub(crate) fn route_container(
        &self,
        raw: Option<&str>,
        kind: Operand,
        operation: AccountOperation,
    ) -> Result<(PimRoute<C>, Option<String>), AccountError> {
        match raw {
            None => Ok((self.unscoped(operation)?, None)),
            Some(raw) => self
                .route(raw, kind, operation)
                .map(|(route, native)| (route, Some(native))),
        }
    }

    /// Every route a collection listing unions: the primary first, then
    /// each share in accountId order.
    pub(crate) fn all(&self) -> (Option<PimRoute<C>>, Vec<PimRoute<C>>) {
        (
            self.primary
                .map(|slot| PimRoute::primary(slot.mail.clone())),
            self.shares
                .iter()
                .map(|account| PimRoute::shared(account.clone()))
                .collect(),
        )
    }

    /// Whether any route exists, for refusing a listing with nothing behind it.
    pub(crate) fn is_empty(&self) -> bool {
        self.primary.is_none() && self.shares.is_empty()
    }

    pub(crate) fn unavailable(&self, operation: AccountOperation) -> AccountError {
        super::error::unsupported_error(
            operation,
            None,
            bifrost_types::UnsupportedReason::CapabilityUnavailable,
            self.unavailable,
        )
    }
}

/// Strip a move destination to the object's route, refusing a destination
/// owned by a different account than the object. Checked on the declared
/// owners before any routing, so a departed share cannot erase the check. A
/// destination naming no account is refused by name as not found: its owner
/// is unknown, so calling it another account's would send the user looking
/// for the wrong collection when the id only needs refreshing.
pub(crate) fn same_owner_destination(
    object_raw: &str,
    object_kind: Operand,
    destination_raw: &str,
    destination_kind: Operand,
    operation: AccountOperation,
) -> Result<String, AccountError> {
    let object = JmapRef::parse(object_raw);
    let destination = JmapRef::parse(destination_raw);
    if object.is_legacy() {
        return Err(object_kind.departed(operation, object_raw));
    }
    let Owner::Account(destination_owner) = destination.owner else {
        return Err(destination_kind.departed(operation, destination_raw));
    };
    if !object.same_owner(destination) {
        return Err(super::error::pim_cross_account_move(
            operation,
            object_kind.scope(object_raw),
            object.owner.account(),
            destination_raw,
            Some(destination_owner),
        ));
    }
    Ok(destination.native.to_owned())
}

/// Run a collection listing over every route. A share whose listing is
/// answered `accountNotFound` or `forbidden` is gone and is omitted, as
/// Outlook drops a calendar whose share was withdrawn; any other failure,
/// on the primary or a share, fails the listing, because a collection
/// missing from a successful answer reads to the consumer as deleted.
pub(crate) async fn union<C, T, F, Fut>(
    primary: Option<PimRoute<C>>,
    shares: Vec<PimRoute<C>>,
    operation: AccountOperation,
    list: F,
) -> Result<Vec<T>, AccountError>
where
    C: Capability,
    F: Fn(PimRoute<C>) -> Fut,
    Fut: std::future::Future<Output = crate::Result<Vec<T>>>,
{
    let mut out = Vec::new();
    if let Some(primary) = primary {
        out.extend(list(primary).await.map_err(convert(operation))?);
    }
    for share in shares {
        let owner = share.id_str().to_owned();
        match list(share).await {
            Ok(items) => out.extend(items),
            Err(error) if super::error::is_share_revoked(&error) => {
                tracing::warn!(
                    account = %owner,
                    error = %error,
                    "JMAP shared PIM account refused its collection listing; omitting the share"
                );
            }
            Err(error) => return Err(convert(operation)(error)),
        }
    }
    Ok(out)
}

fn convert(operation: AccountOperation) -> impl Fn(crate::Error) -> AccountError {
    move |error| {
        super::error::into_account_error(error, super::error::JmapErrorContext::new(operation))
    }
}

/// Builds without the PIM features route through here too, so this runs in
/// every sweep.
#[cfg(test)]
mod empty_family_tests {
    use super::*;
    use bifrost_types::{AccountErrorKind, UnsupportedReason};

    /// BITES the empty-family guard in `route`. With no route at all (the
    /// session serves no such family, or the feature is off) a cached
    /// colleague id is not a departed share; it gets the same unavailable
    /// refusal as an unscoped call. Without the guard the qualified id is
    /// answered `NotFound`.
    #[test]
    fn an_empty_family_refuses_qualified_and_bare_ids_as_unavailable() {
        let shares = PimShares::<crate::core::capability::Contacts>::default();
        let family = PimFamily::new(None, &shares, "no contacts here");
        let operation = AccountOperation::ContactGet;
        for raw in [JmapRef::encode("colleague", "c1"), "c1".to_owned()] {
            let Err(error) = family.route(&raw, Operand::Contact, operation) else {
                panic!("{raw}: an empty family routes nothing");
            };
            assert_eq!(
                error.kind(),
                &AccountErrorKind::Unsupported(operation),
                "{raw}"
            );
            assert_eq!(
                error.unsupported_reason(),
                Some(UnsupportedReason::CapabilityUnavailable),
                "{raw}"
            );
        }
        let Err(error) = family.route_container(None, Operand::AddressBook, operation) else {
            panic!("an empty family routes nothing");
        };
        assert_eq!(
            error.unsupported_reason(),
            Some(UnsupportedReason::CapabilityUnavailable)
        );
    }
}

#[cfg(all(test, feature = "contacts"))]
mod tests {
    use super::*;
    use crate::core::capability::Contacts;
    use crate::sync::contacts::{self, ContactRoute};
    use bifrost_types::{
        AccountErrorKind, AddressBookId, ContactId, ContactSearchRequest, UnsupportedReason,
    };
    use serde_json::{Value, json};
    use std::sync::{Arc, Mutex};

    /// How the colleague account answers `AddressBook/get`: `None` lists one
    /// book, `Some(type)` fails the method with that JMAP error type.
    #[derive(Clone)]
    struct OwnerDouble {
        calls: Arc<Mutex<Vec<(String, Value)>>>,
        colleague_books: Option<&'static str>,
    }

    impl OwnerDouble {
        fn new(colleague_books: Option<&'static str>) -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                colleague_books,
            }
        }

        fn calls(&self) -> Vec<(String, Value)> {
            self.calls.lock().expect("calls").clone()
        }

        fn client(&self) -> crate::client::Client {
            crate::client::Client::with_transport(
                self.clone(),
                session(),
                "https://example.test/.well-known/jmap",
            )
            .expect("client builds")
        }
    }

    // A double's `expect` asserts what the client sent; it is not an error path.
    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for OwnerDouble {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: Value = serde_json::from_slice(&body).expect("request json");
            let call = request["methodCalls"][0].clone();
            let name = call[0].as_str().expect("method name").to_string();
            let call_id = call[2].as_str().expect("call id").to_string();
            let account = call[1]["accountId"]
                .as_str()
                .expect("accountId")
                .to_string();
            self.calls
                .lock()
                .expect("calls")
                .push((name.clone(), call[1].clone()));
            let answer = |arguments: Value| {
                Ok(bytes::Bytes::from(
                    json!({
                        "sessionState": "session-1",
                        "methodResponses": [[name.clone(), arguments, call_id.clone()]]
                    })
                    .to_string(),
                ))
            };
            match (name.as_str(), account.as_str()) {
                ("AddressBook/get", "colleague") => match self.colleague_books {
                    Some(kind) => Ok(bytes::Bytes::from(
                        json!({
                            "sessionState": "session-1",
                            "methodResponses": [["error", {"type": kind}, call_id]]
                        })
                        .to_string(),
                    )),
                    None => answer(json!({
                        "accountId": account, "state": "b",
                        "list": [{"id": "b1", "name": "Theirs", "isDefault": true}],
                        "notFound": []
                    })),
                },
                ("AddressBook/get", _) => answer(json!({
                    "accountId": account, "state": "b",
                    "list": [{"id": "b1", "name": "Mine", "isDefault": true}],
                    "notFound": []
                })),
                ("ContactCard/query", _) => answer(json!({
                    "accountId": account, "queryState": "q1", "canCalculateChanges": false,
                    "position": 0, "total": 3, "ids": ["c1", "c2"]
                })),
                // `c2` goes unanswered, so it must ride `failed_ids`.
                ("ContactCard/get", _) => answer(json!({
                    "accountId": account, "state": "s1",
                    "list": [{"id": "c1", "addressBookIds": {"b1": true}}],
                    "notFound": []
                })),
                ("ContactCard/set", _) => {
                    let mut set = json!({
                        "accountId": account, "oldState": "s1", "newState": "s2"
                    });
                    if let Some(create) = call[1]["create"].as_object() {
                        let key = create.keys().next().expect("one create").clone();
                        set["created"] = json!({ key: {"id": "n1"} });
                    }
                    answer(set)
                }
                (other, _) => panic!("unexpected method {other}"),
            }
        }
    }

    /// The real `Account` impl over a registry holding the user's own
    /// address books and one colleague's.
    fn account(client: crate::client::Client) -> super::super::account::JmapAccount {
        use super::super::capabilities::{self, PimSupport};
        use super::super::push::{PushRouting, ReconnectPolicy, WsState};
        use super::super::registry::Registry;
        let session = client.session();
        let support = PimSupport {
            attachment_upload: true,
            submission: false,
            max_delayed_send: 0,
            foreign_submission: false,
            vacation: false,
            quota: false,
            sieve: false,
            contacts: true,
            calendar: false,
            shared_contacts: true,
            shared_calendar: false,
        };
        let (caps, limits) = capabilities::build(&session, support).expect("capabilities");
        let mut registry = Registry::new(Slot::from_mail(
            Account::new(client.clone(), "primary"),
            limits,
        ));
        registry.families.contacts =
            Some(registry.install_family(Account::<Contacts>::new(client.clone(), "primary")));
        registry
            .shared_contacts
            .insert(Account::new(client.clone(), "colleague"));
        let registry = Arc::new(registry);
        let ws = WsState::new(
            false,
            ReconnectPolicy::default(),
            Arc::new(PushRouting::from_registry(Arc::clone(&registry))),
        );
        super::super::account::JmapAccount::new(
            client,
            registry,
            Vec::new(),
            caps,
            ws,
            tokio_util::sync::CancellationToken::new(),
            super::super::discover::LifecycleTopology {
                position: None,
                names: std::collections::HashMap::new(),
            },
        )
    }

    /// The account doors strip owner-qualified operands to the routed
    /// account's native ids, and refuse unroutable ones before any request.
    #[tokio::test]
    async fn the_contact_doors_address_the_owning_account_with_native_operands() {
        use bifrost_types::Account as _;
        let double = OwnerDouble::new(None);
        let account = account(double.client());

        let card = account
            .contact_get(ContactId(q("colleague", "c1")))
            .await
            .expect("colleague card");
        assert_eq!(card.id.0, q("colleague", "c1"));
        let (name, args) = double.calls().pop().expect("one get");
        assert_eq!(name, "ContactCard/get");
        assert_eq!(args["accountId"], "colleague");
        assert_eq!(args["ids"], json!(["c1"]));

        let created = account
            .contact_create(bifrost_types::ContactCreate {
                address_book_id: Some(AddressBookId(q("colleague", "b1"))),
                ..Default::default()
            })
            .await
            .expect("create");
        assert_eq!(
            created.id().map(|id| id.0.clone()),
            Some(q("colleague", "n1"))
        );
        let (name, args) = double.calls().pop().expect("one set");
        assert_eq!(name, "ContactCard/set");
        assert_eq!(args["accountId"], "colleague");
        let create = args["create"].as_object().expect("create map");
        let properties = create.values().next().expect("one create");
        assert_eq!(properties["addressBookIds"], json!({"b1": true}));

        let before = double.calls().len();
        let refusals = [
            // A colleague's contact cannot move into the user's own book.
            account
                .contact_update(
                    ContactId(q("colleague", "c1")),
                    bifrost_types::ContactPatch {
                        address_book_id: Some(AddressBookId(q("primary", "b2"))),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ()),
            // A contact id that names no account is not the user's own.
            account
                .contact_get(ContactId("c1".into()))
                .await
                .map(|_| ()),
            // A version read from the user's own account cannot guard a
            // write to the colleague's.
            account
                .contact_delete_if_version(
                    ContactId(q("colleague", "c1")),
                    Some(bifrost_types::ServerVersion::jmap_state(
                        "primary",
                        bifrost_types::ObjectType::Contact,
                        "s1".to_owned(),
                    )),
                )
                .await,
            // A share this session does not hold.
            account.contact_delete(ContactId(q("gone", "c1"))).await,
        ];
        for refused in refusals {
            refused.expect_err("refused before the wire");
        }
        assert_eq!(double.calls().len(), before, "no request was sent");
    }

    /// The create preview takes the create's route and payload checks and
    /// sends nothing: a storable payload to a held share passes, a share
    /// this session does not hold is refused as the create would be.
    #[tokio::test]
    async fn the_contact_create_preflight_routes_like_the_create_without_a_request() {
        use bifrost_types::Account as _;
        let double = OwnerDouble::new(None);
        let account = account(double.client());
        let before = double.calls().len();

        account
            .contact_create_preflight(bifrost_types::ContactCreate {
                address_book_id: Some(AddressBookId(q("colleague", "b1"))),
                display_name: Some("Ada".into()),
                ..Default::default()
            })
            .await
            .expect("a storable payload to a held share previews clean");
        let gone = bifrost_types::ContactCreate {
            address_book_id: Some(AddressBookId(q("gone", "b1"))),
            ..Default::default()
        };
        let previewed = account
            .contact_create_preflight(gone.clone())
            .await
            .expect_err("an unheld share is refused");
        assert_eq!(double.calls().len(), before, "no request was sent");
        let created = account
            .contact_create(gone)
            .await
            .expect_err("the create refuses the same way");
        assert_eq!(previewed.kind(), created.kind());
        assert_eq!(previewed.operation(), created.operation());
    }

    fn session() -> crate::core::session::Session {
        serde_json::from_value(json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000, "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000, "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8, "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256, "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:mail": {},
                "urn:ietf:params:jmap:contacts": {}
            },
            "accounts": {
                "primary": {"name": "Me", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {
                        "urn:ietf:params:jmap:mail": {},
                        "urn:ietf:params:jmap:contacts": {}
                    }},
                "colleague": {"name": "Colleague", "isPersonal": false, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:contacts": {}}}
            },
            "primaryAccounts": {
                "urn:ietf:params:jmap:mail": "primary",
                "urn:ietf:params:jmap:contacts": "primary"
            },
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("session parses")
    }

    fn tables(client: &crate::client::Client) -> (Slot<Contacts>, PimShares<Contacts>) {
        let mut shares = PimShares::default();
        shares.insert(Account::new(client.clone(), "colleague"));
        (Slot::new(client.clone(), "primary"), shares)
    }

    fn q(owner: &str, native: &str) -> String {
        JmapRef::encode(owner, native)
    }

    #[tokio::test]
    async fn the_book_listing_unions_own_and_colleague_books_under_owner_ids() {
        let double = OwnerDouble::new(None);
        let client = double.client();
        let (primary, shares) = tables(&client);
        let family = PimFamily::new(Some(&primary), &shares, "off");
        let (primary, shares) = family.all();
        let books = contacts::address_books_list(primary, shares)
            .await
            .expect("both accounts list");
        assert_eq!(
            books
                .iter()
                .map(|book| (book.id.0.clone(), book.native_id.clone(), book.is_default))
                .collect::<Vec<_>>(),
            [
                (q("primary", "b1"), "b1".to_owned(), true),
                (q("colleague", "b1"), "b1".to_owned(), false),
            ]
        );
    }

    #[tokio::test]
    async fn only_a_revoked_share_is_omitted_from_the_book_listing() {
        for (kind, omitted) in [
            ("forbidden", true),
            ("accountNotFound", true),
            ("serverFail", false),
        ] {
            let double = OwnerDouble::new(Some(kind));
            let client = double.client();
            let (primary, shares) = tables(&client);
            let family = PimFamily::new(Some(&primary), &shares, "off");
            let (primary, shares) = family.all();
            let listed = contacts::address_books_list(primary, shares).await;
            if omitted {
                let books = listed.expect("a revoked share does not fail the listing");
                assert_eq!(books.len(), 1, "{kind}");
                assert_eq!(books[0].id.0, q("primary", "b1"));
            } else {
                listed.expect_err("an unexplained share failure is not a deletion");
            }
        }
    }

    #[tokio::test]
    async fn a_colleague_book_walk_runs_in_their_account_under_owner_ids() {
        let double = OwnerDouble::new(None);
        let client = double.client();
        let (primary, shares) = tables(&client);
        let family = PimFamily::new(Some(&primary), &shares, "off");
        let book = q("colleague", "b1");
        let (route, native) = family
            .route_container(
                Some(&book),
                Operand::AddressBook,
                AccountOperation::ContactsList,
            )
            .expect("held share");
        assert_eq!(native.as_deref(), Some("b1"));
        let page = contacts::list(route, native.map(AddressBookId), None)
            .await
            .expect("page");
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id.0, q("colleague", "c1"));
        assert_eq!(page.items[0].native_id, "c1");
        assert_eq!(
            page.items[0]
                .address_book_id
                .as_ref()
                .map(|id| id.0.clone()),
            Some(q("colleague", "b1"))
        );
        assert_eq!(page.failed_ids, [q("colleague", "c2")]);
        let query = &double.calls()[0];
        assert_eq!(query.0, "ContactCard/query");
        assert_eq!(query.1["accountId"], "colleague");
        assert_eq!(query.1["filter"]["inAddressBook"], "b1");

        // The colleague walk's cursor cannot continue the user's own walk,
        // even though anchor and queryState strings would match there.
        let cursor = page.next_cursor.expect("more pages");
        let before = double.calls().len();
        let error = contacts::list(
            family
                .unscoped(AccountOperation::ContactsList)
                .expect("primary"),
            None,
            Some(cursor),
        )
        .await
        .expect_err("cursor from another account");
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert_eq!(double.calls().len(), before, "refused before I/O");
    }

    #[tokio::test]
    async fn a_book_scoped_search_constrains_the_server_query_to_that_book() {
        let double = OwnerDouble::new(None);
        let client = double.client();
        let route = ContactRoute::shared(Account::new(client, "colleague"));
        let request = ContactSearchRequest {
            address_book_id: Some(AddressBookId("b1".into())),
            ..ContactSearchRequest::new("ann")
        };
        let page = contacts::search(route, request).await.expect("search");
        assert_eq!(page.items[0].id.0, q("colleague", "c1"));
        let filter = double.calls()[0].1["filter"].to_string();
        assert!(filter.contains("\"inAddressBook\":\"b1\""), "{filter}");
        assert!(filter.contains("\"text\":\"ann\""), "{filter}");
    }

    #[test]
    fn unroutable_operands_are_refused_before_io() {
        // The test-wire `unexpected` server panics on any request.
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            session(),
        );
        let (primary, shares) = tables(&client);
        let family = PimFamily::new(Some(&primary), &shares, "off");

        let gone = q("gone", "c1");
        let Err(error) = family.route(&gone, Operand::Contact, AccountOperation::ContactGet) else {
            panic!("a departed share must not route");
        };
        assert_eq!(
            error.kind(),
            &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Contact)
        );
        assert_eq!(
            error.scope(),
            Some(&ErrorScope::Contact {
                id: ContactId(gone.clone())
            })
        );
        // BITES the legacy refusal: an id that names no account is never
        // resolved against the primary, where a same-id contact may exist.
        let Err(error) = family.route("c1", Operand::Contact, AccountOperation::ContactGet) else {
            panic!("an unqualified id must not route");
        };
        assert_eq!(
            error.kind(),
            &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Contact)
        );

        let (route, native) = family
            .route(
                &q("primary", "c1"),
                Operand::Contact,
                AccountOperation::ContactGet,
            )
            .expect("an id naming the primary routes there");
        assert!(!route.is_shared());
        assert_eq!(route.id_str(), "primary");
        assert_eq!(native, "c1");

        let colleague = q("colleague", "c1");
        let error = same_owner_destination(
            &colleague,
            Operand::Contact,
            &q("primary", "b2"),
            Operand::AddressBook,
            AccountOperation::ContactUpdate,
        )
        .expect_err("a colleague's contact cannot move into my book");
        assert!(matches!(error.kind(), AccountErrorKind::Request(_)));
        assert_eq!(
            error.scope(),
            Some(&ErrorScope::Contact {
                id: ContactId(colleague.clone())
            })
        );
        // A destination naming no account is not found, not cross-account.
        let error = same_owner_destination(
            &colleague,
            Operand::Contact,
            "b2",
            Operand::AddressBook,
            AccountOperation::ContactUpdate,
        )
        .expect_err("an unqualified destination is refused");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Contact)
        );
        assert_eq!(
            same_owner_destination(
                &colleague,
                Operand::Contact,
                &q("colleague", "b2"),
                Operand::AddressBook,
                AccountOperation::ContactUpdate,
            )
            .expect("same owner"),
            "b2"
        );
        assert_eq!(
            same_owner_destination(
                &q("primary", "c1"),
                Operand::Contact,
                &q("primary", "b2"),
                Operand::AddressBook,
                AccountOperation::ContactUpdate
            )
            .expect("both primary"),
            "b2"
        );
    }

    /// A personal account that is no longer the family primary still
    /// answers for the ids minted in it, without joining any listing.
    #[test]
    fn a_demoted_primary_still_routes_its_own_ids() {
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            session(),
        );
        let (primary, mut shares) = tables(&client);
        shares.insert_other(Account::new(client.clone(), "former"));
        let family = PimFamily::new(Some(&primary), &shares, "off");
        let (route, native) = family
            .route(
                &q("former", "c1"),
                Operand::Contact,
                AccountOperation::ContactGet,
            )
            .expect("a demoted primary routes");
        assert_eq!(route.id_str(), "former");
        assert_eq!(native, "c1");
        let (_, listed) = family.all();
        assert_eq!(listed.len(), 1, "only the colleague is a share");
    }

    #[test]
    fn a_share_only_family_refuses_unscoped_requests_and_never_qualifies_nothing() {
        let client = crate::test_wire::client(
            &crate::test_wire::server(crate::test_wire::unexpected),
            session(),
        );
        let (_, shares) = tables(&client);
        let family = PimFamily::new(None, &shares, "off");
        let error = family
            .unscoped(AccountOperation::ContactSearch)
            .map(|_| ())
            .expect_err("no primary to route to");
        assert_eq!(
            error.unsupported_reason(),
            Some(UnsupportedReason::CapabilityUnavailable)
        );
        // An id naming an account this family does not serve is a stale
        // operand in an enabled family: not found, not unavailable.
        let error = family
            .route(
                &q("primary", "c1"),
                Operand::Contact,
                AccountOperation::ContactGet,
            )
            .map(|_| ())
            .expect_err("no route to the primary");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Contact)
        );
        let (route, _) = family
            .route(
                &q("colleague", "c1"),
                Operand::Contact,
                AccountOperation::ContactGet,
            )
            .expect("the share still routes");
        assert_eq!(route.qualify(""), "");
        assert_eq!(route.qualify("x"), q("colleague", "x"));
    }
}
