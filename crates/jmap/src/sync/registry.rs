//! Session-frozen routing and the facts owned by each JMAP account.
use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use std::sync::Arc;

use bifrost_types::{
    AccountError, AccountOperation, CursorScope, MembershipScope, OpaqueChangeState, SkippedScope,
};

use crate::account::Account;
use crate::core::capability::{self, Capability};
use crate::core::id::AccountId;

use super::capabilities::ObjectLimits;
use super::foreign;
use super::foreign::{JmapRef, Owner};
use super::state_cache::StateCache;
#[cfg(test)]
use super::state_cache::{self, StateMap};

/// Account ids are opaque but registry iteration has a stable lexical order.
#[derive(Clone, Eq, PartialEq)]
struct AccountKey(AccountId);
impl Ord for AccountKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.as_str().cmp(other.0.as_str())
    }
}
impl PartialOrd for AccountKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl std::borrow::Borrow<str> for AccountKey {
    fn borrow(&self) -> &str {
        self.0.as_str()
    }
}

/// A handle and its observation cache travel together. Network metering may
/// fork a handle, but must never fork its account's observations.
pub(crate) struct Slot<C: Capability = capability::Mail> {
    pub(crate) mail: Account<C>,
    pub(crate) limits: ObjectLimits,
    pub(crate) email_states: StateCache,
    pub(crate) scopes: Vec<(CursorScope, OpaqueChangeState)>,
    pub(crate) submission: bool,
    /// Not the primary Mail account: its items carry the owner annotation
    /// and its containers the shared namespace.
    shared: bool,
    /// A seeded share: part of sync discovery (cursor scope, owner
    /// membership, push, send-as). A slot that is only reachable for object
    /// routing is not.
    discovered: bool,
}

impl<C: Capability> Clone for Slot<C> {
    fn clone(&self) -> Self {
        Self {
            mail: self.mail.clone(),
            limits: self.limits,
            email_states: self.email_states.clone(),
            scopes: self.scopes.clone(),
            submission: self.submission,
            shared: self.shared,
            discovered: self.discovered,
        }
    }
}

impl<C: Capability> Slot<C> {
    pub(crate) fn from_mail(mail: Account<C>, limits: ObjectLimits) -> Self {
        Self {
            mail,
            limits,
            email_states: StateCache::seeded(None),
            scopes: Vec::new(),
            submission: false,
            shared: false,
            discovered: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn new(client: crate::client::Client, id: impl Into<AccountId>) -> Self {
        let mail = Account::new(client, id);
        let limits = mail.client().session().object_limits();
        let primary = mail
            .client()
            .primary_account::<crate::core::capability::Mail>()
            .ok();
        let shared = primary
            .as_ref()
            .is_some_and(|primary| primary.id() != mail.id());
        let mut slot = Self::from_mail(mail, limits);
        slot.shared = shared;
        slot.discovered = shared;
        slot
    }

    /// Cross-family views keep the exact account, limits and observation cell.
    pub(crate) fn view<D: Capability>(&self) -> crate::Result<Slot<D>> {
        Ok(Slot {
            mail: self.mail.view()?,
            limits: self.limits,
            email_states: self.email_states.clone(),
            scopes: self.scopes.clone(),
            submission: self.submission,
            shared: self.shared,
            discovered: self.discovered,
        })
    }

    pub(crate) fn metered(&self) -> (Self, crate::client::ByteTally) {
        let tally = crate::client::ByteTally::default();
        (self.metered_into(&tally), tally)
    }

    pub(crate) fn metered_into(&self, tally: &crate::client::ByteTally) -> Self {
        let mut slot = self.clone();
        slot.mail = self.mail.metered_into(tally);
        slot
    }

    #[cfg(test)]
    pub(crate) fn from_test(mail: impl Into<Self>, states: StateMap) -> Self {
        mail.into().with_states(states)
    }

    #[cfg(test)]
    pub(crate) fn with_states(mut self, states: StateMap) -> Self {
        self.email_states = state_cache::cell(&states, self.mail.id_str());
        self
    }

    /// Whether this is an account other than the primary Mail account. It
    /// decides presentation (owner annotation, shared namespace), never the
    /// id encoding: every account's ids are qualified alike.
    pub(crate) fn is_shared(&self) -> bool {
        self.shared
    }

    /// The consumer form of a native id this account returned.
    pub(crate) fn public_id(&self, native: &str) -> String {
        JmapRef::encode(self.id_str(), native)
    }

    /// The native id of a handle the caller says belongs to this account.
    /// Doors route a handle by its declared owner before they get here, so a
    /// handle naming another account or none is refused rather than guessed:
    /// an Outlook user must never act on a different object that happens to
    /// share the native id.
    pub(crate) fn family_wire<'a>(
        &self,
        raw: &'a str,
        op: AccountOperation,
    ) -> Result<&'a str, AccountError> {
        let parsed = JmapRef::parse(raw);
        match parsed.owner {
            Owner::Account(owner) if owner == self.id_str() => Ok(parsed.native),
            Owner::Account(_) => Err(super::error::request_malformed(
                op,
                "handle belongs to another JMAP account",
            )),
            Owner::Legacy => Err(super::error::request_malformed(
                op,
                "handle names no JMAP account; it predates owner-qualified ids",
            )),
        }
    }

    pub(crate) fn wire<'a>(&self, raw: &'a str) -> &'a str {
        JmapRef::parse(raw).wire(self.id_str())
    }
}

// Each entry selects that capability's primary account in the session. These
// are not optional fields of a Mail slot: Contacts and Calendars can belong to
// accounts with no Mail capability at all. Shared Mail submission support lives
// on the selected Mail slot and does not change these primary-family doors.
// Shared contacts and calendars are routed through their own per-family share
// tables (`Registry::shared_contacts`, `Registry::shared_calendars`), never
// through these slots or the Mail `shared` bit.
#[derive(Default)]
pub(crate) struct Families {
    pub(crate) submission: Option<Slot<capability::Submission>>,
    pub(crate) vacation: Option<Slot<capability::VacationResponseCap>>,
    pub(crate) quota: Option<Slot<capability::Quota>>,
    pub(crate) sieve: Option<Slot<capability::Sieve>>,
    pub(crate) contacts: Option<Slot<capability::Contacts>>,
    pub(crate) calendars: Option<Slot<capability::Calendars>>,
    pub(crate) max_delayed_send: usize,
}

impl Families {
    fn states(&self, id: &AccountId) -> Option<StateCache> {
        macro_rules! find {
            ($($field:ident),+) => { $(if let Some(slot) = &self.$field {
                if slot.id() == id { return Some(slot.email_states.clone()); }
            })+ };
        }
        find!(submission, vacation, quota, sieve, contacts, calendars);
        None
    }
}

/// The only owner lookup. Departed means this session has no usable route to
/// the declared owner (not in the session, the capability withdrawn, or a
/// legacy id naming no account at all); every door refuses it before I/O and
/// never sends it to another account.
pub(crate) enum Route<'a> {
    Primary(&'a Slot),
    Shared(&'a Slot),
    Departed,
}

impl<'a> Route<'a> {
    pub(crate) fn reachable(self) -> Option<&'a Slot> {
        match self {
            Self::Primary(slot) | Self::Shared(slot) => Some(slot),
            Self::Departed => None,
        }
    }
}

/// The non-personal accounts that grant this user one PIM family (a
/// colleague's address books or calendars), keyed by JMAP accountId in
/// lexical order. Independent of Mail: a calendar-only share has no Mail
/// slot, and an account that is a Mail share may still be this family's
/// primary. The owner role is assigned here, by membership, and nowhere else.
///
/// `others` are the session's remaining accounts serving the family (a
/// personal account that is not the family primary, such as a primary
/// demoted since an earlier open). They are routable, so an id minted in
/// them still reaches them, but they are not colleagues: no listing unions
/// them.
pub(crate) struct PimShares<C: Capability> {
    accounts: BTreeMap<AccountKey, Account<C>>,
    others: BTreeMap<AccountKey, Account<C>>,
}

impl<C: Capability> Default for PimShares<C> {
    fn default() -> Self {
        Self {
            accounts: BTreeMap::new(),
            others: BTreeMap::new(),
        }
    }
}

impl<C: Capability> PimShares<C> {
    // A build with neither PIM feature discovers no PIM accounts.
    #[cfg_attr(
        not(any(feature = "contacts", feature = "calendars")),
        allow(dead_code)
    )]
    pub(crate) fn insert(&mut self, account: Account<C>) {
        self.accounts
            .insert(AccountKey(account.id().clone()), account);
    }

    #[cfg_attr(
        not(any(feature = "contacts", feature = "calendars")),
        allow(dead_code)
    )]
    pub(crate) fn insert_other(&mut self, account: Account<C>) {
        self.others
            .insert(AccountKey(account.id().clone()), account);
    }

    pub(crate) fn get(&self, id: &str) -> Option<&Account<C>> {
        self.accounts.get(id)
    }

    pub(crate) fn other(&self, id: &str) -> Option<&Account<C>> {
        self.others.get(id)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Account<C>> {
        self.accounts.values()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.accounts.is_empty() && self.others.is_empty()
    }

    /// Whether any colleague shares this family (what capabilities advertise).
    pub(crate) fn has_shares(&self) -> bool {
        !self.accounts.is_empty()
    }
}

pub(crate) struct Registry {
    pub(crate) primary: Slot,
    /// Every non-primary Mail account this session can address: seeded
    /// shares (`discovered`) and accounts that are only reachable for object
    /// routing (a share whose open-time probe failed, a separate Submission
    /// account, a personal account that is no longer primary). Sync
    /// discovery reads only the seeded ones.
    accounts: BTreeMap<AccountKey, Slot>,
    pub(crate) topology_accounts: Vec<AccountId>,
    pub(crate) topology_skips: BTreeMap<String, SkippedScope>,
    pub(crate) families: Families,
    pub(crate) shared_contacts: PimShares<capability::Contacts>,
    pub(crate) shared_calendars: PimShares<capability::Calendars>,
}

impl Registry {
    pub(crate) fn new(primary: Slot) -> Self {
        Self {
            primary,
            accounts: BTreeMap::new(),
            topology_accounts: Vec::new(),
            topology_skips: BTreeMap::new(),
            families: Families::default(),
            shared_contacts: PimShares::default(),
            shared_calendars: PimShares::default(),
        }
    }

    pub(crate) fn insert_shared(&mut self, mut slot: Slot) {
        slot.shared = true;
        slot.discovered = true;
        self.accounts
            .insert(AccountKey(slot.mail.id().clone()), slot);
    }

    /// Make a non-primary Mail account routable for objects without adding
    /// it to sync discovery. An id minted in an account the session still
    /// serves reaches that account; whether the request then succeeds is the
    /// server's answer, not a local guess. A seeded share already present
    /// keeps its slot.
    pub(crate) fn insert_reachable(&mut self, mut slot: Slot) {
        if slot.id() == self.primary.id() {
            return;
        }
        slot.shared = true;
        slot.discovered = false;
        self.accounts
            .entry(AccountKey(slot.mail.id().clone()))
            .or_insert(slot);
    }

    pub(crate) fn install_submission(&mut self, handle: Account<capability::Submission>) {
        let mut slot = self.install_family(handle);
        if slot.id() != self.primary.id() {
            slot.shared = true;
            // Outlook users opening their submitted message expect the
            // sending account, even when it has no discovered sync scope.
            if let Ok(mail) = slot.view::<capability::Mail>() {
                self.insert_reachable(mail);
            }
        }
        self.families.submission = Some(slot);
    }

    /// Optional families keep typed handles, sharing an observation cell with
    /// any family already installed for the same accountId. Never manufacture a
    /// Mail handle for a contacts-only or calendars-only account.
    pub(crate) fn install_family<C: Capability>(&mut self, handle: Account<C>) -> Slot<C> {
        let mut slot = Slot::from_mail(handle, self.primary.limits);
        if let Some(existing) = self.slot_by_id(slot.id()) {
            slot.email_states = existing.email_states.clone();
            slot.scopes = existing.scopes.clone();
            slot.shared = existing.shared;
            slot.discovered = existing.discovered;
        } else if let Some(states) = self.families.states(slot.id()) {
            slot.email_states = states;
        }
        slot
    }

    pub(crate) fn slot_by_id(&self, id: &AccountId) -> Option<&Slot> {
        if id == self.primary.mail.id() {
            Some(&self.primary)
        } else {
            self.qualified_slot(id.as_str())
        }
    }

    pub(crate) fn family<'a, C: Capability>(
        &self,
        family: &'a Option<Slot<C>>,
    ) -> Option<&'a Slot<C>> {
        family.as_ref()
    }

    /// The seeded shares: sync discovery's view of the registry.
    pub(crate) fn shared(&self) -> impl Iterator<Item = (&AccountId, &Slot)> {
        self.accounts
            .iter()
            .filter(|(_, slot)| slot.discovered)
            .map(|(key, slot)| (&key.0, slot))
    }

    pub(crate) fn shared_slot(&self, id: &str) -> Option<&Slot> {
        self.accounts.get(id).filter(|slot| slot.discovered)
    }

    /// Any non-primary Mail account this session can address.
    pub(crate) fn qualified_slot(&self, id: &str) -> Option<&Slot> {
        self.accounts.get(id)
    }

    /// Object routing: the declared owner's slot, primary or not. A legacy
    /// id, or an owner with no usable route, is Departed.
    pub(crate) fn route(&self, id: JmapRef<'_>) -> Route<'_> {
        match id.owner {
            Owner::Legacy => Route::Departed,
            Owner::Account(owner) => self.route_account(owner),
        }
    }

    /// The slot for a declared owner accountId.
    pub(crate) fn route_account(&self, owner: &str) -> Route<'_> {
        if owner == self.primary.id_str() {
            return Route::Primary(&self.primary);
        }
        self.qualified_slot(owner)
            .map_or(Route::Departed, Route::Shared)
    }

    /// Scope routing reads only the seeded shares. A `Folder` scope naming
    /// the primary (a share promoted since its cursor was stored) is
    /// Departed, so the primary's `Email/changes` is never driven by two
    /// scopes at once: its own cursor is the `Type(Email)` scope.
    pub(crate) fn route_owner(&self, owner: Owner<'_>) -> Route<'_> {
        match owner {
            Owner::Legacy => Route::Departed,
            Owner::Account(owner) => self
                .shared_slot(owner)
                .map_or(Route::Departed, Route::Shared),
        }
    }

    /// The slot that owns an object id, or `None` when this session has no
    /// usable route to it. The caller refuses `None` locally: sending the id
    /// to any other account could resolve a colliding object there.
    pub(crate) fn object(&self, raw: &str) -> Option<&Slot> {
        self.route(JmapRef::parse(raw)).reachable()
    }

    pub(crate) fn scope(&self, scope: &CursorScope) -> Route<'_> {
        match scope {
            CursorScope::Folder(folder) => self.route_owner(JmapRef::parse(&folder.0).owner),
            _ => Route::Primary(&self.primary),
        }
    }

    pub(crate) fn cursor_scopes(&self) -> Vec<CursorScope> {
        self.primary
            .scopes
            .iter()
            .chain(self.shared().flat_map(|(_, slot)| slot.scopes.iter()))
            .map(|(scope, _)| scope.clone())
            .collect()
    }

    pub(crate) fn seeded(&self, scope: &CursorScope) -> bool {
        self.scope(scope)
            .reachable()
            .is_some_and(|slot| slot.scopes.iter().any(|(seed, _)| seed == scope))
    }

    pub(crate) fn memberships(&self) -> Vec<MembershipScope> {
        self.shared()
            .map(|(id, _)| foreign::owner_tag(id.as_str()))
            .collect()
    }

    pub(crate) fn has_shared_submission(&self) -> bool {
        self.shared().any(|(_, slot)| slot.submission)
    }

    pub(crate) fn push_scope(&self, account_id: &str) -> Option<&CursorScope> {
        self.shared_slot(account_id)?
            .scopes
            .iter()
            .find_map(|(scope, _)| matches!(scope, CursorScope::Folder(_)).then_some(scope))
    }
}

impl<C: Capability> std::ops::Deref for Slot<C> {
    type Target = Account<C>;
    fn deref(&self) -> &Self::Target {
        &self.mail
    }
}

#[cfg(test)]
impl<C: Capability> From<Account<C>> for Slot<C> {
    fn from(mail: Account<C>) -> Self {
        Self::new(mail.client().clone(), mail.id().clone())
    }
}

#[cfg(test)]
impl Registry {
    pub(crate) fn from_test<H: Clone + Into<Slot>>(
        primary: impl Into<Slot>,
        shared: Arc<HashMap<AccountId, H>>,
    ) -> Self {
        let mut primary = primary.into();
        primary.shared = false;
        primary.discovered = false;
        let mut registry = Self::new(primary);
        for handle in shared.values() {
            registry.insert_shared(handle.clone().into());
        }
        registry
    }

    pub(crate) fn with_limits(mut self, limits: ObjectLimits) -> Self {
        self.primary.limits = limits;
        for slot in self.accounts.values_mut() {
            slot.limits = limits;
        }
        self
    }

    pub(crate) fn from_test_states<H: Clone + Into<Slot>>(
        primary: impl Into<Slot>,
        shared: Arc<HashMap<AccountId, H>>,
        limits: ObjectLimits,
        states: StateMap,
    ) -> Self {
        let mut registry = Self::from_test(primary, shared).with_limits(limits);
        registry.primary.email_states = state_cache::cell(&states, registry.primary.mail.id_str());
        for slot in registry.accounts.values_mut() {
            slot.email_states = state_cache::cell(&states, slot.mail.id_str());
        }
        registry
    }
}

#[cfg(test)]
pub(crate) fn test_registry(primary: &str, scopes: &[CursorScope]) -> Registry {
    let session = serde_json::from_value(serde_json::json!({
        "capabilities": {}, "accounts": {}, "primaryAccounts": {"urn:ietf:params:jmap:mail": primary},
        "username": "test", "apiUrl": "https://example.test/jmap",
        "downloadUrl": "https://example.test/{accountId}/{blobId}",
        "uploadUrl": "https://example.test/{accountId}",
        "eventSourceUrl": "https://example.test/events", "state": "s1"
    })).unwrap();
    // The fixture must not perform I/O: every door panics.
    let client = crate::test_wire::client(
        &crate::test_wire::server(crate::test_wire::unexpected),
        session,
    );
    let mut registry = Registry::new(Slot::new(client.clone(), primary));
    for kind in [
        bifrost_types::ObjectType::Email,
        bifrost_types::ObjectType::Mailbox,
    ] {
        let scope = CursorScope::Type(kind);
        if scopes.contains(&scope) {
            registry.primary.scopes.push((
                scope.clone(),
                super::state::encode_for_scope(&scope, primary, "s1".to_owned()).unwrap(),
            ));
        }
    }
    for scope in scopes {
        if let CursorScope::Folder(folder) = scope {
            let parsed = JmapRef::parse(&folder.0);
            if let Owner::Account(owner) = parsed.owner {
                let key = AccountKey(AccountId::new(owner));
                let slot = registry.accounts.entry(key).or_insert_with(|| {
                    let mut slot = Slot::new(client.clone(), owner);
                    slot.shared = true;
                    slot.discovered = true;
                    slot
                });
                slot.scopes.push((
                    scope.clone(),
                    super::state::encode_for_scope(scope, owner, "s1".to_owned()).unwrap(),
                ));
            }
        }
    }
    registry
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{FolderId, ObjectType, PrincipalId};

    fn scope(owner: &str) -> CursorScope {
        CursorScope::Folder(foreign::encode_foreign_account(owner))
    }

    #[test]
    fn cursor_scopes_lead_with_seeded_type_scopes_then_sorted_foreign() {
        let scopes = [
            scope("zeta"),
            CursorScope::Type(ObjectType::Mailbox),
            scope("alpha"),
            CursorScope::Type(ObjectType::Email),
        ];
        assert_eq!(
            test_registry("primary", &scopes).cursor_scopes(),
            vec![
                CursorScope::Type(ObjectType::Email),
                CursorScope::Type(ObjectType::Mailbox),
                scope("alpha"),
                scope("zeta")
            ]
        );
    }
    #[test]
    fn cursor_scope_order_does_not_depend_on_seed_iteration_order() {
        let forward = [scope("a"), scope("b"), scope("c")];
        let reverse: Vec<_> = forward.iter().rev().cloned().collect();
        assert_eq!(
            test_registry("primary", &forward).cursor_scopes(),
            test_registry("primary", &reverse).cursor_scopes()
        );
    }
    #[test]
    fn an_unseeded_type_scope_is_not_discovered() {
        assert_eq!(
            test_registry("primary", &[CursorScope::Type(ObjectType::Email)]).cursor_scopes(),
            vec![CursorScope::Type(ObjectType::Email)]
        );
        assert!(test_registry("primary", &[]).cursor_scopes().is_empty());
    }
    #[test]
    fn discovery_uses_owner_memberships_and_deduplicates_legacy_mailboxes() {
        let scopes = [
            scope("b"),
            scope("a"),
            CursorScope::Folder(foreign::encode_foreign("a", "inbox")),
        ];
        assert_eq!(
            test_registry("primary", &scopes).memberships(),
            vec![
                MembershipScope::Owner(PrincipalId("a".into())),
                MembershipScope::Owner(PrincipalId("b".into()))
            ]
        );
    }
    #[test]
    fn object_and_scope_routes_follow_the_declared_owner() {
        let registry = test_registry("primary", &[scope("shared")]);
        for native in ["M1", "T1", "B1", "inbox", ""] {
            let raw = foreign::encode_object("shared", native);
            let slot = registry.object(&raw).expect("held share");
            assert_eq!(slot.id_str(), "shared");
            assert_eq!(slot.wire(&raw), native);
            let own = foreign::encode_object("primary", native);
            let slot = registry.object(&own).expect("primary");
            assert_eq!(slot.id_str(), "primary");
            assert_eq!(slot.wire(&own), native);
            // An unqualified id names no account: it is never the primary's.
            assert!(registry.object(native).is_none());
            let departed = foreign::encode_object("gone", native);
            assert!(matches!(
                registry.route(JmapRef::parse(&departed)),
                Route::Departed
            ));
            assert!(registry.object(&departed).is_none());
        }
        assert!(matches!(registry.scope(&scope("shared")), Route::Shared(_)));
        assert!(matches!(registry.scope(&scope("gone")), Route::Departed));
        assert!(matches!(
            registry.scope(&CursorScope::Type(ObjectType::Email)),
            Route::Primary(_)
        ));
        assert!(matches!(
            registry.scope(&CursorScope::Folder(FolderId("bare".into()))),
            Route::Departed
        ));
        assert_eq!(registry.push_scope("shared"), Some(&scope("shared")));
        assert_eq!(registry.push_scope("gone"), None);
    }

    /// BITES the share-only scope routing: a `Folder` scope naming the
    /// primary (a share since promoted) must not drive the primary's
    /// `Email/changes` beside its `Type(Email)` cursor.
    #[test]
    fn a_folder_scope_naming_the_primary_is_departed() {
        let registry = test_registry("primary", &[scope("shared")]);
        assert!(matches!(registry.scope(&scope("primary")), Route::Departed));
    }

    /// An account reachable only for object routing routes objects but
    /// joins no sync discovery.
    #[test]
    fn a_reachable_account_routes_objects_without_joining_discovery() {
        let mut registry = test_registry("primary", &[scope("shared")]);
        let client = registry.primary.client().clone();
        registry.insert_reachable(Slot::from_mail(
            Account::new(client, "former"),
            registry.primary.limits,
        ));
        let id = foreign::encode_object("former", "M1");
        let slot = registry.object(&id).expect("reachable");
        assert_eq!(slot.id_str(), "former");
        assert!(slot.is_shared());
        assert!(matches!(registry.scope(&scope("former")), Route::Departed));
        assert_eq!(registry.shared().count(), 1);
        assert_eq!(
            registry.memberships(),
            vec![MembershipScope::Owner(PrincipalId("shared".into()))]
        );
    }
    #[tokio::test]
    async fn slots_keep_state_and_family_selection_with_their_account() {
        let mut registry = test_registry("primary", &[scope("shared")]);
        registry
            .primary
            .email_states
            .observe_probe(None, "primary-state".into())
            .await;
        let shared = registry.shared_slot("shared").unwrap();
        shared
            .email_states
            .observe_probe(None, "shared-state".into())
            .await;
        let metered = shared.metered().0;
        metered
            .email_states
            .observe_set(Some(("shared-state".into(), "shared-next".into())))
            .await;
        assert_eq!(
            shared.email_states.guard().await.as_deref(),
            Some("shared-next")
        );
        assert_eq!(
            registry.primary.email_states.guard().await.as_deref(),
            Some("primary-state")
        );
        registry.families.submission = Some(registry.install_family(Account::<
            capability::Submission,
        >::new(
            registry.primary.client().clone(),
            "primary",
        )));
        assert_eq!(
            registry
                .family(&registry.families.submission)
                .unwrap()
                .email_states
                .guard()
                .await
                .as_deref(),
            Some("primary-state")
        );
        let other = Account::<capability::Submission>::new(
            registry.primary.client().clone(),
            "submission-only",
        );
        registry.families.submission = Some(registry.install_family(other));
        assert_eq!(
            registry
                .family(&registry.families.submission)
                .unwrap()
                .id_str(),
            "submission-only"
        );
        assert_eq!(registry.shared().count(), 1);
        assert_eq!(registry.cursor_scopes(), vec![scope("shared")]);
    }
}
