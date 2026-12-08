use bifrost_types::container::FolderRole;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use crate::types::set::UidSet;
use crate::types::{MailboxAttribute, MailboxInfo, MailboxName, UidRange};

use super::FolderCursor;

/// One folder incarnation. The per-concern state stays bundled behind one
/// `Arc` on purpose: a delete or recreate replaces the entry, dropping
/// cursor, selection observation, MODSEQ cache and last-seen together, so
/// splitting them into parallel per-concern maps would restate that lifetime
/// rule once per map. Each concern keeps its own private lock and accessors.
/// Work that began on an entry records its observations on that entry, not
/// on whatever a later name lookup returns.
pub(crate) struct FolderEntry {
    pub(crate) name: MailboxName,
    /// The LIST-derived facts that a mid-session LIST/IDLE announcement can
    /// change for an unchanged mailbox epoch. Held behind a lock rather than
    /// as plain fields so a refresh mutates the entry every holder already
    /// shares. Swapping in a replacement `Arc<FolderEntry>` instead would
    /// lose any cursor or MODSEQ write a task performed through an `Arc` it
    /// had cloned before the swap.
    listing: RwLock<FolderListing>,
    /// `Some(owner)` for a shared/other-user folder discovered under a
    /// non-personal namespace; `None` for the account's own personal
    /// folders. Drives `MembershipScope::Owner` tagging and
    /// `ErrorScope::Mailbox` scoping on revocation.
    pub(crate) shared_owner: Option<bifrost_types::PrincipalId>,
    /// The MYRIGHTS rights set observed for this folder at discovery, when
    /// the server advertises ACL and answered. `None` means "not
    /// reported" (no ACL capability, MYRIGHTS failed, or a personal folder
    /// we never probed) - distinct from an explicit empty rights set.
    /// Projected onto `Container::rights` by `containers_list`; the
    /// authoritative per-operation gate is still the live `NO [ACL]`.
    pub(crate) rights: Option<crate::types::MailboxRights>,
    cursor: RwLock<Option<FolderCursor>>,
    selection: RwLock<SelectionObservation>,
    completed_retained_walk: AtomicBool,
    modseq_by_uid: RwLock<ModSeqCache>,
    last_seen: Mutex<Option<Instant>>,
}

/// Sticky describes only the last successful selection, not epoch continuity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UidStickiness {
    Unobserved,
    Sticky,
    NotSticky,
}

struct SelectionObservation {
    issued: u64,
    applied: u64,
    stickiness: UidStickiness,
    inventory_hint: Option<(crate::types::UidValidity, u32)>,
}

/// The mutable, LIST-sourced projection of one folder.
#[derive(Debug, Clone)]
pub(crate) struct FolderListing {
    pub(crate) selectable: bool,
    pub(crate) delimiter: Option<char>,
    pub(crate) attributes: Vec<MailboxAttribute>,
}

/// Per-folder ceiling on the opportunistic MODSEQ cache. Inventory walks
/// every UID in a mailbox, so without a bound a 500k-message folder holds a
/// permanent multi-MB map per folder for a cache that only ever saves a
/// round trip on `STORE UNCHANGEDSINCE`.
const MODSEQ_CACHE_CAPACITY: usize = 50_000;
/// What a prune leaves behind, so the eviction sort is amortised over many
/// inserts rather than running on every one past the ceiling.
const MODSEQ_CACHE_TARGET: usize = 40_000;

#[derive(Debug, Default, Clone)]
struct ModSeqCache {
    uidvalidity: Option<crate::types::UidValidity>,
    by_uid: HashMap<crate::types::Uid, crate::types::ModSeq>,
}

impl ModSeqCache {
    /// Evict down to `MODSEQ_CACHE_TARGET`, keeping the highest UIDs.
    ///
    /// UID order is arrival order in IMAP, and mutations overwhelmingly
    /// target recent mail, so "highest UID" is the cheap stand-in for
    /// "most likely to be asked for" - no access-order bookkeeping on a
    /// cache whose whole point is being free to maintain. A miss costs an
    /// unprotected STORE, which is the documented cold-cache behaviour.
    fn prune(&mut self) {
        if self.by_uid.len() <= MODSEQ_CACHE_CAPACITY {
            return;
        }
        let mut uids: Vec<crate::types::Uid> = self.by_uid.keys().copied().collect();
        let evict = uids.len() - MODSEQ_CACHE_TARGET;
        uids.select_nth_unstable(evict);
        for uid in &uids[..evict] {
            self.by_uid.remove(uid);
        }
    }
}

fn listing_from_info(
    info: &MailboxInfo,
    rights: Option<&crate::types::MailboxRights>,
) -> FolderListing {
    let listed_selectable = !info.attributes.iter().any(|attr| {
        matches!(
            attr,
            MailboxAttribute::NoSelect | MailboxAttribute::NonExistent
        )
    });
    FolderListing {
        selectable: shared_folder_is_selectable(listed_selectable, rights),
        delimiter: info.delimiter,
        attributes: info.attributes.clone(),
    }
}

impl FolderEntry {
    pub(crate) fn from_mailbox(info: MailboxInfo) -> Self {
        Self::from_mailbox_with_owner(info, None)
    }

    pub(crate) fn from_mailbox_with_owner(
        info: MailboxInfo,
        shared_owner: Option<bifrost_types::PrincipalId>,
    ) -> Self {
        Self::from_mailbox_with_owner_rights(info, shared_owner, None)
    }

    pub(crate) fn from_mailbox_with_owner_rights(
        info: MailboxInfo,
        shared_owner: Option<bifrost_types::PrincipalId>,
        rights: Option<crate::types::MailboxRights>,
    ) -> Self {
        let listing = listing_from_info(&info, rights.as_ref());
        Self {
            name: info.name,
            listing: RwLock::new(listing),
            shared_owner,
            rights,
            cursor: RwLock::new(None),
            selection: RwLock::new(SelectionObservation {
                issued: 0,
                applied: 0,
                stickiness: UidStickiness::Unobserved,
                inventory_hint: None,
            }),
            modseq_by_uid: RwLock::new(ModSeqCache::default()),
            completed_retained_walk: AtomicBool::new(false),
            last_seen: Mutex::new(None),
        }
    }

    pub(super) fn record_retained_walk(&self) {
        self.completed_retained_walk.store(true, Ordering::Relaxed);
    }

    pub(super) fn completed_retained_walk(&self) -> bool {
        self.completed_retained_walk.load(Ordering::Relaxed)
    }

    /// One coherent copy of the LIST projection. A decision that reads more
    /// than one listing fact takes this once: separate accessor calls can
    /// straddle a `refresh_listing` and combine facts no announcement held.
    pub(crate) fn listing(&self) -> FolderListing {
        self.listing
            .read()
            .expect("folder listing lock poisoned")
            .clone()
    }

    pub(crate) fn selectable(&self) -> bool {
        self.listing
            .read()
            .expect("folder listing lock poisoned")
            .selectable
    }

    pub(crate) fn delimiter(&self) -> Option<char> {
        self.listing
            .read()
            .expect("folder listing lock poisoned")
            .delimiter
    }

    pub(crate) fn attributes(&self) -> Vec<MailboxAttribute> {
        self.listing
            .read()
            .expect("folder listing lock poisoned")
            .attributes
            .clone()
    }

    /// Apply a same-name LIST/IDLE re-announcement to this entry in place.
    ///
    /// The announcement is the same UIDVALIDITY epoch, so cursor, MODSEQ
    /// cache, and last-seen stay untouched; only the LIST projection moves.
    /// Mutating through the shared `Arc` is the point: another task may be
    /// holding this same entry across an await and recording a cursor or a
    /// MODSEQ, and those writes must not be discarded by the refresh.
    pub(crate) fn refresh_listing(&self, info: &MailboxInfo) {
        *self.listing.write().expect("folder listing lock poisoned") =
            listing_from_info(info, self.rights.as_ref());
    }

    /// Number attempts before awaiting SELECT, so completion order cannot
    /// roll back a newer successful observation. Failed attempts publish nothing.
    pub(crate) fn begin_selection(&self) -> u64 {
        let mut observation = self.selection.write().expect("selection lock poisoned");
        observation.issued = observation
            .issued
            .checked_add(1)
            .expect("selection sequence exhausted");
        observation.issued
    }

    pub(crate) fn observe_selection(
        &self,
        sequence: u64,
        selected: &crate::types::SelectedMailbox,
    ) {
        let mut observation = self.selection.write().expect("selection lock poisoned");
        if sequence <= observation.applied {
            return;
        }
        observation.applied = sequence;
        observation.stickiness = if selected.uid_not_sticky {
            UidStickiness::NotSticky
        } else {
            UidStickiness::Sticky
        };
        // Only this incarnation's observations qualify. A missing ceiling
        // still records stickiness, but cannot authorize UID partition planning.
        observation.inventory_hint = if selected.uid_not_sticky {
            None
        } else {
            selected
                .uid_validity
                .zip(selected.uid_next)
                .map(|(epoch, next)| (epoch, next.get() - 1))
        };
    }

    pub(crate) fn uid_stickiness(&self) -> UidStickiness {
        self.selection
            .read()
            .expect("selection lock poisoned")
            .stickiness
    }

    /// The plan for this folder in `view`, the pinned view of the account's
    /// sessions: the windows the engine cuts from it carry the view, and a
    /// walk refuses a window of another view.
    pub(crate) fn inventory_partitioning(
        &self,
        view: bifrost_types::ImapMessageView,
    ) -> bifrost_types::InventoryPartitioning {
        let hint = self
            .selection
            .read()
            .expect("selection lock poisoned")
            .inventory_hint;
        match hint {
            Some((epoch, mut max_uid)) => {
                if let Some(cursor) = self.cursor() {
                    if cursor.uidvalidity() != epoch {
                        return bifrost_types::InventoryPartitioning::Full;
                    }
                    // A FETCH/SEARCH after SELECT can discover arrivals above
                    // its ceiling. Retain every UID in our completed baseline.
                    if let Some(known_max) = cursor.known_uids().typed_ranges().last() {
                        max_uid = max_uid.max(known_max.end().get());
                    }
                }
                bifrost_types::InventoryPartitioning::UidRange {
                    max_uid: Some(max_uid),
                    view,
                    uid_validity: epoch.get(),
                }
            }
            None => bifrost_types::InventoryPartitioning::Full,
        }
    }

    pub(crate) fn cursor(&self) -> Option<FolderCursor> {
        self.cursor
            .read()
            .expect("folder cursor lock poisoned")
            .clone()
    }

    pub(crate) fn set_cursor(&self, cursor: FolderCursor) {
        *self.cursor.write().expect("folder cursor lock poisoned") = Some(cursor);
    }

    pub(crate) fn modseq(
        &self,
        uidvalidity: crate::types::UidValidity,
        uid: u32,
    ) -> Option<crate::types::ModSeq> {
        let cache = self
            .modseq_by_uid
            .read()
            .expect("folder modseq lock poisoned");
        if cache.uidvalidity != Some(uidvalidity) {
            return None;
        }
        cache.by_uid.get(&crate::types::Uid::new(uid)?).copied()
    }

    pub(crate) fn record_modseq(
        &self,
        uidvalidity: crate::types::UidValidity,
        uid: u32,
        modseq: impl Into<crate::types::ModSeqValzer>,
    ) -> Result<(), crate::Error> {
        // A server's zero observation is retained through FETCH merging, but
        // is not a concurrency guard. Users still receive mail when this
        // optional hint is unavailable; the cache retains positive state only.
        let (Some(uid), Some(modseq)) = (
            crate::types::Uid::new(uid),
            crate::types::ModSeq::new(modseq.into().get()),
        ) else {
            return Ok(());
        };
        let mut modseqs = self
            .modseq_by_uid
            .write()
            .map_err(|_| crate::Error::Internal {
                kind: crate::error::InternalFailure::Invariant(
                    "folder modseq lock poisoned".into(),
                ),
                mid_exchange: None,
            })?;
        if modseqs.uidvalidity != Some(uidvalidity) {
            modseqs.uidvalidity = Some(uidvalidity);
            modseqs.by_uid.clear();
        }
        modseqs.by_uid.insert(uid, modseq);
        modseqs.prune();
        Ok(())
    }

    pub(crate) fn clear_modseqs(&self, uidvalidity: crate::types::UidValidity, uids: &[u32]) {
        let mut modseqs = self
            .modseq_by_uid
            .write()
            .expect("folder modseq lock poisoned");
        if modseqs.uidvalidity != Some(uidvalidity) {
            return;
        }
        for uid in uids {
            if let Some(uid) = crate::types::Uid::new(*uid) {
                modseqs.by_uid.remove(&uid);
            }
        }
    }

    /// Clear only cached keys covered by the wire ranges. Work is bounded
    /// by cache size, even for a VANISHED span covering the whole UID space.
    pub(crate) fn clear_modseq_ranges(
        &self,
        uidvalidity: crate::types::UidValidity,
        ranges: &[UidRange],
    ) {
        let removed = UidSet::from_ranges(ranges.to_vec());
        let mut modseqs = self
            .modseq_by_uid
            .write()
            .expect("folder modseq lock poisoned");
        if modseqs.uidvalidity == Some(uidvalidity) {
            modseqs.by_uid.retain(|uid, _| !removed.contains(uid.get()));
        }
    }

    pub(crate) fn mark_seen(&self) {
        *self
            .last_seen
            .lock()
            .expect("folder last_seen lock poisoned") = Some(Instant::now());
    }

    pub(crate) fn last_seen(&self) -> Option<Instant> {
        *self
            .last_seen
            .lock()
            .expect("folder last_seen lock poisoned")
    }
}

/// One shared/other-user folder discovered under a non-personal
/// namespace, carrying its owning mailbox identity (for membership tagging
/// and scoped recovery) plus the MYRIGHTS rights set observed at
/// discovery, when the server reported one.
pub(crate) struct SharedFolderEntry {
    pub(crate) info: MailboxInfo,
    /// The owning mailbox. For an other-user namespace (root `#user/`),
    /// this is the per-principal segment that follows the root in each
    /// folder's own path - `#user/alice/INBOX` -> `PrincipalId("alice")` -
    /// so distinct users get distinct owners. For a shared namespace
    /// (root `#shared.`), all folders share one owner, the root minus its
    /// trailing delimiter -> `PrincipalId("#shared")`.
    pub(crate) owner: bifrost_types::PrincipalId,
    /// The parsed MYRIGHTS set, or `None` when the server did not report
    /// one (no ACL capability, or MYRIGHTS failed and discovery deferred
    /// to SELECT).
    pub(crate) rights: Option<crate::types::MailboxRights>,
    /// The NAMESPACE prefix this folder was enumerated under (`#user/`,
    /// `Shared/`, ...). Carried so `ingest_shared` can tell a folder that
    /// genuinely lives in a non-personal namespace from a candidate a
    /// misbehaving server echoed out of the personal namespace.
    pub(crate) namespace_prefix: String,
}

/// One namespace root the server advertised in its NAMESPACE answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NamespaceRoot {
    pub(crate) prefix: String,
    pub(crate) delimiter: Option<char>,
}

/// One advertised non-personal namespace root.
#[derive(Debug, Clone)]
pub(crate) struct ForeignNamespace {
    pub(crate) root: NamespaceRoot,
    /// An other-user root (`#user/`, `~`) names one principal per folder
    /// path; a shared root (`#shared/`) is one owner for its whole tree.
    pub(crate) other_user: bool,
}

impl ForeignNamespace {
    /// The owning principal of `name`, which the caller has already placed
    /// inside this namespace by textual prefix.
    ///
    /// An other-user prefix need not end on a hierarchy boundary: RFC 2342
    /// example 5.4 advertises `~` with delimiter `/`, under which
    /// `~alice/INBOX` belongs to `alice`. The principal is therefore read
    /// by removing the exact prefix and taking the next hierarchy segment.
    fn owner_of(&self, name: &str) -> bifrost_types::PrincipalId {
        let root = &self.root;
        if !self.other_user {
            return super::factory::mailbox_owner_for(&root.prefix, root.delimiter);
        }
        super::factory::mailbox_owner_from_other_user_path(name, &root.prefix, root.delimiter)
    }
}

/// What the account learned from NAMESPACE at open, kept for the life of the
/// registry so every later registration classifies ownership by the same
/// rule discovery used.
///
/// `Known` describes the ADVERTISED surface only: RFC 2342 lets a server
/// expose a subset of its namespaces, so a path matching no advertised root
/// is `Ownership::Unknown`, never proof of a personal folder. Empty foreign
/// prefixes carry topology evidence only, since we cannot enumerate them
/// separately or derive an owner from them.
#[derive(Debug, Clone, Default)]
pub(crate) enum NamespaceKnowledge {
    /// NAMESPACE unsupported or failed.
    #[default]
    Unknown,
    Known {
        personal: Vec<NamespaceRoot>,
        foreign: Vec<ForeignNamespace>,
    },
}

/// The registry's ownership verdict for one mailbox path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ownership {
    Personal,
    Foreign {
        owner: bifrost_types::PrincipalId,
        /// The winning (most specific) foreign prefix.
        prefix: String,
    },
    Unknown,
}

impl NamespaceKnowledge {
    pub(crate) fn from_response(response: &crate::types::NamespaceResponse) -> Self {
        let root = |descriptor: &crate::types::response::NamespaceDescriptor| NamespaceRoot {
            prefix: descriptor.prefix.clone(),
            delimiter: descriptor.delimiter,
        };
        let foreign = response
            .other
            .iter()
            .map(|d| (d, true))
            .chain(response.shared.iter().map(|d| (d, false)))
            .map(|(d, other_user)| ForeignNamespace {
                root: root(d),
                other_user,
            })
            .collect();
        Self::Known {
            personal: response.personal.iter().map(root).collect(),
            foreign,
        }
    }

    pub(super) fn personal_root(&self, name: &str) -> Option<&NamespaceRoot> {
        let Self::Known { personal, .. } = self else {
            return None;
        };
        if name.eq_ignore_ascii_case("INBOX") {
            return personal
                .iter()
                .find(|root| {
                    root.delimiter
                        .and_then(|delimiter| root.prefix.strip_suffix(delimiter))
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("INBOX"))
                })
                .or_else(|| personal.iter().find(|root| root.prefix.is_empty()))
                .or(match personal.as_slice() {
                    [root] => Some(root),
                    _ => None,
                });
        }
        personal
            .iter()
            .filter(|root| name.starts_with(root.prefix.as_str()))
            .max_by_key(|root| root.prefix.len())
    }

    pub(super) fn foreign_root(&self, name: &str) -> Option<&ForeignNamespace> {
        let Self::Known { foreign, .. } = self else {
            return None;
        };
        if name.eq_ignore_ascii_case("INBOX") {
            return None;
        }
        let best = foreign
            .iter()
            .filter(|ns| !ns.root.prefix.is_empty() && name.starts_with(ns.root.prefix.as_str()))
            .max_by_key(|ns| ns.root.prefix.len())?;
        self.personal_root(name)
            .is_none_or(|root| best.root.prefix.len() >= root.prefix.len())
            .then_some(best)
    }

    /// Classify `name` by the most specific advertised root it lies under,
    /// by textual prefix (RFC 2342 prefixes need not end on a hierarchy
    /// boundary). Specificity runs across personal and foreign roots alike,
    /// so a broad foreign root cannot claim a more specific personal tree;
    /// a foreign root wins a tie. Exact INBOX is personal by protocol.
    pub(crate) fn classify(&self, name: &str) -> Ownership {
        if name.eq_ignore_ascii_case("INBOX") {
            return Ownership::Personal;
        }
        if let Some(ns) = self.foreign_root(name) {
            Ownership::Foreign {
                owner: ns.owner_of(name),
                prefix: ns.root.prefix.clone(),
            }
        } else if self.personal_root(name).is_some() {
            Ownership::Personal
        } else {
            Ownership::Unknown
        }
    }
}

/// Whether a shared-namespace candidate outranks an identically-named entry
/// the personal LIST already produced.
///
/// True exactly when the candidate's path actually lies under the non-empty
/// NAMESPACE prefix it was enumerated with. That prefix is the server's own
/// declaration that the path is not personal, so the overlap is the personal
/// LIST over-reporting (RFC 2342 leaves `LIST "" "*"` free to include
/// non-personal namespaces, and several servers do), not a shared probe
/// leaking personal folders.
///
/// False for an empty prefix or a path outside it, which is the case a
/// reference/pattern-ignoring server produces: those candidates must not
/// demote a genuine personal folder.
///
/// Pure so the precedence rule is unit-pinnable without a live server.
pub(crate) fn shared_overrides_personal(name: &str, namespace_prefix: &str) -> bool {
    !namespace_prefix.is_empty() && name.starts_with(namespace_prefix)
}

/// The trailing path segment of a mailbox name under the server's own
/// hierarchy delimiter.
///
/// Shared by the registry's role-name fallback and its callers.
///
/// A `None` delimiter declares a flat namespace. Enterprise users expect a
/// literal name such as `Projects/Sent` to stay an ordinary folder rather
/// than receive account Sent copies based on a hierarchy the server denies.
///
/// Pure so the delimiter rule is unit-pinnable without a live server.
pub(crate) fn leaf_name(name: &str, delimiter: Option<char>) -> &str {
    crate::types::mailbox::SpecialUse::leaf_name(name, delimiter)
}

/// Whether a folder may be SELECTed, given LIST's own selectability
/// (`\Noselect` / `\NonExistent`) and the MYRIGHTS set discovery captured.
///
/// This is where the RFC 4314 read decision lands. Shared-folder discovery
/// used to enforce it by DROPPING an unreadable candidate from the shared
/// set, which silently demoted it: the personal `LIST "" "*"` is free to
/// echo the non-personal namespaces (RFC 2342), so the dropped path stayed
/// registered as that listing's bare entry, with no owner, no `Shared`
/// namespace, and no rights - a read-only share presenting as a writable
/// personal folder. Keeping the entry and clearing `selectable` instead
/// preserves the identity (owner, namespace, rights reach
/// `containers_list`) while still keeping the folder out of
/// `discover_cursor_scopes`, which filters on exactly this flag: no cursor
/// scope is created for a mailbox we cannot SELECT.
///
/// `None` rights means unreported (personal folder, no ACL capability, or a
/// MYRIGHTS failure that deferred to SELECT) and never gates.
///
/// Pure so the selectability decision is unit-pinnable without a server.
pub(crate) fn shared_folder_is_selectable(
    listed_selectable: bool,
    rights: Option<&crate::types::MailboxRights>,
) -> bool {
    listed_selectable && rights.is_none_or(crate::types::MailboxRights::can_read)
}

#[derive(Default)]
pub(crate) struct FolderRegistry {
    by_name: RwLock<HashMap<MailboxName, Arc<FolderEntry>>>,
    /// Set once at open. Ownership must survive a folder's incarnations: a
    /// shared folder deleted and created again has no superseded entry to
    /// inherit from, and only these roots still say it is not personal.
    namespaces: NamespaceKnowledge,
    /// Serializes every personal re-LIST from the LIST command through its
    /// publication, so snapshots land in the order they were taken: without
    /// it, a LIST taken before a hierarchy write committed could publish
    /// after one taken since, and silently drop the new folder.
    personal_lane: tokio::sync::Mutex<()>,
    /// Shared refresh targets retained across failed LISTs. A delimiter adds
    /// a descendant probe to the exact-name probe.
    shared_refresh: std::sync::Mutex<HashMap<MailboxName, Option<char>>>,
    /// Bumped when a hierarchy write may have changed the server's personal
    /// tree and no re-LIST after it published (its refresh failed, or the
    /// write's outcome is unknown). Stale while it exceeds `reconciled`.
    stale_generation: std::sync::atomic::AtomicU64,
    /// The highest `stale_generation` a successful re-LIST sampled before
    /// its LIST and then published.
    reconciled: std::sync::atomic::AtomicU64,
}

/// Holds the personal re-LIST lane; see [`FolderRegistry::personal_lane`].
pub(crate) struct PersonalRelist<'a> {
    registry: &'a FolderRegistry,
    generation: u64,
    _lane: tokio::sync::MutexGuard<'a, ()>,
}

impl PersonalRelist<'_> {
    /// Publish a personal LIST taken while this lane was held. Clears only
    /// the staleness marked before the lane was entered: a write that marks
    /// while the LIST is running keeps the registry stale.
    #[cfg(test)]
    pub(crate) fn publish(self, folders: Vec<MailboxInfo>) {
        self.publish_with_shared(folders, Vec::new());
    }

    pub(crate) fn queue_shared(&self, name: &MailboxName, subtree: Option<char>) {
        if self
            .registry
            .get(name)
            .is_some_and(|entry| entry.shared_owner.is_some())
            || self.registry.derived_owner(name).is_some()
        {
            self.registry
                .shared_refresh
                .lock()
                .expect("shared refresh lock poisoned")
                .entry(name.clone())
                .and_modify(|current| *current = subtree.or(*current))
                .or_insert(subtree);
        }
    }

    pub(crate) fn pending_shared(&self) -> Vec<(MailboxName, Option<char>)> {
        let mut names: Vec<_> = self
            .registry
            .shared_refresh
            .lock()
            .expect("shared refresh lock poisoned")
            .iter()
            .map(|(name, delimiter)| (name.clone(), *delimiter))
            .collect();
        names.sort_by(|(a, _), (b, _)| a.cmp_account_order(b));
        names
    }

    pub(crate) fn publish_with_shared(
        &self,
        folders: Vec<MailboxInfo>,
        shared: Vec<(MailboxName, Option<MailboxInfo>)>,
    ) {
        self.registry.replace_listing(folders, shared);
        self.registry
            .shared_refresh
            .lock()
            .expect("shared refresh lock poisoned")
            .clear();
        self.registry
            .reconciled
            .fetch_max(self.generation, std::sync::atomic::Ordering::AcqRel);
    }
}

fn role_from_special_use(role: crate::types::mailbox::SpecialUse) -> Option<FolderRole> {
    use crate::types::mailbox::SpecialUse;
    match role {
        SpecialUse::Inbox => Some(FolderRole::Inbox),
        SpecialUse::Sent => Some(FolderRole::Sent),
        SpecialUse::Drafts => Some(FolderRole::Drafts),
        SpecialUse::Archive => Some(FolderRole::Archive),
        SpecialUse::Trash => Some(FolderRole::Trash),
        SpecialUse::Junk => Some(FolderRole::Spam),
        SpecialUse::All | SpecialUse::Flagged | SpecialUse::Important => None,
    }
}

fn folder_role_from_attributes(attributes: &[MailboxAttribute]) -> Option<FolderRole> {
    crate::types::mailbox::SpecialUse::from_attributes(attributes).and_then(role_from_special_use)
}

pub(crate) fn folder_role(
    attributes: &[MailboxAttribute],
    name: &str,
    delimiter: Option<char>,
) -> Option<FolderRole> {
    // Recognized attributes without a unified role still suppress name fallback:
    // a server's All mailbox named Sent must not receive enterprise Sent copies.
    crate::types::mailbox::SpecialUse::classify(attributes, name, delimiter)
        .and_then(role_from_special_use)
}

// Enterprise users expect Sent copies and Trash moves to stay in their own mailbox.
// All account role consumers share this resolver, including capability discovery.
pub(crate) fn role_folder_from_entries(
    entries: Vec<std::sync::Arc<FolderEntry>>,
    role: FolderRole,
) -> Option<MailboxName> {
    entries
        .iter()
        .filter(|entry| entry.shared_owner.is_none())
        .filter_map(|entry| role_candidate(&entry.name, &entry.listing(), role))
        .min_by(|left, right| {
            // Distinct wire addresses can decode to the same display name.
            // Use the stable mailbox order last so registry iteration cannot
            // decide which address represents the role.
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.cmp_account_order(right.1))
        })
        .map(|(_, name)| name.clone())
}

/// Eligibility and rank of one personal entry for `role`, decided from ONE
/// listing snapshot so selectability, role and rank describe the same
/// announcement. Rank 0 is a SPECIAL-USE match, 1 the name fallback.
fn role_candidate<'a>(
    name: &'a MailboxName,
    listing: &FolderListing,
    role: FolderRole,
) -> Option<(u8, &'a MailboxName)> {
    if !listing.selectable
        || folder_role(&listing.attributes, name.as_str(), listing.delimiter) != Some(role)
    {
        return None;
    }
    let rank = u8::from(folder_role_from_attributes(&listing.attributes) != Some(role));
    Some((rank, name))
}

impl FolderRegistry {
    pub(crate) fn role_folder(&self, role: FolderRole) -> Option<MailboxName> {
        role_folder_from_entries(self.entries(), role)
    }

    /// The role folder together with the entry it resolved to, read from one
    /// snapshot so the name and the incarnation cannot come from different
    /// registry states.
    pub(crate) fn role_entry(&self, role: FolderRole) -> Option<Arc<FolderEntry>> {
        let entries = self.entries();
        let name = role_folder_from_entries(entries.clone(), role)?;
        entries.into_iter().find(|entry| entry.name == name)
    }

    /// Enter the personal re-LIST lane. The caller already holds its pooled
    /// connection and must not wait for another while holding the lane, so
    /// the acquisition order is always checkout, then lane.
    pub(crate) async fn personal_lane(&self) -> PersonalRelist<'_> {
        let lane = self.personal_lane.lock().await;
        PersonalRelist {
            registry: self,
            generation: self
                .stale_generation
                .load(std::sync::atomic::Ordering::Acquire),
            _lane: lane,
        }
    }

    /// Record that the server's personal tree may have changed with no
    /// re-LIST published after it. The next reader that needs hierarchy
    /// facts re-LISTs first.
    pub(crate) fn mark_personal_stale(&self) {
        self.stale_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub(crate) fn personal_stale(&self) -> bool {
        self.stale_generation
            .load(std::sync::atomic::Ordering::Acquire)
            > self.reconciled.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn from_list(folders: Vec<MailboxInfo>) -> Self {
        let registry = Self::default();
        registry.replace_all(folders);
        registry
    }

    /// Build the registry from the personal-root LIST plus the
    /// shared/other-user folders discovered under non-personal namespaces.
    /// Personal entries carry `shared_owner: None`; each shared entry
    /// carries `Some(owner)` so membership tagging and scoped revocation
    /// can route on the owning mailbox.
    pub(crate) fn from_lists(personal: Vec<MailboxInfo>, shared: Vec<SharedFolderEntry>) -> Self {
        Self::from_discovery(personal, shared, NamespaceKnowledge::Unknown)
    }

    /// `from_lists` with the NAMESPACE answer retained. A personal-LIST
    /// entry that lies under an advertised foreign root registers with that
    /// root's owner even when the root's own LIST failed: the server's
    /// declaration is what makes it not personal.
    pub(crate) fn from_discovery(
        personal: Vec<MailboxInfo>,
        shared: Vec<SharedFolderEntry>,
        namespaces: NamespaceKnowledge,
    ) -> Self {
        let registry = Self {
            namespaces,
            ..Self::default()
        };
        registry.replace_all(personal);
        registry.ingest_shared(shared);
        registry
    }

    pub(super) fn namespaces(&self) -> &NamespaceKnowledge {
        &self.namespaces
    }

    /// The owner a newly registered entry at `name` starts with, when no
    /// superseded entry speaks for it.
    fn derived_owner(&self, name: &MailboxName) -> Option<bifrost_types::PrincipalId> {
        match self.namespaces.classify(name.as_str()) {
            Ownership::Foreign { owner, .. } => Some(owner),
            Ownership::Personal | Ownership::Unknown => None,
        }
    }

    /// Install shared/other-user folders, each tagged with its owning
    /// mailbox and MYRIGHTS set.
    ///
    /// The overlap rule is `shared_overrides_personal`: a candidate whose
    /// path lies under its own non-personal NAMESPACE prefix wins over an
    /// entry the personal `LIST "" "*"` already produced, because many
    /// servers (Dovecot among them) answer the unqualified personal LIST
    /// with the shared and other-user namespaces too. Skipping those
    /// overlaps - the prior rule - left the folder registered as a bare
    /// personal entry: no owner tag, no `Shared` namespace, and no rights,
    /// which is how a read-only shared folder became indistinguishable from
    /// a writable one downstream.
    ///
    /// A candidate NOT under its prefix is still skipped. That is the
    /// defense against a server that ignores the LIST reference/pattern
    /// split and answers a namespace LIST with personal folders: those
    /// must never demote a real personal INBOX to shared.
    pub(crate) fn ingest_shared(&self, shared: Vec<SharedFolderEntry>) {
        let mut map = self.by_name.write().expect("folder registry lock poisoned");
        for shared in shared {
            let name = shared.info.name.clone();
            if map.contains_key(&name)
                && !shared_overrides_personal(name.as_str(), &shared.namespace_prefix)
            {
                continue;
            }
            let entry = Arc::new(FolderEntry::from_mailbox_with_owner_rights(
                shared.info,
                Some(shared.owner),
                shared.rights,
            ));
            map.insert(name, entry);
        }
    }

    /// Replace the PERSONAL folder set, preserving the shared/other-user
    /// entries discovered under NAMESPACE at open.
    ///
    /// A mid-session re-LIST (`refresh_folders` after a create / rename /
    /// move / delete) only enumerates the personal root, so clearing the
    /// whole map would drop every shared folder along with its owner tag and
    /// MYRIGHTS - blanking the shared half of `containers_list` until the
    /// next account reopen. A personal candidate that collides with a
    /// retained shared entry does not overwrite it (the shared tagging is
    /// the more specific fact).
    ///
    /// A personal folder whose name survives the re-LIST keeps its EXISTING
    /// entry, refreshed in place, exactly as `apply_mailbox_event` does for
    /// a same-name re-announcement. Rebuilding it would zero its cursor and
    /// its (up to 50k-entry) MODSEQ cache on every folder CRUD, and orphan
    /// any `Arc<FolderEntry>` a concurrent task is holding across an await -
    /// that task's later cursor and MODSEQ writes would land on an entry no
    /// longer in the map. Only the names that disappeared are removed and
    /// the names that are new are added; the re-LIST is not a new
    /// UIDVALIDITY epoch, so nothing else about a surviving entry changes.
    #[cfg(test)]
    pub(crate) fn replace_personal(&self, folders: Vec<MailboxInfo>) {
        self.replace_listing(folders, Vec::new());
    }

    fn replace_listing(
        &self,
        mut folders: Vec<MailboxInfo>,
        shared: Vec<(MailboxName, Option<MailboxInfo>)>,
    ) {
        let mut map = self.by_name.write().expect("folder registry lock poisoned");
        // An enterprise user expects an edited share to disappear under its
        // old name. Only the targeted LIST establishes absence or a retained
        // placeholder. An unrelated share keeps its listing and ACL.
        for (name, info) in shared {
            folders.retain(|row| row.name != name);
            match info {
                Some(info) => {
                    if let Some(existing) = map.get(&name) {
                        existing.refresh_listing(&info);
                    }
                    folders.push(info);
                }
                None => {
                    map.remove(&name);
                }
            }
        }
        let listed: std::collections::HashSet<MailboxName> =
            folders.iter().map(|info| info.name.clone()).collect();
        map.retain(|name, entry| entry.shared_owner.is_some() || listed.contains(name));
        for info in folders {
            let name = info.name.clone();
            if let Some(existing) = map.get(&name) {
                // A retained SHARED entry keeps its own listing: its
                // selectability is derived from MYRIGHTS, which a personal
                // LIST line carries nothing about.
                if existing.shared_owner.is_none() {
                    existing.refresh_listing(&info);
                }
                continue;
            }
            // A name new to the map is classified, not assumed personal: a
            // personal LIST may echo the foreign namespaces (RFC 2342), and
            // a share recreated since open has no entry left to say so.
            let owner = self.derived_owner(&name);
            map.insert(
                name,
                Arc::new(FolderEntry::from_mailbox_with_owner(info, owner)),
            );
        }
    }

    pub(crate) fn replace_all(&self, folders: Vec<MailboxInfo>) {
        let mut map = self.by_name.write().expect("folder registry lock poisoned");
        map.clear();
        for info in folders {
            let owner = self.derived_owner(&info.name);
            let entry = Arc::new(FolderEntry::from_mailbox_with_owner(info, owner));
            map.insert(entry.name.clone(), entry);
        }
    }

    pub(crate) fn apply_mailbox_event(&self, info: MailboxInfo) {
        let name = info.name.clone();
        let old_name = info.old_name.clone();
        let deleted = info
            .attributes
            .iter()
            .any(|attr| matches!(attr, MailboxAttribute::NonExistent));
        let mut map = self.by_name.write().expect("folder registry lock poisoned");
        // A LIST/IDLE `MailboxInfo` carries no owner, so ownership comes
        // from the NAMESPACE roots retained at open: they outlive every
        // incarnation, which is what lets a shared folder deleted and then
        // created again come back shared. Registered as personal it would
        // escalate a later permission denial account-wide instead of
        // quarantining the folder, and be eligible for the account's Sent,
        // Drafts and Trash roles. A path matching an advertised personal
        // root is personal even when renamed out of a share. Only when the
        // roots say nothing (NAMESPACE unavailable, or a path under no
        // advertised root) does the superseded entry's owner carry over.
        //
        // The superseded entry is the rename source when OLDNAME is given,
        // never the destination: an absent source means nothing is known
        // about the incoming mailbox. Rights ride only with that same
        // mailbox. MYRIGHTS was observed for one mailbox, so a create (no
        // source) starts with rights unreported, which never gates.
        let superseded = match old_name.as_ref() {
            Some(old) => map.get(old),
            None => map.get(&name),
        };
        let inherited_owner = match self.namespaces.classify(name.as_str()) {
            Ownership::Foreign { owner, .. } => Some(owner),
            Ownership::Personal => None,
            Ownership::Unknown => superseded.and_then(|entry| entry.shared_owner.clone()),
        };
        let inherited_rights = superseded.and_then(|entry| entry.rights.clone());
        if let Some(old_name) = old_name {
            map.remove(&old_name);
        }
        if deleted {
            map.remove(&name);
            return;
        }
        if !map.contains_key(&name) || info.old_name.is_some() {
            let entry = Arc::new(FolderEntry::from_mailbox_with_owner_rights(
                info,
                inherited_owner,
                inherited_rights,
            ));
            map.insert(name, entry);
        } else if let Some(existing) = map.get(&name) {
            // A same-name LIST/IDLE announcement is not a new UIDVALIDITY
            // epoch, but its attributes are live folder-lifecycle state.
            // In particular `\NoSelect` / `\NonExistent` and SPECIAL-USE
            // changes alter whether this folder is usable and how it is
            // exposed. Refresh in place: the entry keeps its identity, so
            // its cursor and MODSEQ cache survive, and so does any write a
            // task performs through an `Arc` it cloned before this event.
            existing.refresh_listing(&info);
        }
    }

    pub(crate) fn entries(&self) -> Vec<Arc<FolderEntry>> {
        self.by_name
            .read()
            .expect("folder registry lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub(crate) fn get(&self, folder: &MailboxName) -> Option<Arc<FolderEntry>> {
        self.by_name
            .read()
            .expect("folder registry lock poisoned")
            .get(folder)
            .cloned()
    }

    #[cfg(test)]
    pub(crate) fn set_cursor(&self, folder: &MailboxName, cursor: FolderCursor) {
        if let Some(entry) = self.get(folder) {
            entry.set_cursor(cursor);
        }
    }

    #[cfg(test)]
    pub(crate) fn modseq(
        &self,
        folder: &MailboxName,
        uidvalidity: crate::types::UidValidity,
        uid: u32,
    ) -> Option<crate::types::ModSeq> {
        self.get(folder)
            .and_then(|entry| entry.modseq(uidvalidity, uid))
    }

    #[cfg(test)]
    pub(crate) fn record_modseq(
        &self,
        folder: &MailboxName,
        uidvalidity: crate::types::UidValidity,
        uid: u32,
        modseq: impl Into<crate::types::ModSeqValzer>,
    ) -> Result<(), crate::Error> {
        if let Some(entry) = self.get(folder) {
            return entry.record_modseq(uidvalidity, uid, modseq);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn account_roles_use_protocol_aliases_and_attribute_authority() {
        for (name, role) in [
            ("Sent Items", FolderRole::Sent),
            ("Sent Mail", FolderRole::Sent),
            ("Deleted Items", FolderRole::Trash),
            ("Junk E-mail", FolderRole::Spam),
            ("Junk Mail", FolderRole::Spam),
        ] {
            assert_eq!(folder_role(&[], name, None), Some(role));
        }
        assert_eq!(folder_role(&[MailboxAttribute::All], "Sent", None), None);
        assert_eq!(
            folder_role(&[MailboxAttribute::Flagged], "Trash", None),
            None
        );
    }

    #[test]
    fn registry_keeps_distinct_wire_addresses_with_the_same_display() {
        let a = MailboxName::from_wire("a".into(), b"&AGE-", false);
        let b = MailboxName::new("a").unwrap();
        let registry = FolderRegistry::from_list(vec![
            MailboxInfo {
                name: a.clone(),
                ..Default::default()
            },
            MailboxInfo {
                name: b.clone(),
                ..Default::default()
            },
        ]);
        assert_eq!(registry.entries().len(), 2);
        registry
            .get(&a)
            .unwrap()
            .record_modseq(
                crate::types::UidValidity::new(1).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .unwrap();
        assert_eq!(
            registry
                .get(&b)
                .unwrap()
                .modseq(
                    crate::types::UidValidity::new(1).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
        registry.apply_mailbox_event(MailboxInfo {
            name: a.clone(),
            attributes: vec![MailboxAttribute::NonExistent],
            ..Default::default()
        });
        assert!(registry.get(&a).is_none());
        assert!(registry.get(&b).is_some());
    }

    use super::*;

    /// Personal root `""`, other-user root `Other/`, shared root `Shared/`,
    /// all with delimiter `/`.
    fn known_namespaces() -> NamespaceKnowledge {
        let root = |prefix: &str| NamespaceRoot {
            prefix: prefix.to_owned(),
            delimiter: Some('/'),
        };
        NamespaceKnowledge::Known {
            personal: vec![root("")],
            foreign: vec![
                ForeignNamespace {
                    root: root("Other/"),
                    other_user: true,
                },
                ForeignNamespace {
                    root: root("Shared/"),
                    other_user: false,
                },
            ],
        }
    }

    fn mailbox(name: &str) -> MailboxName {
        MailboxName::new(name).unwrap()
    }

    fn principal(name: &str) -> Option<bifrost_types::PrincipalId> {
        Some(bifrost_types::PrincipalId(name.to_owned()))
    }

    #[test]
    fn classification_uses_the_most_specific_advertised_root() {
        let root = |prefix: &str| NamespaceRoot {
            prefix: prefix.to_owned(),
            delimiter: Some('/'),
        };
        let knowledge = NamespaceKnowledge::Known {
            personal: vec![root("Shared/mine/")],
            foreign: vec![
                ForeignNamespace {
                    root: root("~"),
                    other_user: true,
                },
                ForeignNamespace {
                    root: root("Shared/"),
                    other_user: false,
                },
            ],
        };
        // RFC 2342 example 5.4: the user name follows `~` directly.
        assert_eq!(
            knowledge.classify("~alice/INBOX"),
            Ownership::Foreign {
                owner: bifrost_types::PrincipalId("alice".to_owned()),
                prefix: "~".to_owned(),
            }
        );
        assert_eq!(
            knowledge.classify("Shared/team/Sent"),
            Ownership::Foreign {
                owner: bifrost_types::PrincipalId("Shared".to_owned()),
                prefix: "Shared/".to_owned(),
            }
        );
        // A personal root more specific than a foreign one wins.
        assert_eq!(knowledge.classify("Shared/mine/Notes"), Ownership::Personal);
        // No advertised root claims it: not proof of a personal folder.
        assert_eq!(knowledge.classify("Elsewhere"), Ownership::Unknown);
        assert_eq!(knowledge.classify("INBOX"), Ownership::Personal);
        assert_eq!(
            NamespaceKnowledge::Unknown.classify("Shared/team"),
            Ownership::Unknown
        );
    }

    /// The bug this pins: a delete leaves no entry to inherit from, so
    /// without the retained roots the recreated share came back personal,
    /// escalating a later denial account-wide and joining role resolution.
    #[test]
    fn a_shared_folder_deleted_then_created_comes_back_shared() {
        let sent = mailbox("Shared/team/Sent");
        let registry = FolderRegistry::from_discovery(
            Vec::new(),
            vec![shared_entry_under(&sent, Some("lrs"), "Shared/")],
            known_namespaces(),
        );
        registry.apply_mailbox_event(MailboxInfo {
            name: sent.clone(),
            attributes: vec![MailboxAttribute::NonExistent],
            ..Default::default()
        });
        assert!(registry.get(&sent).is_none());
        registry.apply_mailbox_event(MailboxInfo {
            name: sent.clone(),
            attributes: vec![MailboxAttribute::Sent],
            ..Default::default()
        });
        let recreated = registry.get(&sent).unwrap();
        assert_eq!(recreated.shared_owner, principal("Shared"));
        // MYRIGHTS was observed for the deleted mailbox, not this one.
        assert!(recreated.rights.is_none());
        assert_eq!(registry.role_folder(FolderRole::Sent), None);
    }

    #[test]
    fn a_refresh_registers_a_new_name_under_a_foreign_root_as_shared() {
        let registry = FolderRegistry::from_discovery(Vec::new(), Vec::new(), known_namespaces());
        registry.replace_personal(vec![
            MailboxInfo {
                name: mailbox("Other/bob/Sent"),
                ..Default::default()
            },
            MailboxInfo {
                name: mailbox("Projects"),
                ..Default::default()
            },
        ]);
        assert_eq!(
            registry
                .get(&mailbox("Other/bob/Sent"))
                .unwrap()
                .shared_owner,
            principal("bob")
        );
        assert!(
            registry
                .get(&mailbox("Projects"))
                .unwrap()
                .shared_owner
                .is_none()
        );
    }

    /// The foreign root's own LIST failed, so no discovery entry exists; the
    /// personal LIST's echo of the share still registers it shared.
    #[test]
    fn a_personal_listing_under_a_foreign_root_registers_shared_at_open() {
        let registry = FolderRegistry::from_discovery(
            vec![MailboxInfo {
                name: mailbox("Shared/team/Sent"),
                ..Default::default()
            }],
            Vec::new(),
            known_namespaces(),
        );
        assert_eq!(
            registry
                .get(&mailbox("Shared/team/Sent"))
                .unwrap()
                .shared_owner,
            principal("Shared")
        );
    }

    #[test]
    fn rename_ownership_follows_the_destination_root_and_rights_the_source() {
        let source = mailbox("Shared/team/Old");
        let present = mailbox("Shared/team/Present");
        let registry = FolderRegistry::from_discovery(
            Vec::new(),
            vec![
                shared_entry_under(&source, Some("lrs"), "Shared/"),
                shared_entry_under(&present, Some("lrswi"), "Shared/"),
            ],
            known_namespaces(),
        );
        // Renamed into the personal root: the destination is personal.
        registry.apply_mailbox_event(MailboxInfo {
            name: mailbox("Mine"),
            old_name: Some(source.clone()),
            ..Default::default()
        });
        let mine = registry.get(&mailbox("Mine")).unwrap();
        assert!(mine.shared_owner.is_none());
        assert_eq!(mine.rights, Some(crate::types::MailboxRights::parse("lrs")));
        // A rename whose source is unknown never borrows the destination's
        // rights: they were observed for a different mailbox.
        registry.apply_mailbox_event(MailboxInfo {
            name: present.clone(),
            old_name: Some(mailbox("Shared/team/Gone")),
            ..Default::default()
        });
        let replaced = registry.get(&present).unwrap();
        assert_eq!(replaced.shared_owner, principal("Shared"));
        assert!(replaced.rights.is_none());
    }

    /// A shared-namespace discovery entry owned by `alice`, optionally
    /// carrying a MYRIGHTS wire string. Enumerated under `#user/`.
    fn shared_entry(name: &MailboxName, rights: Option<&str>) -> SharedFolderEntry {
        shared_entry_under(name, rights, "#user/")
    }

    fn shared_entry_under(
        name: &MailboxName,
        rights: Option<&str>,
        namespace_prefix: &str,
    ) -> SharedFolderEntry {
        SharedFolderEntry {
            info: MailboxInfo {
                name: name.clone(),
                ..Default::default()
            },
            owner: bifrost_types::PrincipalId("alice".to_owned()),
            rights: rights.map(crate::types::MailboxRights::parse),
            namespace_prefix: namespace_prefix.to_owned(),
        }
    }

    // `UidRange::range(n, n)` and `UidRange::single(n)` are deliberately NOT
    // equal (see `types::uid_range`), and `from_uids` / `insert_range` both
    // normalise a one-element run to `single`. `remove` must land on the same
    // spelling: `UidSet` derives `PartialEq` over the range vector, and
    // a mutated live set from `run_qresync` is what gets encoded into the
    // persisted CONDSTORE cursor. A `2:2` residue there would make the same
    // UID set compare unequal to - and serialise differently from - the set
    // rebuilt from the wire.

    // Every mutation path must leave the set indistinguishable from the same
    // UIDs fed through `from_uids`, since that is what membership, diffing and
    // cursor encoding all assume.

    // The merge walks both range lists in order, so the edges worth pinning
    // are the ones where one side runs out before the other.

    // The cache is opportunistic, so the bound must hold without an
    // access-order structure: a full-mailbox inventory sweep leaves the
    // highest UIDs cached and nothing unbounded behind it.
    #[test]
    fn modseq_cache_prunes_to_the_target_keeping_the_newest_uids() {
        let info = MailboxInfo {
            name: MailboxName::new("INBOX").expect("valid mailbox"),
            ..Default::default()
        };
        let entry = FolderEntry::from_mailbox(info);
        let total = u32::try_from(MODSEQ_CACHE_CAPACITY).expect("fits") + 1;
        for uid in 1..=total {
            entry
                .record_modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    uid,
                    crate::types::ModSeq::new(u64::from(uid)).expect("positive test MODSEQ"),
                )
                .expect("valid modseq");
        }
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    total
                )
                .map(crate::types::ModSeq::get),
            Some(u64::from(total))
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    1
                )
                .map(crate::types::ModSeq::get),
            None,
            "the oldest UID is the first evicted",
        );
        let survivors = (1..=total)
            .filter(|uid| {
                entry
                    .modseq(
                        crate::types::UidValidity::new(11).expect("valid protocol test value"),
                        *uid,
                    )
                    .is_some()
            })
            .count();
        assert_eq!(survivors, MODSEQ_CACHE_TARGET);
    }

    #[test]
    fn list_entry_special_use_and_selectability() {
        let info = MailboxInfo {
            name: MailboxName::new("Archive").expect("valid mailbox"),
            delimiter: Some('/'),
            attributes: vec![MailboxAttribute::Archive, MailboxAttribute::NoSelect],
            old_name: None,
            child_info: Vec::new(),
        };
        let entry = FolderEntry::from_mailbox(info);
        assert!(!entry.selectable());
    }

    #[test]
    fn folder_entry_tracks_modseq_by_uid() {
        let info = MailboxInfo {
            name: MailboxName::new("INBOX").expect("valid mailbox"),
            ..Default::default()
        };
        let entry = FolderEntry::from_mailbox(info);

        entry
            .record_modseq(
                crate::types::UidValidity::new(11).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");
        assert!(crate::types::UidValidity::new(0).is_none());
        assert!(crate::types::ModSeq::new(0).is_none());

        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(99)
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    8
                )
                .map(crate::types::ModSeq::get),
            None
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(12).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );

        entry.clear_modseqs(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            &[7],
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
    }

    #[test]
    fn folder_entry_drops_modseqs_from_old_uidvalidity_epoch() {
        let info = MailboxInfo {
            name: MailboxName::new("INBOX").expect("valid mailbox"),
            ..Default::default()
        };
        let entry = FolderEntry::from_mailbox(info);

        entry
            .record_modseq(
                crate::types::UidValidity::new(11).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");
        entry
            .record_modseq(
                crate::types::UidValidity::new(12).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(100).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");

        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(12).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(100)
        );
    }

    #[test]
    fn mailbox_delete_and_recreate_gets_fresh_entry() {
        let folder = MailboxName::new("Projects").expect("valid mailbox");
        let registry = FolderRegistry::from_list(vec![MailboxInfo {
            name: folder.clone(),
            ..Default::default()
        }]);
        let entry = registry.get(&folder).expect("folder entry");
        entry
            .record_modseq(
                crate::types::UidValidity::new(11).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");

        registry.apply_mailbox_event(MailboxInfo {
            name: folder.clone(),
            attributes: vec![MailboxAttribute::NonExistent],
            ..Default::default()
        });
        assert!(registry.get(&folder).is_none());

        registry.apply_mailbox_event(MailboxInfo {
            name: folder.clone(),
            ..Default::default()
        });
        let entry = registry.get(&folder).expect("recreated folder entry");
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
        assert!(entry.cursor().is_none());
    }

    #[test]
    fn ingest_shared_does_not_overwrite_personal_entry() {
        let shared = MailboxName::new("Shared/INBOX").expect("valid mailbox");
        let overlap = MailboxName::new("INBOX").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(
            vec![MailboxInfo {
                name: overlap.clone(),
                ..Default::default()
            }],
            vec![
                shared_entry(&overlap, None),
                shared_entry(&shared, Some("lr")),
            ],
        );

        // The personal INBOX must stay personal (no owner) despite an
        // overlapping shared candidate of the same name.
        let personal = registry.get(&overlap).expect("personal entry");
        assert!(personal.shared_owner.is_none());
        // The non-overlapping shared folder is still ingested.
        let ingested = registry.get(&shared).expect("shared entry");
        assert_eq!(
            ingested.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned()))
        );
        // The discovery-time MYRIGHTS set is retained on the entry so
        // `containers_list` can project it.
        assert_eq!(
            ingested.rights,
            Some(crate::types::MailboxRights::parse("lr"))
        );
    }

    // RFC 2342 leaves `LIST "" "*"` free to include the non-personal
    // namespaces, and several servers do. When the SAME path comes back from
    // both the personal LIST and its own namespace LIST, the namespace
    // enumeration is authoritative: skipping the overlap left the folder
    // registered bare (no owner, no rights), which is exactly how a
    // read-only shared folder became indistinguishable from a writable one.
    #[test]
    fn shared_candidate_under_its_prefix_upgrades_an_overlapping_personal_entry() {
        let path = MailboxName::new("Shared/alice/Reports").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(
            // The personal LIST already returned the shared path.
            vec![MailboxInfo {
                name: path.clone(),
                ..Default::default()
            }],
            vec![shared_entry_under(&path, Some("lr"), "Shared/")],
        );

        let entry = registry.get(&path).expect("entry present");
        assert_eq!(
            entry.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned())),
            "a path under a declared shared namespace must carry its owner"
        );
        assert_eq!(
            entry.rights,
            Some(crate::types::MailboxRights::parse("lr")),
            "the MYRIGHTS set must survive the personal-LIST overlap"
        );
    }

    // The exact downstream shape: ONE grantee shares TWO folders under ONE
    // other-users prefix, one writable and one read-only, and the personal
    // LIST echoes both (RFC 2342). Earlier tests fed disjoint lists, so the
    // asymmetry never showed: discovery dropped the unreadable candidate,
    // the personal echo stayed, and the read-only share arrived at the
    // consumer as a writable PERSONAL folder. Both must carry owner,
    // namespace and rights; only the rights may differ.
    #[test]
    fn writable_and_read_only_shares_under_one_prefix_both_keep_owner_and_rights() {
        let writable = MailboxName::new("Shared/alice/Reports").expect("valid mailbox");
        let read_only = MailboxName::new("Shared/alice/Read Only").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(
            vec![
                MailboxInfo {
                    name: writable.clone(),
                    ..Default::default()
                },
                MailboxInfo {
                    name: read_only.clone(),
                    ..Default::default()
                },
            ],
            vec![
                shared_entry_under(&writable, Some("lrswipkxte"), "Shared/"),
                shared_entry_under(&read_only, Some("lr"), "Shared/"),
            ],
        );

        let alice = Some(bifrost_types::PrincipalId("alice".to_owned()));
        let w = registry.get(&writable).expect("writable entry");
        let r = registry.get(&read_only).expect("read-only entry");
        assert_eq!(w.shared_owner, alice);
        assert_eq!(
            r.shared_owner, alice,
            "a read-only share must carry the same owner as its writable sibling"
        );
        assert_eq!(
            w.rights,
            Some(crate::types::MailboxRights::parse("lrswipkxte"))
        );
        assert_eq!(
            r.rights,
            Some(crate::types::MailboxRights::parse("lr")),
            "the read-only rights set must reach the registry, not be discarded"
        );
        // Both are readable, so both stay selectable: rights are the ONLY
        // difference between the two entries.
        assert!(w.selectable());
        assert!(r.selectable());
    }

    // A share the grantee cannot read keeps its shared identity (so it can
    // never be mistaken for a personal folder) but is withheld from cursor
    // scoping, which filters on `selectable`.
    #[test]
    fn unreadable_share_stays_shared_but_unselectable() {
        let path = MailboxName::new("Shared/alice/No Read").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(
            vec![MailboxInfo {
                name: path.clone(),
                ..Default::default()
            }],
            vec![shared_entry_under(&path, Some("l"), "Shared/")],
        );

        let entry = registry.get(&path).expect("entry present");
        assert_eq!(
            entry.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned()))
        );
        assert_eq!(entry.rights, Some(crate::types::MailboxRights::parse("l")));
        assert!(
            !entry.selectable(),
            "an unreadable share must not become a cursor scope"
        );
    }

    #[test]
    fn selectability_gates_on_rights_only_when_rights_were_reported() {
        // Unreported rights never gate (personal folder, or no ACL).
        assert!(shared_folder_is_selectable(true, None));
        // `\Noselect` still wins regardless of rights.
        assert!(!shared_folder_is_selectable(
            false,
            Some(&crate::types::MailboxRights::parse("lrswipkxte"))
        ));
        // Read-only (`lr`) is selectable: `l`+`r` is the SELECT/FETCH pair.
        assert!(shared_folder_is_selectable(
            true,
            Some(&crate::types::MailboxRights::parse("lr"))
        ));
        // Lookup without read is visible but not selectable.
        assert!(!shared_folder_is_selectable(
            true,
            Some(&crate::types::MailboxRights::parse("l"))
        ));
    }

    #[test]
    fn shared_precedence_needs_the_path_to_be_under_the_prefix() {
        // The overlap case a namespace LIST genuinely outranks.
        assert!(shared_overrides_personal("Shared/alice/INBOX", "Shared/"));
        // A server that ignores the LIST reference/pattern split answers a
        // namespace probe with personal folders; those must never demote a
        // real personal INBOX.
        assert!(!shared_overrides_personal("INBOX", "Shared/"));
        // An empty prefix carries no claim at all.
        assert!(!shared_overrides_personal("INBOX", ""));
        // Textual prefix match is what the server itself declared, so a
        // sibling root that merely shares a leading substring still counts
        // only when the declared prefix matches.
        assert!(!shared_overrides_personal("SharedOther/x", "#user/"));
    }

    /// One leaf rule for both the `FolderRole` name fallback and the
    /// `draft_create` Drafts probe. If these two ever diverge again, a
    /// Courier/Dovecot `.`-delimited server advertises `draft_create`
    /// against a Drafts folder `role_folder` cannot then find.
    #[test]
    fn leaf_name_follows_the_servers_delimiter() {
        assert_eq!(leaf_name("INBOX.Drafts", Some('.')), "Drafts");
        assert_eq!(leaf_name("[Gmail]/Sent Mail", Some('/')), "Sent Mail");
        assert_eq!(
            leaf_name("INBOX", Some('.')),
            "INBOX",
            "a name with no delimiter occurrence is its own leaf"
        );
        assert_eq!(
            leaf_name("INBOX.Drafts", Some('/')),
            "INBOX.Drafts",
            "a dot is an ordinary character when the server delimits on slash"
        );
        assert_eq!(
            leaf_name("INBOX/Sent", None),
            "INBOX/Sent",
            "NIL declares a flat namespace"
        );
        assert_eq!(leaf_name("Drafts", None), "Drafts");
    }

    // A mid-session personal re-LIST (after a create / rename / move /
    // delete) must not take the shared entries down with it.
    #[test]
    fn replace_personal_retains_shared_entries_with_owner_and_rights() {
        let personal = MailboxName::new("INBOX").expect("valid mailbox");
        let shared = MailboxName::new("Shared/alice/Reports").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(
            vec![MailboxInfo {
                name: personal.clone(),
                ..Default::default()
            }],
            vec![shared_entry_under(&shared, Some("lrswipkxte"), "Shared/")],
        );

        let created = MailboxName::new("Projects").expect("valid mailbox");
        registry.replace_personal(vec![
            MailboxInfo {
                name: personal.clone(),
                ..Default::default()
            },
            MailboxInfo {
                name: created.clone(),
                ..Default::default()
            },
        ]);

        assert!(
            registry.get(&created).is_some(),
            "new personal folder lands"
        );
        let retained = registry.get(&shared).expect("shared entry retained");
        assert_eq!(
            retained.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned()))
        );
        assert_eq!(
            retained.rights,
            Some(crate::types::MailboxRights::parse("lrswipkxte")),
            "a personal re-LIST must not blank shared rights"
        );
    }

    // A mid-session personal re-LIST is not a new UIDVALIDITY epoch, so a
    // folder whose name survives it must survive it AS THE SAME ENTRY.
    // Rebuilding it zeroes the cursor and the MODSEQ cache on every folder
    // CRUD (turning the next round of STOREs unprotected), and orphans any
    // `Arc<FolderEntry>` a concurrent sync run is holding across an await:
    // that run's cursor and MODSEQ commits then land on an entry no longer
    // in the map. The attributes still refresh in place, and a name the
    // re-LIST dropped still leaves.
    #[test]
    fn replace_personal_preserves_surviving_entries_in_place() {
        let kept = MailboxName::new("INBOX").expect("valid mailbox");
        let gone = MailboxName::new("Old").expect("valid mailbox");
        let registry = FolderRegistry::from_list(vec![
            MailboxInfo {
                name: kept.clone(),
                ..Default::default()
            },
            MailboxInfo {
                name: gone.clone(),
                ..Default::default()
            },
        ]);

        let held = registry.get(&kept).expect("entry present");
        held.record_modseq(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            7,
            crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
        )
        .expect("valid modseq");
        held.set_cursor(FolderCursor::Basic {
            uidvalidity: crate::types::UidValidity::new(11).expect("nonzero epoch"),
            uidnext: crate::types::Uid::new(8),
            known_uids: UidSet::from_numbers([7]),
        });

        let created = MailboxName::new("Projects").expect("valid mailbox");
        registry.replace_personal(vec![
            MailboxInfo {
                name: kept.clone(),
                attributes: vec![MailboxAttribute::NoSelect],
                ..Default::default()
            },
            MailboxInfo {
                name: created.clone(),
                ..Default::default()
            },
        ]);

        let after = registry.get(&kept).expect("surviving entry");
        assert!(
            Arc::ptr_eq(&held, &after),
            "a surviving personal folder must keep its identity, not be rebuilt",
        );
        assert_eq!(
            after
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(99),
            "the MODSEQ cache must survive a personal re-LIST",
        );
        assert!(
            after.cursor().is_some(),
            "the cursor cache must survive a personal re-LIST",
        );
        assert!(
            !after.selectable(),
            "live LIST attributes still refresh in place",
        );
        // Writes through the pre-refresh Arc must still be visible: that is
        // the lost-update hazard a rebuild reintroduces.
        held.record_modseq(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            8,
            crate::types::ModSeq::new(100).expect("positive test MODSEQ"),
        )
        .expect("valid modseq");
        assert_eq!(
            registry
                .get(&kept)
                .expect("entry")
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    8
                )
                .map(crate::types::ModSeq::get),
            Some(100)
        );

        assert!(registry.get(&created).is_some(), "a new folder is added");
        assert!(
            registry.get(&gone).is_none(),
            "a folder the re-LIST dropped is removed",
        );
    }

    #[test]
    fn mailbox_rename_removes_old_entry() {
        let old = MailboxName::new("Old").expect("valid mailbox");
        let new = MailboxName::new("New").expect("valid mailbox");
        let registry = FolderRegistry::from_list(vec![MailboxInfo {
            name: old.clone(),
            ..Default::default()
        }]);

        registry.apply_mailbox_event(MailboxInfo {
            name: new.clone(),
            old_name: Some(old.clone()),
            ..Default::default()
        });

        assert!(registry.get(&old).is_none());
        assert!(registry.get(&new).is_some());
    }

    #[test]
    fn rename_preserves_shared_owner_tag() {
        let old = MailboxName::new("Shared/alice/Old").expect("valid mailbox");
        let new = MailboxName::new("Shared/alice/New").expect("valid mailbox");
        let registry =
            FolderRegistry::from_lists(Vec::new(), vec![shared_entry(&old, Some("lrs"))]);

        registry.apply_mailbox_event(MailboxInfo {
            name: new.clone(),
            old_name: Some(old.clone()),
            ..Default::default()
        });

        let renamed = registry.get(&new).expect("renamed shared entry");
        assert_eq!(
            renamed.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned())),
            "a renamed shared folder must keep its owner so a later SELECT denial quarantines",
        );
        assert_eq!(
            renamed.rights,
            Some(crate::types::MailboxRights::parse("lrs")),
            "a renamed shared folder must keep its MYRIGHTS projection",
        );
    }

    #[test]
    fn range_removal_matches_membership_for_overlaps_holes_and_repeated_removals() {
        for start in 1..=10 {
            for end in 1..=10 {
                let mut known = UidSet::from_numbers([1, 2, 4, 7, 8, 10]);
                let removed = known.remove_range(UidRange::range(start, end));
                let (lo, hi) = (start.min(end), start.max(end));
                let expected: Vec<_> = [1, 2, 4, 7, 8, 10]
                    .into_iter()
                    .filter(|uid| (lo..=hi).contains(uid))
                    .collect();
                assert_eq!(removed.to_uids(), expected);
                for uid in [1, 2, 4, 7, 8, 10] {
                    assert_eq!(known.contains(uid), !(lo..=hi).contains(&uid));
                }
                assert!(known.remove_range(UidRange::range(start, end)).is_empty());
            }
        }
    }

    #[test]
    fn range_removal_intersects_sparse_membership_without_expanding_wire_span() {
        let mut known = UidSet::from_numbers([2, 7, u32::MAX]);
        let removed = known.remove_range(UidRange::range(1, 4000000000));
        assert_eq!(removed.to_uids(), vec![2, 7]);
        assert_eq!(known.to_uids(), vec![u32::MAX]);
        assert!(
            known
                .remove_range(UidRange::range(1, 4000000000))
                .is_empty()
        );
        assert_eq!(
            known.remove_range(UidRange::single(u32::MAX)).to_uids(),
            vec![u32::MAX]
        );
        assert!(known.is_empty());
    }

    #[test]
    fn range_removal_splits_and_normalizes_reversed_endpoints() {
        let mut known = UidSet::from_ranges(vec![UidRange::range(1, u32::MAX)]);
        let removed = known.remove_range(UidRange::range(9, 3));
        assert_eq!(removed.ranges(), &[UidRange::range(3, 9)]);
        assert_eq!(
            known.ranges(),
            &[UidRange::range(1, 2), UidRange::range(10, u32::MAX)]
        );
    }

    #[test]
    fn vanished_ranges_clear_only_cached_keys_in_the_same_epoch() {
        let entry = FolderEntry::from_mailbox(MailboxInfo::default());
        for uid in [2, 7, u32::MAX] {
            entry
                .record_modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    uid,
                    crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
                )
                .expect("valid modseq");
        }
        let ranges = [UidRange::range(4000000000, 1)];
        entry.clear_modseq_ranges(
            crate::types::UidValidity::new(12).expect("valid protocol test value"),
            &ranges,
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    2
                )
                .map(crate::types::ModSeq::get),
            Some(99)
        );
        entry.clear_modseq_ranges(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            &ranges,
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    2
                )
                .map(crate::types::ModSeq::get),
            None
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    u32::MAX
                )
                .map(crate::types::ModSeq::get),
            Some(99)
        );
    }

    #[test]
    fn clear_modseqs_is_a_no_op_for_another_uidvalidity_epoch() {
        let info = MailboxInfo {
            name: MailboxName::new("INBOX").expect("valid mailbox"),
            ..Default::default()
        };
        let entry = FolderEntry::from_mailbox(info);
        entry
            .record_modseq(
                crate::types::UidValidity::new(11).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");

        // An expunge reported against a different epoch must not evict the
        // current epoch's cached MODSEQ (that would silently downgrade the
        // next STORE from UNCHANGEDSINCE-protected to unprotected).
        entry.clear_modseqs(
            crate::types::UidValidity::new(12).expect("valid protocol test value"),
            &[7],
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(99)
        );

        entry.clear_modseqs(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            &[7],
        );
        assert_eq!(
            entry
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            None
        );
    }

    #[test]
    fn mark_seen_records_a_last_seen_instant() {
        let info = MailboxInfo {
            name: MailboxName::new("INBOX").expect("valid mailbox"),
            ..Default::default()
        };
        let entry = FolderEntry::from_mailbox(info);
        assert!(entry.last_seen().is_none());
        entry.mark_seen();
        assert!(entry.last_seen().is_some());
    }

    // A LIST/IDLE event for a folder we already know, with no OLDNAME and
    // no `\NonExistent`, is a re-announcement, not a new epoch: it retains
    // cursor/MODSEQ state but refreshes live attributes. Only a delete
    // followed by a create, or an explicit rename, installs a fresh entry.
    #[test]
    fn duplicate_create_event_refreshes_attributes_without_resetting_state() {
        let folder = MailboxName::new("Projects").expect("valid mailbox");
        let registry = FolderRegistry::from_list(vec![MailboxInfo {
            name: folder.clone(),
            ..Default::default()
        }]);
        let entry = registry.get(&folder).expect("folder entry");
        entry
            .record_modseq(
                crate::types::UidValidity::new(11).expect("valid protocol test value"),
                7,
                crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
            )
            .expect("valid modseq");

        registry.apply_mailbox_event(MailboxInfo {
            name: folder.clone(),
            attributes: vec![MailboxAttribute::NoSelect, MailboxAttribute::Sent],
            ..Default::default()
        });

        let after = registry.get(&folder).expect("folder still registered");
        assert_eq!(
            after
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(99),
            "a re-announcement must not reset the MODSEQ cache"
        );
        assert!(!after.selectable(), "NoSelect must take effect immediately");
        assert_eq!(
            after.attributes(),
            vec![MailboxAttribute::NoSelect, MailboxAttribute::Sent],
            "SPECIAL-USE changes must refresh with the same announcement"
        );
    }

    /// The attribute refresh must mutate the entry every holder shares.
    ///
    /// Tasks clone `Arc<FolderEntry>` out of the registry and hold them
    /// across awaits (a sync run records MODSEQs and sets the folder cursor
    /// on the handle it took at the start). If a refresh copied that state
    /// into a replacement `Arc` and swapped the map entry, every write the
    /// holder made after the copy would land on an orphan and vanish - a
    /// just-recorded cursor lost, stale MODSEQ guards restored.
    ///
    /// No timing here: the handle is taken before the event and written
    /// after it, which is exactly the interleaving the swap loses.
    #[test]
    fn attribute_refresh_does_not_drop_writes_from_a_handle_taken_before_it() {
        let folder = MailboxName::new("Projects").expect("valid mailbox");
        let registry = FolderRegistry::from_list(vec![MailboxInfo {
            name: folder.clone(),
            ..Default::default()
        }]);
        // A task checks the folder out and is now mid-run.
        let held = registry.get(&folder).expect("folder entry");

        registry.apply_mailbox_event(MailboxInfo {
            name: folder.clone(),
            attributes: vec![MailboxAttribute::Sent],
            ..Default::default()
        });

        // The run finishes and commits its state through the handle it has.
        held.record_modseq(
            crate::types::UidValidity::new(11).expect("valid protocol test value"),
            7,
            crate::types::ModSeq::new(99).expect("positive test MODSEQ"),
        )
        .expect("valid modseq");
        held.set_cursor(FolderCursor::Basic {
            uidvalidity: crate::types::UidValidity::new(11).expect("nonzero epoch"),
            uidnext: crate::types::Uid::new(8),
            known_uids: UidSet::from_numbers([7]),
        });
        held.mark_seen();

        let after = registry.get(&folder).expect("folder still registered");
        assert_eq!(
            after
                .modseq(
                    crate::types::UidValidity::new(11).expect("valid protocol test value"),
                    7
                )
                .map(crate::types::ModSeq::get),
            Some(99),
            "a MODSEQ recorded through a pre-refresh handle must not be lost"
        );
        assert!(
            after.cursor().is_some(),
            "a cursor set through a pre-refresh handle must not be lost"
        );
        assert!(after.last_seen().is_some());
        assert_eq!(
            after.attributes(),
            vec![MailboxAttribute::Sent],
            "the refresh still has to land"
        );
    }

    #[test]
    fn recreate_preserves_shared_owner_tag() {
        let folder = MailboxName::new("Shared/alice/Proj").expect("valid mailbox");
        let registry = FolderRegistry::from_lists(Vec::new(), vec![shared_entry(&folder, None)]);

        // Recreate at the same name (fresh UIDVALIDITY epoch): a same-name
        // event with old_name set, or a contains-key replace path.
        registry.apply_mailbox_event(MailboxInfo {
            name: folder.clone(),
            old_name: Some(folder.clone()),
            ..Default::default()
        });

        let recreated = registry.get(&folder).expect("recreated shared entry");
        assert_eq!(
            recreated.shared_owner,
            Some(bifrost_types::PrincipalId("alice".to_owned())),
        );
    }
}

#[cfg(test)]
mod role_resolution_tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn role_candidates_decide_from_one_listing_snapshot() {
        let name = MailboxName::new("Outbox").unwrap();
        let listing = |selectable, attributes| FolderListing {
            selectable,
            delimiter: Some('/'),
            attributes,
        };
        // An unselectable SPECIAL-USE Sent never qualifies, whatever it is called.
        assert_eq!(
            role_candidate(
                &name,
                &listing(false, vec![MailboxAttribute::Sent]),
                FolderRole::Sent
            ),
            None
        );
        assert_eq!(
            role_candidate(
                &name,
                &listing(true, vec![MailboxAttribute::Sent]),
                FolderRole::Sent
            ),
            Some((0, &name))
        );
        let sent = MailboxName::new("Sent").unwrap();
        assert_eq!(
            role_candidate(&sent, &listing(true, Vec::new()), FolderRole::Sent),
            Some((1, &sent))
        );
        assert_eq!(
            role_candidate(&name, &listing(true, Vec::new()), FolderRole::Sent),
            None
        );
    }

    #[test]
    fn roles_exclude_shared_and_nested_inboxes() {
        let personal = MailboxInfo {
            name: MailboxName::new("Sent").unwrap(),
            ..Default::default()
        };
        let shared = SharedFolderEntry {
            info: MailboxInfo {
                name: MailboxName::new("Shared/alice/Sent").unwrap(),
                attributes: vec![MailboxAttribute::Sent],
                ..Default::default()
            },
            owner: bifrost_types::PrincipalId("alice".into()),
            rights: None,
            namespace_prefix: "Shared/".into(),
        };
        let registry = FolderRegistry::from_lists(vec![personal], vec![shared]);
        assert_eq!(
            registry.role_folder(FolderRole::Sent).unwrap().as_str(),
            "Sent"
        );
        assert_eq!(folder_role(&[], "Archive/Inbox", Some('/')), None);
        assert_eq!(
            folder_role(&[], "INBOX", Some('/')),
            Some(FolderRole::Inbox)
        );
    }
}

#[cfg(test)]
mod inventory_hint_tests {
    use super::*;

    const VIEW: bifrost_types::ImapMessageView = bifrost_types::ImapMessageView::Rev2;

    fn stickiness(entry: &FolderEntry) -> UidStickiness {
        entry.uid_stickiness()
    }

    #[test]
    fn uid_stickiness_records_all_states_without_a_partition_ceiling() {
        let entry = FolderEntry::from_mailbox(MailboxInfo::default());
        assert_eq!(stickiness(&entry), UidStickiness::Unobserved);
        let mut selected = crate::types::SelectedMailbox {
            uid_not_sticky: true,
            ..Default::default()
        };
        entry.observe_selection(entry.begin_selection(), &selected);
        assert_eq!(stickiness(&entry), UidStickiness::NotSticky);
        assert_eq!(
            entry.inventory_partitioning(VIEW),
            bifrost_types::InventoryPartitioning::Full
        );
        selected.uid_not_sticky = false;
        entry.observe_selection(entry.begin_selection(), &selected);
        assert_eq!(stickiness(&entry), UidStickiness::Sticky);
        assert_eq!(
            entry.inventory_partitioning(VIEW),
            bifrost_types::InventoryPartitioning::Full
        );
        selected.uid_not_sticky = true;
        entry.observe_selection(entry.begin_selection(), &selected);
        assert_eq!(stickiness(&entry), UidStickiness::NotSticky);
    }

    #[test]
    fn uid_stickiness_ignores_older_completions_in_both_directions() {
        use bifrost_types::InventoryPartitioning;
        for newer_not_sticky in [true, false] {
            let entry = FolderEntry::from_mailbox(MailboxInfo::default());
            let older = entry.begin_selection();
            let newer = entry.begin_selection();
            let selected = |uid_not_sticky| crate::types::SelectedMailbox {
                uid_not_sticky,
                uid_validity: crate::types::UidValidity::new(5),
                uid_next: crate::types::Uid::new(101),
                ..Default::default()
            };
            entry.observe_selection(newer, &selected(newer_not_sticky));
            entry.observe_selection(older, &selected(!newer_not_sticky));
            assert_eq!(
                entry.inventory_partitioning(VIEW),
                if newer_not_sticky {
                    InventoryPartitioning::Full
                } else {
                    InventoryPartitioning::UidRange {
                        max_uid: Some(100),
                        view: VIEW,
                        uid_validity: 5,
                    }
                }
            );
            assert_eq!(
                stickiness(&entry),
                if newer_not_sticky {
                    UidStickiness::NotSticky
                } else {
                    UidStickiness::Sticky
                }
            );
        }
    }

    #[test]
    fn inventory_partition_hint_covers_completed_baseline_and_requires_observation() {
        use bifrost_types::InventoryPartitioning;
        let entry = FolderEntry::from_mailbox(MailboxInfo::default());
        let cursor = |epoch| FolderCursor::Basic {
            uidvalidity: crate::types::UidValidity::new(epoch).unwrap(),
            uidnext: crate::types::Uid::new(201),
            known_uids: UidSet::from_numbers([1, 200]),
        };
        entry.set_cursor(cursor(5));
        assert_eq!(
            entry.inventory_partitioning(VIEW),
            InventoryPartitioning::Full
        );
        let selected = crate::types::SelectedMailbox {
            uid_validity: crate::types::UidValidity::new(5),
            uid_next: crate::types::Uid::new(101),
            ..Default::default()
        };
        entry.observe_selection(entry.begin_selection(), &selected);
        assert_eq!(
            entry.inventory_partitioning(VIEW),
            InventoryPartitioning::UidRange {
                max_uid: Some(200),
                view: VIEW,
                uid_validity: 5,
            }
        );
        entry.set_cursor(cursor(6));
        assert_eq!(
            entry.inventory_partitioning(VIEW),
            InventoryPartitioning::Full
        );
    }
}
