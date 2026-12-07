//! The DAV polling cursor: one snapshot shape, one codec, one diff, one
//! watermark page slicer.
//!
//! Neither CalDAV nor CardDAV has a change feed it can rely on. Both poll a
//! collection with a depth-1 PROPFIND, keep `(href, etag)` per member in an
//! opaque cursor, and derive `Created` / `Updated` / `Destroyed` by comparing
//! the new listing against the stored one. The two crates carried that whole
//! mechanism twice - the byte codec, the merge diff, the page slicer, the
//! inventory projection - differing only in the words `calendar` and
//! `addressbook`, and one of the recorded drift defects (a snapshot path fixed
//! on one side only) lived here.
//!
//! What stays in the crates is what genuinely differs: the magic bytes, the
//! name of the token (`sync-token` against `getctag`), and the error each maps
//! a malformed cursor onto.

use std::collections::{BTreeMap, HashSet};

use bifrost_types::{
    AccountError, AccountOperation, Change, Fingerprint, InventoryEntry, ObjectChange,
    ObjectChangeKind, ObjectId, ServerVersion,
};

use crate::error::DavProtocol;
use crate::{DavHrefKey, dav_href_key};

/// One member of a polled collection: the href that identifies it and the
/// validator that says whether it changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub uri: String,
    pub etag: Option<bifrost_types::EntityTag>,
}

/// A cursor payload read back off the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedSnapshot {
    pub collection_url: String,
    /// The collection-level token this protocol persists: CalDAV's
    /// `sync-token`, CardDAV's `getctag`.
    pub token: Option<String>,
    pub entries: Vec<SnapshotEntry>,
}

#[must_use]
pub fn object_change(uri: &str, kind: ObjectChangeKind) -> Change {
    Change::ObjectChange(ObjectChange {
        id: ObjectId(uri.to_string()),
        kind,
    })
}

/// Project one snapshot member onto an inventory entry. A member with no etag
/// reports `ServerVersion::Unavailable` rather than a fabricated version.
#[must_use]
pub fn inventory_entry<D: crate::collection::Dialect>(entry: &SnapshotEntry) -> InventoryEntry {
    InventoryEntry {
        id: ObjectId(entry.uri.clone()),
        memberships: Vec::new(),
        blob_id: None,
        fingerprint: Fingerprint {
            server_version: entry
                .etag
                .clone()
                .map(|tag| ServerVersion::etag(D::DAV.protocol(), D::OBJECT_TYPE, tag))
                .unwrap_or(ServerVersion::Unavailable),
            size: None,
            flags_hash: bifrost_types::canonical_flags_hash(std::iter::empty::<&str>()),
        },
        thread_id: None,
        message_id: None,
        references: Vec::new(),
        in_reply_to: None,
    }
}

/// Diff two snapshots into object changes using href-equivalence indexes.
///
/// Suspected transient empty multistatus: a server returning zero hrefs against
/// a populated local snapshot would emit a `Destroyed` for every object and
/// wipe the consumer's store. Empty-versus-nonempty is therefore read as "no
/// observation", not "everything deleted".
///
/// Accepted cost, stated plainly because it is easy to re-file as a bug: a REAL
/// empty-out - a user deleting every member of the collection - is suppressed
/// along with the transient empty-207, on this poll AND on later ones, because
/// on the wire the two are identical. There is no signal that separates them,
/// so the choice is between never wrongly wiping a consumer's store and never
/// missing a genuine mass delete; both crates take the first, and the CalDAV
/// `sync-collection` lane (which is not exposed to a bare empty multistatus)
/// remains the path that does report one.
///
/// `current_failed` holds the hrefs the server reported *failed* within the 207
/// that produced `current`. A transiently-failed resource is not an absent one,
/// so it is never destroyed. Equivalent href spellings are paired by
/// [`DavHrefKey`], while emitted updates and destructions retain the old native
/// id. The index is temporary and never changes cursor or hydration identity.
#[must_use]
pub fn diff_snapshots(
    previous: &[SnapshotEntry],
    current: &[SnapshotEntry],
    current_failed: &[String],
) -> Vec<Change> {
    let observation = Observed::new(previous, current, current_failed);
    if observation.empty {
        return Vec::new();
    }
    let failed: HashSet<DavHrefKey> = current_failed
        .iter()
        .map(|href| dav_href_key(href))
        .collect();
    let previous_by_key = snapshot_index(previous);
    let mut current_by_key = snapshot_index(current);
    let mut changes = Vec::new();
    for (key, old_indices) in previous_by_key {
        let Some(mut new_indices) = current_by_key.remove(&key) else {
            for old_index in old_indices {
                push_destroyed_unless_failed(&mut changes, &failed, &previous[old_index].uri);
            }
            continue;
        };
        for old_index in old_indices {
            let old = &previous[old_index];
            // Exact spelling is only a tie-break INSIDE one identity bucket.
            // Keep it: old cursors can contain multiple published aliases, and
            // pairing their own spelling first avoids swapping their etags.
            // It never decides whether two resources are equivalent.
            let new_position = new_indices
                .iter()
                .position(|new_index| current[*new_index].uri == old.uri)
                .or_else(|| (!new_indices.is_empty()).then_some(0));
            if let Some(new_position) = new_position {
                let new = &current[new_indices.remove(new_position)];
                if old.etag != new.etag {
                    // Preserve the id the account already published even if
                    // this listing used an equivalent URL spelling.
                    changes.push(object_change(&old.uri, ObjectChangeKind::Updated));
                }
            } else {
                push_destroyed_unless_failed(&mut changes, &failed, &old.uri);
            }
        }
        for new_index in new_indices {
            changes.push(object_change(
                &current[new_index].uri,
                ObjectChangeKind::Created,
            ));
        }
    }
    for new_indices in current_by_key.into_values() {
        for new_index in new_indices {
            changes.push(object_change(
                &current[new_index].uri,
                ObjectChangeKind::Created,
            ));
        }
    }
    changes.sort_by(|left, right| change_id(left).cmp(change_id(right)));
    changes
}

fn snapshot_index(entries: &[SnapshotEntry]) -> BTreeMap<DavHrefKey, Vec<usize>> {
    let mut index = BTreeMap::<DavHrefKey, Vec<usize>>::new();
    for (position, entry) in entries.iter().enumerate() {
        index
            .entry(dav_href_key(&entry.uri))
            .or_default()
            .push(position);
    }
    for positions in index.values_mut() {
        positions.sort_by(|left, right| entries[*left].uri.cmp(&entries[*right].uri));
    }
    index
}

fn change_id(change: &Change) -> &str {
    match change {
        Change::ObjectChange(change) => &change.id.0,
        _ => "",
    }
}

fn push_destroyed_unless_failed(
    changes: &mut Vec<Change>,
    failed: &HashSet<DavHrefKey>,
    uri: &str,
) {
    if failed.contains(&dav_href_key(uri)) {
        return;
    }
    changes.push(object_change(uri, ObjectChangeKind::Destroyed));
}

// One decision for diffing, preservation and token advancement. An empty
// listing cannot justify wiping an enterprise user's populated local store.
struct Observed {
    empty: bool,
    complete: bool,
}

impl Observed {
    fn new(previous: &[SnapshotEntry], current: &[SnapshotEntry], failed: &[String]) -> Self {
        let empty = current.is_empty() && !previous.is_empty();
        Self {
            empty,
            complete: !empty && failed.is_empty(),
        }
    }
}

/// Whether a listing observed enough ground to advance its collection token.
/// Returned by the preservation helper so both DAV dialects use the same rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub complete: bool,
    pub pending: Vec<String>,
}

impl Observation {
    /// An incomplete observation must be retried from the prior token. With no
    /// prior token, keep snapshot polling until the missing ground is observed.
    #[must_use]
    pub fn advance_token(&self, previous: Option<String>, next: Option<String>) -> Option<String> {
        if self.complete { next } else { previous }
    }
}

/// Carry forward the members this poll did not actually observe, so the next
/// diff compares like with like.
///
/// A wholly empty listing against a populated previous snapshot is no
/// observation at all and the previous entries are kept verbatim. Otherwise the
/// entries whose hrefs the server reported failed are re-inserted from the
/// previous snapshot. URL equivalence is used only for this lookup: when a
/// current member matches an old one under another spelling, the old native id
/// is retained. Observed results are re-sorted and deduplicated by DAV identity.
/// A wholly unobserved persisted snapshot keeps its historical aliases until
/// a real listing can reconcile them. The returned observation also decides
/// whether the collection token can advance; preserving entries alone cannot make
/// checkpointing past a refused member safe.
pub fn preserve_unobserved_entries(
    previous: &[SnapshotEntry],
    current: &mut Vec<SnapshotEntry>,
    current_failed: &[String],
) -> Observation {
    let observed = Observed::new(previous, current, current_failed);
    let observation = Observation {
        complete: observed.complete,
        pending: current_failed.to_vec(),
    };
    if observed.empty {
        current.clear();
        current.extend_from_slice(previous);
        return observation;
    }
    current.sort_by(|left, right| left.uri.cmp(&right.uri));
    let previous_by_key = snapshot_index(previous);
    for entry in current.iter_mut() {
        let key = dav_href_key(&entry.uri);
        let Some(previous_indices) = previous_by_key.get(&key) else {
            continue;
        };
        let native_id = previous_indices
            .iter()
            .find(|index| previous[**index].uri == entry.uri)
            .or_else(|| previous_indices.first())
            .map(|index| previous[*index].uri.clone());
        if let Some(native_id) = native_id {
            entry.uri = native_id;
        }
    }
    let failed: HashSet<DavHrefKey> = current_failed
        .iter()
        .map(|href| dav_href_key(href))
        .collect();
    let observed: HashSet<DavHrefKey> = current
        .iter()
        .map(|entry| dav_href_key(&entry.uri))
        .collect();
    current.extend(
        previous
            .iter()
            .filter(|entry| {
                failed.contains(&dav_href_key(&entry.uri))
                    && !observed.contains(&dav_href_key(&entry.uri))
            })
            .cloned(),
    );
    current.sort_by(|left, right| left.uri.cmp(&right.uri));
    // Inventory must expose one resource per DAV identity. Keep the first
    // native spelling deterministically; changing aliases must not duplicate
    // an enterprise user's calendar event or contact.
    let mut seen = HashSet::new();
    current.retain(|entry| seen.insert(dav_href_key(&entry.uri)));
    observation
}

/// Encode a snapshot into cursor bytes behind `magic`.
#[must_use]
pub fn encode_snapshot(
    magic: &[u8],
    collection_url: &str,
    token: Option<&str>,
    entries: &[SnapshotEntry],
) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(magic);
    write_string(&mut bytes, collection_url);
    write_option_string(&mut bytes, token);
    write_u32(&mut bytes, entries.len());
    for entry in entries {
        write_string(&mut bytes, &entry.uri);
        write_option_string(&mut bytes, entry.etag.as_deref());
    }
    bytes
}

/// The structural reason a stored snapshot cannot be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SnapshotDecodeErrorKind {
    MagicMismatch,
    EntryCount,
    TrailingBytes,
    StringLength,
    Utf8,
    MissingTag,
    InvalidTag,
    TruncatedInteger,
    IntegerShape,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotDecodeError {
    pub kind: SnapshotDecodeErrorKind,
    label: String,
    detail: Option<String>,
}

impl SnapshotDecodeError {
    fn new(label: &str, kind: SnapshotDecodeErrorKind) -> Self {
        Self {
            kind,
            label: label.to_string(),
            detail: None,
        }
    }

    fn with_detail(mut self, detail: impl std::fmt::Display) -> Self {
        self.detail = Some(detail.to_string());
        self
    }
}

impl std::fmt::Display for SnapshotDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self.kind {
            SnapshotDecodeErrorKind::MagicMismatch => "magic mismatch",
            SnapshotDecodeErrorKind::EntryCount => "entry count exceeds remaining payload",
            SnapshotDecodeErrorKind::TrailingBytes => "has trailing bytes",
            SnapshotDecodeErrorKind::StringLength => "string length exceeds payload",
            SnapshotDecodeErrorKind::Utf8 => "string is not UTF-8",
            SnapshotDecodeErrorKind::MissingTag => "option tag is missing",
            SnapshotDecodeErrorKind::InvalidTag => "option tag is invalid",
            SnapshotDecodeErrorKind::TruncatedInteger => "integer is truncated",
            SnapshotDecodeErrorKind::IntegerShape => "integer shape",
        };
        write!(f, "{} cursor {reason}", self.label)?;
        if let Some(detail) = &self.detail {
            write!(f, ": {detail}")?;
        }
        Ok(())
    }
}

impl std::error::Error for SnapshotDecodeError {}

impl From<SnapshotDecodeError> for String {
    fn from(error: SnapshotDecodeError) -> Self {
        error.to_string()
    }
}

/// Decode cursor bytes written by [`encode_snapshot`].
///
/// `label` names the protocol in the diagnostics ("CalDAV" / "CardDAV"); the
/// caller wraps the returned message in its own cursor error so the classified
/// `AccountError` stays crate-local.
///
/// Every length read is bounded against what remains: the entry count is
/// rejected outright when it exceeds one entry per five remaining bytes (the
/// smallest an entry can encode), so a corrupt count cannot make this allocate
/// against a four-byte lie. Trailing bytes are an error too - a payload this
/// did not fully consume is not a payload this understood.
pub fn decode_snapshot(
    magic: &[u8],
    label: &str,
    bytes: &[u8],
) -> Result<DecodedSnapshot, SnapshotDecodeError> {
    let mut input = bytes;
    if !input.starts_with(magic) {
        return Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::MagicMismatch,
        ));
    }
    input = &input[magic.len()..];
    let collection_url = read_string(&mut input, label)?;
    let token = read_option_string(&mut input, label)?;
    let count = read_u32(&mut input, label)?;
    if count > input.len() / 5 {
        return Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::EntryCount,
        ));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        entries.push(SnapshotEntry {
            uri: read_string(&mut input, label)?,
            etag: read_option_string(&mut input, label)?.map(Into::into),
        });
    }
    if !input.is_empty() {
        return Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::TrailingBytes,
        ));
    }
    Ok(DecodedSnapshot {
        collection_url,
        token,
        entries,
    })
}

fn write_string(bytes: &mut Vec<u8>, value: &str) {
    write_u32(bytes, value.len());
    bytes.extend_from_slice(value.as_bytes());
}

fn write_option_string(bytes: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => {
            bytes.push(1);
            write_string(bytes, value);
        }
        None => bytes.push(0),
    }
}

fn write_u32(bytes: &mut Vec<u8>, value: usize) {
    let value = u32::try_from(value).unwrap_or(u32::MAX);
    bytes.extend_from_slice(&value.to_be_bytes());
}

fn read_string(input: &mut &[u8], label: &str) -> Result<String, SnapshotDecodeError> {
    let len = read_u32(input, label)?;
    if input.len() < len {
        return Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::StringLength,
        ));
    }
    let value = String::from_utf8(input[..len].to_vec()).map_err(|error| {
        SnapshotDecodeError::new(label, SnapshotDecodeErrorKind::Utf8).with_detail(error)
    })?;
    *input = &input[len..];
    Ok(value)
}

fn read_option_string(
    input: &mut &[u8],
    label: &str,
) -> Result<Option<String>, SnapshotDecodeError> {
    let Some((tag, rest)) = input.split_first() else {
        return Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::MissingTag,
        ));
    };
    *input = rest;
    match tag {
        0 => Ok(None),
        1 => read_string(input, label).map(Some),
        _ => Err(SnapshotDecodeError::new(
            label,
            SnapshotDecodeErrorKind::InvalidTag,
        )),
    }
}

fn read_u32(input: &mut &[u8], label: &str) -> Result<usize, SnapshotDecodeError> {
    let bytes = input.get(..4).ok_or_else(|| {
        SnapshotDecodeError::new(label, SnapshotDecodeErrorKind::TruncatedInteger)
    })?;
    let bytes = <[u8; 4]>::try_from(bytes).map_err(|error| {
        SnapshotDecodeError::new(label, SnapshotDecodeErrorKind::IntegerShape).with_detail(error)
    })?;
    let value = u32::from_be_bytes(bytes);
    *input = &input[4..];
    Ok(value as usize)
}

/// The version tag every DAV page cursor starts with. Version 2 added the
/// owning principal to the walk digest; a version-1 cursor is refused as
/// retired.
const WATERMARK_CURSOR_V2: &str = "dav-page-2:";

/// Hex length of the SHA-256 walk digest inside a page cursor.
const CRITERIA_HEX_LEN: usize = 64;

/// The digest a page cursor is bound to: SHA-256, hex, over the owning
/// principal, the operation and every input that selects the walk (the collection, the window and viewer
/// zone a range is planned on, the query a search sends), each length-prefixed
/// so two part lists can never spell the same bytes.
///
/// A watermark is only a position inside ONE ordering of ONE candidate set. A
/// cursor reused under another window, zone, query or collection used to
/// continue a different walk from a foreign href, skipping whatever sorts
/// before it there. An Outlook user who changes the week shown or the search
/// text expects the list to reload, never to silently miss events, so the
/// mismatch refuses with the restart-paging signal instead. The page size and
/// the lane (server REPORT or listing degrade) are deliberately NOT part of
/// it: both lanes order the same hrefs, so one cursor stays valid across a
/// mid-walk degrade. Hashing keeps raw search text out of caller-held bytes.
///
/// `owner` is the account the walk runs as: the absolute
/// `current-user-principal` URL discovery resolved at open. Two principals
/// can share an absolute collection URL and be shown different members, so a
/// cursor carried to another account would continue a walk over a candidate
/// set it was never a position in and skip hrefs. A user whose saved page
/// belongs to another login expects the list to reload, not to lose rows.
/// The principal, not the engine `AccountId`, is the identity: what a
/// position means is decided by who the server authenticates, so a label
/// reused for a different login must refuse and two labels on one login may
/// share. A principal that changes across reopen restarts paging.
#[must_use]
pub fn walk_criteria(owner: &str, operation: AccountOperation, parts: &[&str]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    let operation = format!("{operation:?}");
    for part in [owner, operation.as_str()]
        .into_iter()
        .chain(parts.iter().copied())
    {
        hasher.update(u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Read a page watermark cursor: the sort key of the LAST item the previous
/// page served, bound to the walk `criteria` (see [`walk_criteria`]). An
/// absent cursor is the start of the collection; a cursor minted under other
/// criteria, an unversioned one, or bytes this crate never minted are refused
/// through [`AccountError::invalid_page_cursor`], the restart-paging signal.
///
/// The watermark replaced an integer offset outright. An offset is only
/// meaningful against a materialized result set, so every continuation had to
/// re-fetch the whole collection in order to count into it; a key that lives in
/// the listing itself lets a page hydrate only its own members. It is also the
/// stronger cursor: an offset silently skips an item whenever something is
/// inserted before it between two pages, where a watermark cannot be moved
/// across by anything but a change of the key itself.
///
/// An empty payload is refused rather than read as "the beginning": every key
/// this pages on is a resource href, so an empty one is a corrupt cursor, and
/// silently restarting a pagination walk from item zero is the failure mode
/// with no symptom.
pub fn decode_watermark_cursor(
    cursor: Option<bifrost_types::PageCursor>,
    criteria: &str,
    operation: AccountOperation,
    protocol: DavProtocol,
) -> Result<Option<String>, AccountError> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let refuse = |detail: &str| {
        AccountError::invalid_page_cursor(
            operation,
            protocol.protocol(),
            format!("{} page cursor {detail}", protocol.label()),
        )
    };
    let value = String::from_utf8(cursor.into_bytes()).map_err(|_| refuse("is not UTF-8"))?;
    let body = value
        .strip_prefix(WATERMARK_CURSOR_V2)
        .ok_or_else(|| refuse("is malformed or retired"))?;
    let (digest, watermark) = body
        .split_at_checked(CRITERIA_HEX_LEN)
        .and_then(|(digest, rest)| Some((digest, rest.strip_prefix(':')?)))
        .ok_or_else(|| refuse("is malformed"))?;
    if digest != criteria {
        return Err(refuse("was minted by a walk with other criteria"));
    }
    if watermark.is_empty() {
        return Err(refuse("has an empty watermark"));
    }
    Ok(Some(watermark.to_owned()))
}

/// Mint the cursor bytes for a watermark, bound to the walk `criteria`.
#[must_use]
pub fn encode_watermark_cursor(criteria: &str, watermark: &str) -> bifrost_types::PageCursor {
    format!("{WATERMARK_CURSOR_V2}{criteria}:{watermark}")
        .into_bytes()
        .into()
}

/// One page taken out of a key-sorted sequence, plus the watermark that
/// continues it. `next_watermark` is absent when the page exhausted the
/// sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageSlice<T> {
    pub items: Vec<T>,
    pub next_watermark: Option<String>,
}

/// Take the page that follows `watermark` out of a sequence of keyed items.
///
/// `key` must yield a resource href that is stable across polls. Items are
/// ordered and deduplicated here by DAV identity ([`dav_href_key`]), and the
/// watermark is compared by the same identity, so an equivalent spelling of
/// the same href on a later request neither repeats nor skips it. Each
/// continuation re-runs the remote request, and DAV guarantees no ordering on
/// a multistatus, so slicing raw response order would let an unchanged result
/// set come back permuted between page one and page two and serve some
/// members twice while never serving others at all. Both DAV crates key on
/// the resource href before hydration expands recurrence instances, which is
/// the only key the depth-1 listing carries and the only one a member update
/// cannot move.
///
/// A member inserted BEFORE the watermark between two pages is therefore not
/// re-served, and one inserted after it is served on a later page - the
/// exactly-once property an integer offset could not hold.
///
/// A zero page size is an exhausted page, not a page of nothing that still
/// points at itself: re-emitting the current watermark whenever results exist
/// gives a consumer that follows `next_cursor` an infinite loop that never
/// advances and never delivers an item.
#[must_use]
pub fn slice_after_watermark<T>(
    items: Vec<T>,
    watermark: Option<&str>,
    page_size: usize,
    key: impl Fn(&T) -> &str,
) -> PageSlice<T> {
    if page_size == 0 {
        return PageSlice {
            items: Vec::new(),
            next_watermark: None,
        };
    }
    // Page identity and ordering must agree with the query candidate order.
    // A continuation may observe a different spelling of the same href.
    let mut keyed: Vec<_> = items
        .into_iter()
        .map(|item| (dav_href_key(key(&item)), item))
        .collect();
    keyed.sort_by(|left, right| left.0.cmp(&right.0));
    keyed.dedup_by(|left, right| left.0 == right.0);
    let watermark = watermark.map(dav_href_key);
    let mut remaining: Vec<_> = keyed
        .into_iter()
        .filter(|(identity, _)| watermark.as_ref().is_none_or(|mark| identity > mark))
        .map(|(_, item)| item)
        .collect();
    let more = remaining.len() > page_size;
    remaining.truncate(page_size);
    let next_watermark = if more {
        remaining.last().map(|item| key(item).to_string())
    } else {
        None
    };
    PageSlice {
        items: remaining,
        next_watermark,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(uri: &str, etag: Option<&str>) -> SnapshotEntry {
        SnapshotEntry {
            uri: uri.to_string(),
            etag: etag.map(Into::into),
        }
    }

    #[test]
    fn preservation_collapses_aliases_in_observed_snapshots() {
        let mut current = vec![
            entry("https://dav.test/c/%61", Some("first")),
            entry("https://dav.test/c/a", Some("second")),
            entry("https://dav.test/c/b", Some("other")),
        ];
        let observation = preserve_unobserved_entries(&[], &mut current, &[]);
        assert!(observation.complete);
        assert_eq!(
            current,
            vec![
                entry("https://dav.test/c/%61", Some("first")),
                entry("https://dav.test/c/b", Some("other")),
            ]
        );
    }

    #[test]
    fn watermark_uses_identity_when_the_next_report_changes_spelling() {
        let first = slice_after_watermark(
            crate::sorted_candidate_hrefs(vec![
                "https://dav.test/c/a".into(),
                "https://dav.test/c/b".into(),
            ]),
            None,
            1,
            String::as_str,
        );
        let next = slice_after_watermark(
            crate::sorted_candidate_hrefs(vec![
                "https://DAV.test:443/c/%61".into(),
                "https://DAV.test:443/c/b".into(),
            ]),
            first.next_watermark.as_deref(),
            1,
            String::as_str,
        );
        assert_eq!(next.items.len(), 1);
        assert!(crate::same_dav_url(&next.items[0], "https://dav.test/c/b"));
        assert!(next.next_watermark.is_none());
    }

    #[test]
    fn only_complete_observations_advance_tokens() {
        let previous = vec![entry("/c/a", Some("old"))];
        for (mut current, failed) in [
            (Vec::new(), Vec::new()),
            (vec![entry("/c/b", Some("new"))], vec!["/c/a".to_string()]),
        ] {
            let observation = preserve_unobserved_entries(&previous, &mut current, &failed);
            assert!(!observation.complete);
            assert_eq!(observation.pending, failed);
            assert_eq!(
                observation.advance_token(Some("old".into()), Some("new".into())),
                Some("old".into())
            );
            assert_eq!(observation.advance_token(None, Some("new".into())), None);
        }
        let mut current = previous.clone();
        let observation = preserve_unobserved_entries(&previous, &mut current, &[]);
        assert_eq!(
            observation.advance_token(Some("old".into()), Some("new".into())),
            Some("new".into())
        );
    }

    #[test]
    fn a_snapshot_round_trips_through_the_cursor_codec() {
        let entries = vec![entry("/c/one", Some("a")), entry("/c/two", None)];
        let bytes = encode_snapshot(b"MAGIC1", "/c/", Some("token-1"), &entries);

        let decoded = decode_snapshot(b"MAGIC1", "CalDAV", &bytes).expect("valid cursor");
        assert_eq!(decoded.collection_url, "/c/");
        assert_eq!(decoded.token.as_deref(), Some("token-1"));
        assert_eq!(decoded.entries, entries);
    }

    #[test]
    fn a_corrupt_entry_count_is_refused_rather_than_allocated() {
        let mut bytes = encode_snapshot(b"MAGIC1", "/c/", None, &[]);
        let tail = bytes.len() - 4;
        bytes[tail..].copy_from_slice(&u32::MAX.to_be_bytes());

        let error = decode_snapshot(b"MAGIC1", "CardDAV", &bytes).expect_err("refused");
        assert!(error.kind == SnapshotDecodeErrorKind::EntryCount, "{error}");
    }

    #[test]
    fn a_wholly_empty_listing_is_no_observation_rather_than_a_mass_delete() {
        let previous = vec![entry("/c/one", Some("a"))];
        assert!(diff_snapshots(&previous, &[], &[]).is_empty());
    }

    #[test]
    fn a_failed_href_is_preserved_rather_than_destroyed() {
        let previous = vec![entry("/c/one", Some("a")), entry("/c/two", Some("b"))];
        let current = vec![entry("/c/two", Some("b"))];

        assert!(diff_snapshots(&previous, &current, &["/c/one".to_string()]).is_empty());
        let unguarded = diff_snapshots(&previous, &current, &[]);
        assert!(matches!(
            unguarded.as_slice(),
            [Change::ObjectChange(ObjectChange {
                id,
                kind: ObjectChangeKind::Destroyed,
            })] if id.0 == "/c/one"
        ));
    }

    #[test]
    fn equivalent_member_spellings_keep_the_existing_native_id() {
        let native = "https://DAV.example.test:443/c/a%40b.ics";
        let listed = "https://dav.example.test/c/a@b.ics/";
        let previous = vec![entry(native, Some("old"))];
        let mut current = vec![entry(listed, Some("new"))];

        let observation = preserve_unobserved_entries(&previous, &mut current, &[]);
        assert!(observation.complete);
        assert_eq!(current, vec![entry(native, Some("new"))]);
        assert!(matches!(
            diff_snapshots(&previous, &current, &[]).as_slice(),
            [Change::ObjectChange(ObjectChange { id, kind: ObjectChangeKind::Updated })]
                if id.0 == native
        ));
        assert!(matches!(
            diff_snapshots(&previous, &[entry(listed, Some("new"))], &[]).as_slice(),
            [Change::ObjectChange(ObjectChange { id, kind: ObjectChangeKind::Updated })]
                if id.0 == native
        ));
        assert!(diff_snapshots(&previous, &[entry(listed, Some("old"))], &[]).is_empty());
    }

    #[test]
    fn an_equivalent_failed_href_preserves_the_previous_member() {
        let native = "https://DAV.example.test:443/c/a%40b.ics";
        let failed_spelling = "https://dav.example.test/c/a@b.ics/";
        let previous = vec![
            entry(native, Some("old")),
            entry("https://dav.example.test/c/z", Some("z")),
        ];
        let failed = vec![failed_spelling.to_string()];
        let listed = vec![entry("https://dav.example.test/c/z", Some("z"))];
        assert!(diff_snapshots(&previous, &listed, &failed).is_empty());
        let mut current = listed;

        let observation = preserve_unobserved_entries(&previous, &mut current, &failed);
        assert!(!observation.complete);
        assert_eq!(observation.pending, failed);
        assert!(current.contains(&entry(native, Some("old"))));
        assert!(diff_snapshots(&previous, &current, &[failed_spelling.to_string()]).is_empty());
    }

    /// A zero page size is an exhausted page, not a page of nothing that still
    /// points at itself: re-emitting the current watermark whenever results
    /// exist gives a consumer that follows `next_cursor` an infinite loop that
    /// never advances and never delivers an item.
    #[test]
    fn a_zero_page_size_is_exhausted_rather_than_self_pointing() {
        let slice = slice_after_watermark(hrefs(&["a", "b", "c"]), None, 0, String::as_str);
        assert!(slice.items.is_empty());
        assert!(slice.next_watermark.is_none());

        // The loop shape is the one with a cursor: a consumer that follows
        // `next_cursor` and asks for zero items must not be handed its own
        // watermark back, which advances nothing and delivers nothing forever.
        let continued =
            slice_after_watermark(hrefs(&["a", "b", "c"]), Some("a"), 0, String::as_str);
        assert!(continued.items.is_empty());
        assert!(continued.next_watermark.is_none());
    }

    fn keys(items: &[String]) -> Vec<&str> {
        items.iter().map(String::as_str).collect()
    }

    fn hrefs(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    /// The owning principal every codec test mints under.
    const P: &str = "https://dav.test/principals/alice/";

    #[test]
    fn a_watermark_cursor_round_trips_through_its_codec() {
        let criteria = walk_criteria(P, AccountOperation::EventsInRange, &["/c/"]);
        let bytes = encode_watermark_cursor(&criteria, "/c/two.ics");
        assert_eq!(
            decode_watermark_cursor(
                Some(bytes),
                &criteria,
                AccountOperation::EventsInRange,
                DavProtocol::CalDav
            )
            .expect("valid cursor"),
            Some("/c/two.ics".to_string())
        );
        assert_eq!(
            decode_watermark_cursor(
                None,
                &criteria,
                AccountOperation::EventsInRange,
                DavProtocol::CalDav
            )
            .expect("absent cursor"),
            None
        );
        // An empty payload, an empty watermark, a bare href and non-UTF-8
        // bytes are corrupt or retired cursors, never a silent restart from
        // the first member of the collection.
        for corrupt in [
            Vec::new(),
            encode_watermark_cursor(&criteria, "").into_bytes(),
            b"/c/two.ics".to_vec(),
            vec![0xff, 0xfe],
        ] {
            let error = decode_watermark_cursor(
                Some(corrupt.into()),
                &criteria,
                AccountOperation::EventsInRange,
                DavProtocol::CalDav,
            )
            .expect_err("corrupt cursor");
            assert!(is_page_cursor_refusal(&error), "{error:?}");
        }
    }

    fn is_page_cursor_refusal(error: &AccountError) -> bool {
        error.chain().iter().any(|cause| {
            matches!(
                cause,
                bifrost_types::Cause::Request(bifrost_types::RequestCause::InvalidArgument {
                    field: Some("page_cursor"),
                    ..
                })
            )
        })
    }

    /// A cursor is a position inside one walk: another principal, another
    /// collection, another query, the same parts under another operation, or
    /// the same parts split differently are all other walks and get the
    /// restart-paging signal.
    #[test]
    fn a_watermark_cursor_minted_under_other_criteria_is_refused() {
        let minted = walk_criteria(P, AccountOperation::EventsInRange, &["/c/", "2026-01-01"]);
        let cursor = encode_watermark_cursor(&minted, "/c/two.ics");
        for other in [
            walk_criteria(
                "https://dav.test/principals/bob/",
                AccountOperation::EventsInRange,
                &["/c/", "2026-01-01"],
            ),
            walk_criteria(P, AccountOperation::EventsInRange, &["/c/", "2026-01-02"]),
            walk_criteria(P, AccountOperation::EventsInRange, &["/d/", "2026-01-01"]),
            walk_criteria(P, AccountOperation::EventSearch, &["/c/", "2026-01-01"]),
            walk_criteria(P, AccountOperation::EventsInRange, &["/c/2026-01-01"]),
        ] {
            assert_ne!(other, minted);
            let error = decode_watermark_cursor(
                Some(cursor.clone()),
                &other,
                AccountOperation::EventsInRange,
                DavProtocol::CalDav,
            )
            .expect_err("foreign walk");
            assert!(is_page_cursor_refusal(&error), "{error:?}");
        }
        assert_eq!(
            walk_criteria(P, AccountOperation::EventsInRange, &["/c/", "2026-01-01"]),
            minted,
            "the digest is deterministic"
        );
    }

    #[test]
    fn a_watermark_page_continues_from_the_last_key_served() {
        let first = slice_after_watermark(hrefs(&["a", "b", "c"]), None, 2, String::as_str);
        assert_eq!(keys(&first.items), vec!["a", "b"]);
        assert_eq!(first.next_watermark.as_deref(), Some("b"));

        let second = slice_after_watermark(
            hrefs(&["a", "b", "c"]),
            first.next_watermark.as_deref(),
            2,
            String::as_str,
        );
        assert_eq!(keys(&second.items), vec!["c"]);
        assert_eq!(second.next_watermark, None);
    }

    /// The property the watermark exists for. Against an integer offset, `aa`
    /// arriving between the two pages pushes `b` behind the offset and it is
    /// never served; the watermark cannot be crossed by an insertion.
    #[test]
    fn an_insert_before_the_watermark_does_not_displace_a_later_page() {
        let first = slice_after_watermark(hrefs(&["a", "b", "c"]), None, 2, String::as_str);
        assert_eq!(keys(&first.items), vec!["a", "b"]);

        let second = slice_after_watermark(
            hrefs(&["a", "aa", "b", "c"]),
            first.next_watermark.as_deref(),
            2,
            String::as_str,
        );
        assert_eq!(keys(&second.items), vec!["c"]);
        // And one inserted AFTER the watermark is served on the later page
        // rather than lost.
        let with_insert = slice_after_watermark(
            hrefs(&["a", "b", "bb", "c"]),
            first.next_watermark.as_deref(),
            2,
            String::as_str,
        );
        assert_eq!(keys(&with_insert.items), vec!["bb", "c"]);
    }

    /// A watermark past every key is the end of the walk, not a page that
    /// points at itself.
    #[test]
    fn a_watermark_past_every_key_is_an_empty_final_page() {
        let slice = slice_after_watermark(hrefs(&["a", "b", "c"]), Some("z"), 2, String::as_str);
        assert!(slice.items.is_empty());
        assert!(slice.next_watermark.is_none());
    }
}
