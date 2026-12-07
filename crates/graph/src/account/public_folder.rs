//! No-delta-token public-folder sync strategy.
//!
//! Public folders have no `@odata.deltaLink`. The opaque cursor IS the
//! sync state: a `DateTimeReceived` watermark drives the incremental
//! timestamp poll, and a throttled full-id scan reconciles deletions the
//! timestamp poll structurally cannot see, including mail admission below
//! the watermark. Every projection uses returned mail classes and wire kinds.
//! The authoritative admitted-mail set rides inside the cursor for a cold
//! deletion baseline with no engine-side side table - the one
//! substantive departure from ratatoskr, which diffed against a SQLite
//! table. The whole algorithm decomposes into the pure helpers below so
//! every branch is unit-pinnable without a live EWS server.
//!
//! # Emission and paging contract
//!
//! This is the written contract the emission/paging code and its tests
//! conform to. It is the lightweight substitute for a spec: when
//! `Added` / `Updated` / `Destroyed` emit, and when the watermark /
//! deletion baseline / cursor checkpoint may advance, across the five
//! conditions below. EWS has no created/updated split, so an appearing
//! item is emitted as `Updated` plus an `Added` `ScopeChange` for its
//! folder (`emit_item_added`); "emit Added" below means exactly that pair.
//!
//! Two structural invariants gate everything:
//!
//! - **Every row is read by keyset, not offset.** `fetch_live_items` walks
//!   rows carrying a `DateTimeReceived` oldest first, each page a fresh `>=`
//!   query from offset zero (`keyset_walk`), so a deletion between pages
//!   cannot shift an unread row out of reach and let the watermark pass it.
//!   The untimestamped complement is keyset-walked the same way on its
//!   creation time, so no segment skips a row that stays in the folder. A
//!   window too dense for the time to page (a bulk import stamping
//!   thousands of items in one second) is walked on the item's article
//!   number instead (`window_walk`), never by offset.
//! - **A walk drives state only if it COMPLETED.** `fetch_live_items`
//!   returns `complete = false` when the walk stalled (a dense window it
//!   cannot exhaust, such as one on a server that does not number its rows)
//!   or hit `PUBLIC_FOLDER_PAGE_CAP` before the last page. A partial
//!   set must never advance the watermark, never diff deletions, never
//!   update the baseline, and never checkpoint (condition e).
//! - **Deletion diffing needs the FULL baseline vs. the FULL scan.**
//!   Diffing a complete baseline against a partial scan would falsely
//!   emit the unvisited tail as `Destroyed`; diffing a degraded (empty)
//!   baseline emits nothing. Even a COMPLETE walk can miss a live row (one
//!   that left the mail projection and came back while the walk passed it), so an
//!   absence is only a candidate: `Destroyed` needs the item's own point read
//!   to answer not-found or non-mail (`scan_candidates`, `Probe`).
//!
//! Conditions:
//!
//! - **(a) Timestamped incremental poll** (`watermark = Some`): the
//!   `DateTimeReceived >= watermark` restriction returns items at/after
//!   the watermark second. Each such item emits `Added`, except ids on
//!   the prior boundary second (`boundary_ids` - the inclusive `>=`
//!   re-fetches them, so they were already emitted last poll). On a
//!   complete poll the watermark advances to the newest received time
//!   seen and `boundary_ids` is recomputed at the new boundary.
//! - **(b) None-watermark folder** (`watermark = None`): the poll is
//!   unrestricted and returns the whole set every time. An id NEW to the
//!   `live_ids` baseline emits `Added` exactly once - whether it surfaces
//!   in the incremental poll or the full scan, and REGARDLESS of whether it
//!   carries a timestamp (an unrestricted None-watermark scan is the only
//!   entry point both for mail with no `DateTimeReceived`
//!   and for a timestamped item that first appears in the scan rather than
//!   the poll). To stop it re-emitting next cycle it is folded into the
//!   persisted baseline the SAME cycle: all incremental admissions are
//!   capped-and-folded when no scan runs; a complete scan installs its own
//!   authoritative set otherwise. Timestamped admissions must be retained too,
//!   so the next scan does not mistake them for sub-watermark additions.
//!   The same-cycle `emitted` set prevents poll/scan duplicate emissions.
//!   The watermark stays `None` until a timestamped item appears in a poll.
//! - **(c) Degraded (over-cap) folder** (`degraded = true`, `live_ids`
//!   empty): the deletion diff is skipped (no `Destroyed`) and the over-cap
//!   `Warning` fires once, only on the transition into degraded mode. That
//!   transition applies uniformly to whichever path grows the persisted
//!   baseline past `PUBLIC_FOLDER_LIVE_IDS_CAP` - the full-scan reassignment
//!   or the incremental admission fold - through the shared `capped_baseline`.
//!   Additions still flow while degraded: timestamped items via the
//!   incremental poll, and (None watermark) new-to-baseline items via the
//!   full scan. With an empty baseline the scan cannot dedupe, so it may
//!   re-emit the same ones each scan - idempotent `Added`, the best a
//!   baseline-free mode can do; the incremental fold is skipped while
//!   degraded (the baseline stays empty by contract). A recovery scan that
//!   drops back below the cap re-installs the baseline and clears
//!   `degraded`; it emits every row it lists as `Added` (it cannot tell
//!   which ones the consumer missed), keeps this cycle's poll admissions
//!   tracked, and leaves the next poll due to scan, so recovery never
//!   silently absorbs a row. Without a baseline, degraded mode
//!   cannot promise deletions, class retirements, in-place edit detection,
//!   sub-watermark timestamped admissions, or deduplication of scan additions.
//! - **(d) Page carrying unhandled item classes** (`Task`,
//!   ...): those rows are dropped from the item set (paging still advances
//!   off the server's wire offset, never the parsed count), and their
//!   class names surface as a single operator `Warning`. A class is
//!   warned about at most once per folder lifetime (`warned_classes` in
//!   the cursor); both the incremental poll and the full scan contribute
//!   observed classes, so a class only the unrestricted scan sees still
//!   warns.
//! - **(e) Incomplete page walk** (a dense window the article-number walk
//!   cannot exhaust, a row without a readable sort time, or page cap hit before
//!   `IncludesLastItemInRange`): the collected set is PARTIAL. The walk
//!   returns `complete = false`, and nothing is emitted, advanced or
//!   checkpointed off it. An incomplete incremental poll terminates the
//!   cycle as the crate's limit (`Internal(LimitExceeded)`), since it recurs
//!   every poll and retrying it as a network fault would loop forever. An
//!   incomplete FULL SCAN does not hold back a complete
//!   poll: the cycle applies as a scanless one, the scan stays due, and a
//!   limit-bound scan warns the operator. This prevents permanently skipping
//!   later pages and prevents diffing the full baseline against a partial
//!   scan.
//!
//! In-place edits and domain transitions below the watermark surface on a
//! complete scan. Over-cap mode cannot promise those transitions or deletions.

use std::time::{SystemTime, UNIX_EPOCH};

use bifrost_types::{
    AccountOperation, AccountStream, Change, ChangeCursor, Checkpoint, CursorScope, ErrorScope,
    Fingerprint, FolderId, InventoryEntry, MembershipScope, ObjectChange, ObjectChangeKind,
    ObjectId, PageBoundary, PrincipalId, ScopeChange, ScopeChangeKind, ServerVersion, SyncEvent,
    Warning, WarningKind,
};

use super::GraphAccount;
use super::cursor::{
    FULL_SCAN_INTERVAL_SECS, GraphCursorPayload, PUBLIC_FOLDER_LIVE_IDS_CAP, PublicFolderCursor,
    PublicFolderRouting, cap_live_ids, decode_cursor, encode_cursor,
};
use super::foreign::public_folder_id;
use super::graph_error::{
    CursorErrorContext, GraphErrorContext, cursor_error_to_account_error, ews_shared_scope_error,
};
use super::inventory::batch;
use crate::ews::{EwsClient, EwsError, EwsFolder, EwsItem};

/// Defensive cap on the number of `FindItem` pages one folder read walks,
/// both keyset segments together. Every page asks for
/// `FIND_ITEM_RESPONSE_LIMIT` rows, so this admits on the order of a million
/// wire rows, an order of magnitude beyond `PUBLIC_FOLDER_LIVE_IDS_CAP` even
/// with every page's step-back overlap and non-mail rows; it bites only a
/// misbehaving server whose pages keep moving the bound without ever
/// reporting the last row, which would otherwise spin the walk forever.
const PUBLIC_FOLDER_PAGE_CAP: usize = 1_000;

/// Which public folders this account actually SYNCS.
///
/// An organization can carry thousands of public folders holding millions
/// of items, so "discovered" and "synced" must be separate decisions:
/// discovery always browses and seeds the full readable hierarchy (that is
/// what makes the folders visible in `containers_list`), but only the
/// folders named here get a `CursorScope::Folder` and therefore a cursor,
/// an inventory pass, and a poll.
///
/// `#[non_exhaustive]`, so construct through [`PublicFolderScope::hierarchy_only`]
/// / [`PublicFolderScope::pinned`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublicFolderScope {
    /// Browse and project the hierarchy, sync nothing. The consumer sees
    /// every readable public folder and can pin one later.
    HierarchyOnly,
    /// Sync exactly these folders, named by tagged public folder id or native
    /// EWS id. Other folders are discovered and projected without syncing.
    Pinned(Vec<bifrost_types::FolderId>),
}

impl PublicFolderScope {
    /// Project the hierarchy without syncing any folder's items.
    // pub: the default-safe public-folder opt-in.
    #[must_use]
    pub fn hierarchy_only() -> Self {
        Self::HierarchyOnly
    }

    /// Sync only the named folders.
    // pub: consumers pin the public folders they want synced.
    #[must_use]
    pub fn pinned(folders: impl IntoIterator<Item = bifrost_types::FolderId>) -> Self {
        Self::Pinned(folders.into_iter().collect())
    }

    /// Whether this folder may emit a cursor scope (i.e. be synced).
    fn syncs(&self, folder: &FolderId) -> bool {
        match self {
            Self::HierarchyOnly => false,
            Self::Pinned(pinned) => pinned.iter().any(|id| {
                // A pin is explicitly public, so old native pins can migrate safely.
                super::foreign::public_folder_native(&id.0).unwrap_or(&id.0) == folder.0
            }),
        }
    }
}

/// Projection metadata for a discovered public folder, seeded alongside the
/// routing map so `containers_list` can render the hierarchy without
/// re-browsing EWS.
///
/// Deliberately separate from `PublicFolderRouting`: routing is serialized
/// into the opaque cursor payload, so adding display fields to it would tick
/// the cursor schema for data the sync loop never reads.
#[derive(Debug, Clone)]
pub(crate) struct PublicFolderMeta {
    pub(crate) display_name: String,
    /// The EWS `FolderClass` (`IPF.Note`, `IPF.Appointment`, ...), when the
    /// server reported one.
    pub(crate) folder_class: Option<String>,
    /// The parent folder in the public hierarchy, or `None` directly under
    /// the public-folders root.
    pub(crate) parent: Option<FolderId>,
    pub(crate) effective_rights: crate::ews::EwsEffectiveRights,
}

/// Defensive cap on the number of `FindFolder` browse calls during
/// hierarchy discovery. A public-folder hierarchy is a tree, so this
/// only bites a pathological (cyclic or enormous) hierarchy; the dedup
/// `visited` set already prevents re-browsing a folder. Bounds the
/// discovery round-trip count.
const PUBLIC_FOLDER_BROWSE_STEP_CAP: usize = 1_000;

// ── Pure helpers ────────────────────────────────────────────

/// Advance a watermark to the newest `received_at` seen in a batch.
///
/// EWS `DateTimeReceived` is RFC-3339 UTC, but the fractional-second
/// precision is inconsistent across items (`...00Z` vs `...00.5Z`), so a
/// raw string comparison mis-orders them: `'Z'` (0x5A) sorts after `'.'`
/// (0x2E), making `...00Z` look NEWER than `...00.5Z`. That would move
/// the watermark backward (re-fetching items) or forward past an item
/// (skipping it forever). Parse both sides to a real instant and compare
/// chronologically; the stored watermark is the original string of the
/// chronologically-newest value (preserving whatever precision the
/// server emitted so the `>=` restriction round-trips). An unparseable
/// timestamp is conservatively ignored for the comparison.
///
/// Calendar and contact items may not carry `DateTimeReceived`; such an
/// item contributes nothing here, so a mixed folder's watermark tracks
/// only its timestamped items, and a folder holding no timestamped items
/// keeps a `None` watermark. No-timestamp items are therefore invisible to
/// the `>=` timestamp poll: once any timestamped item sets a watermark,
/// the restriction excludes them. They are handled entirely by the
/// throttled full scan instead - which runs regardless of the watermark
/// (`scan_due`), emits appearing no-timestamp items as additions
/// (`scan_additions`), and reconciles their deletions against `live_ids`.
/// A `None`-watermark folder's unrestricted poll emits each id new to the
/// baseline once, then folds it into the persisted baseline so it does not
/// re-emit next poll (see the module-level contract, condition b).
///
/// `DateTimeReceived` is not a change watermark, so an in-place edit that
/// bumps the change key without moving the received time sits below the
/// incremental restriction. The complete scan compares `live_versions` and
/// emits that edit, bounded by the scan interval rather than losing it.
///
/// That leaves an ACCEPTED residual limit of the poll model, not a
/// regression, and it applies to every public-folder class including
/// `Message`. An in-place edit is invisible to this incremental lane in two
/// ways: it is late by up to `FULL_SCAN_INTERVAL_SECS` (the complete scan is
/// the only lane that sees it), and in the over-cap degraded mode
/// (`PublicFolderCursor.degraded`, snapshot above `PUBLIC_FOLDER_LIVE_IDS_CAP`)
/// `live_versions` is empty, so it is not emitted at all until the folder
/// falls back under the cap. Closing it needs a modification signal EWS can
/// restrict on - `LastModifiedTime` in place of `DateTimeReceived`, or a
/// different watermark model entirely - which is a change to the poll's
/// restriction and its cursor state, not a local fix here.
pub(crate) fn advance_watermark(prior: Option<String>, items: &[EwsItem]) -> Option<String> {
    let mut best = prior;
    let mut best_instant = best.as_deref().and_then(parse_received);
    for item in items {
        let Some(received) = item.received_at.as_ref() else {
            continue;
        };
        let Some(instant) = parse_received(received) else {
            continue;
        };
        if best_instant.is_none_or(|cur| instant > cur) {
            best = Some(received.clone());
            best_instant = Some(instant);
        }
    }
    best
}

/// Parse an EWS `DateTimeReceived` (RFC-3339 / ISO-8601 UTC) into a
/// comparable instant. Returns `None` for an unparseable value so the
/// caller can fall back conservatively rather than mis-order.
fn parse_received(raw: &str) -> Option<jiff::Timestamp> {
    raw.parse::<jiff::Timestamp>().ok()
}

/// An item's received time as an instant. A missing or unparseable value is
/// `None` everywhere in this module: such a row is untimestamped, left to the
/// full scan, which admits untimestamped additions in every mode.
fn received_instant(item: &EwsItem) -> Option<jiff::Timestamp> {
    item.received_at.as_deref().and_then(parse_received)
}

/// Collect the ids of items received at the `watermark` instant (compared
/// as instants, so two spellings of one time agree). These sit on the
/// inclusive (`>=`) restriction boundary and would be re-fetched on every
/// subsequent poll; the cursor remembers them so the next poll can skip
/// re-emitting the ones it already saw.
pub(crate) fn boundary_ids_at(watermark: Option<&str>, items: &[EwsItem]) -> Vec<String> {
    let Some(watermark) = watermark.and_then(parse_received) else {
        return Vec::new();
    };
    items
        .iter()
        .filter(|item| received_instant(item) == Some(watermark))
        .map(|item| item.item_id.clone())
        .collect()
}

/// Diff a fresh full-scan id set against the prior live-id snapshot.
/// Returns the ids that were in the snapshot but are absent from the
/// scan (i.e. deleted). The caller emits a `Destroyed` change for each.
pub(crate) fn deleted_ids(prior_snapshot: &[String], scan_set: &[String]) -> Vec<String> {
    use std::collections::HashSet;
    let live: HashSet<&str> = scan_set.iter().map(String::as_str).collect();
    prior_snapshot
        .iter()
        .filter(|id| !live.contains(id.as_str()))
        .cloned()
        .collect()
}

/// The deletion probe's verdict on one id a full scan did not affirmatively
/// list (`probe_item`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Probe {
    /// A correlated `ErrorItemNotFound`, or the item answered as no longer
    /// mail. The id is gone from the mail projection: emit `Destroyed`.
    Gone,
    /// The item answered as mail. Keep it tracked. The observation is the
    /// same update evidence a listed scan row gives - ChangeKey and complete
    /// flags - and is `None` when the flag read-back lacked either. Kept
    /// without an observation drives nothing and the cycle certifies no
    /// frontier: an Outlook user must never be told "up to date" while
    /// holding a version of the item older than the frontier, and EWS is not
    /// proven to move the ChangeKey on per-user read state in a public
    /// folder, so the key alone cannot vouch for the flags.
    Kept(Option<ProbeObservation>),
    /// The answer settled nothing (no class, a malformed or uncorrelated
    /// reply). Keep it tracked; the next scan asks again. A cycle with an
    /// undecided probe certifies no frontier: a deletion may be unreported.
    Undecided,
}

/// A kept item's version evidence from the probe's flag read-back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProbeObservation {
    pub(crate) change_key: String,
    pub(crate) flags: u64,
}

impl ProbeObservation {
    /// `Some` only when the answer carries a ChangeKey and flags complete
    /// enough to compare (`ews_complete_flags`): a missing read bit hashes
    /// the same as the last missing one and would hide a change.
    fn of(item: &EwsItem) -> Option<Self> {
        Some(Self {
            change_key: item.change_key.clone()?,
            flags: observed_flags(item)?,
        })
    }
}

/// The flag observation an item's answer gives, or `None` when it is not
/// complete enough to compare (`ews_complete_flags`). The one rule for a
/// listed scan row, a poll row and a probe's read-back alike: an absent or
/// unreadable read bit hashes the same as the last one and would hide a
/// per-user read change that kept the ChangeKey, so it is never stored or
/// compared as evidence.
fn observed_flags(item: &EwsItem) -> Option<u64> {
    super::get::ews_complete_flags(item).ok()?;
    Some(item_flags_hash(item))
}

/// Whether a point read places the item in this folder's mail projection.
fn probe_membership(item: &EwsItem, folder_id: &str) -> Option<bool> {
    let parent = item.parent_folder_id.as_deref();
    // Outlook removes the old folder's entry on a move, even when EWS
    // preserves the item id. A missing parent cannot confirm mail membership.
    if parent.is_some_and(|parent| parent != folder_id) {
        return Some(false);
    }
    if item.item_class.is_empty() {
        return None;
    }
    if !item.is_mail() {
        return Some(false);
    }
    parent.map(|_| true)
}

/// Judge one tracked id a complete scan did not settle. First read its class
/// and parent using properties valid for every item type. Read mail still
/// in the folder again with the flag shape, whose `message:IsRead` is valid
/// only for mail. The scan missed this item, so the probe is the cycle's only
/// observation of it, and keeping it on presence alone would let the cycle
/// certify over an update made before the frontier. The second answer is
/// judged the same way as the first; a property refusal there means the
/// item changed class between the two reads, which settles nothing until
/// the next scan. Any other failure is the caller's to terminate on.
async fn probe_item(
    ews: &EwsClient,
    id: &str,
    folder_id: &str,
    headers: &crate::ews::EwsHeaders,
) -> Result<(Probe, Option<EwsItem>), EwsError> {
    use crate::ews::SoapFaultCode;
    let presence = match ews.item_presence(id, headers).await {
        Ok(item) => item,
        Err(EwsError::SoapFault {
            code: SoapFaultCode::ErrorItemNotFound,
            ..
        }) => return Ok((Probe::Gone, None)),
        Err(EwsError::MalformedXml(_)) => return Ok((Probe::Undecided, None)),
        Err(error) => return Err(error),
    };
    match probe_membership(&presence, folder_id) {
        Some(true) => {}
        Some(false) => return Ok((Probe::Gone, None)),
        None => return Ok((Probe::Undecided, None)),
    }
    match ews
        .get_item(id, crate::ews::EwsItemShape::FlagsOnly, headers)
        .await
    {
        Ok(item) => match probe_membership(&item, folder_id) {
            Some(true) => Ok((Probe::Kept(ProbeObservation::of(&item)), Some(item))),
            Some(false) => Ok((Probe::Gone, None)),
            None => Ok((Probe::Undecided, None)),
        },
        Err(EwsError::SoapFault {
            code: SoapFaultCode::ErrorItemNotFound,
            ..
        }) => Ok((Probe::Gone, None)),
        Err(
            EwsError::MalformedXml(_)
            | EwsError::SoapFault {
                code: SoapFaultCode::ErrorInvalidPropertyRequest,
                ..
            },
        ) => Ok((Probe::Undecided, None)),
        Err(error) => Err(error),
    }
}

/// The ids a complete full scan cannot judge off its own rows: every id the
/// cursor tracks (the prior baseline, plus this cycle's incremental
/// admissions, which the consumer is about to hold) that the scan did not
/// list with a settled class.
///
/// A keyset `FindItem` walk over a folder that changes between pages can
/// miss a live row that left the mail projection and came back while the
/// walk passed it, or list one twice, but it never invents a row. So a row it did list is
/// affirmative evidence - of presence, or of a retirement out of mail - while
/// an absence proves nothing until the item is read on its own. A degraded
/// folder diffs nothing, so it has no candidates.
fn scan_candidates(pf: &PublicFolderCursor, poll: &ItemWalk, scan: &ItemWalk) -> Vec<String> {
    use std::collections::HashSet;
    if pf.degraded || !poll.complete || !scan.complete {
        return Vec::new();
    }
    let poll = admit_mail(poll.clone());
    let admitted = incremental_added_ids(
        &poll.items,
        pf.watermark.as_deref(),
        &pf.boundary_ids,
        &pf.live_ids,
    );
    let unresolved: HashSet<&str> = scan.unresolved.iter().map(String::as_str).collect();
    let affirmed: HashSet<&str> = scan
        .items
        .iter()
        .map(|item| item.item_id.as_str())
        .filter(|id| !unresolved.contains(id))
        .collect();
    extend_live_ids(pf.live_ids.clone(), &admitted)
        .into_iter()
        .filter(|id| !affirmed.contains(id.as_str()))
        .collect()
}

/// Decide whether a full-id deletion scan is due. A scan runs on any
/// changes poll (the folder is always established by the time
/// `changes_stream` calls this - the inventory pass mints the first
/// cursor) that has either never scanned or is past
/// `FULL_SCAN_INTERVAL_SECS` since the last one.
///
/// The scan is NOT gated on a watermark. A folder whose items carry no
/// `DateTimeReceived` (some calendar/contact items) keeps a `None`
/// watermark forever; gating on the watermark would mean such a folder
/// never reconciles deletions and never picks up no-timestamp additions
/// (the timestamp poll cannot see them). The full scan is those items'
/// only sync path, so it must run regardless of the watermark.
pub(crate) fn scan_due(cursor: &PublicFolderCursor, now: u64) -> bool {
    match cursor.last_full_scan_at {
        None => true,
        Some(last) => now.saturating_sub(last) >= FULL_SCAN_INTERVAL_SECS,
    }
}

/// Ids a full scan must emit as additions because the incremental poll did
/// not (or could not) surface them. Emit an id genuinely new to the prior
/// live-id baseline and not already emitted this cycle.
///
/// Bounded baselines admit all new-to-baseline mail, including timestamps
/// below the watermark. Degraded watermarked folders only scan untimestamped
/// additions because an empty baseline cannot deduplicate timestamped rows.
pub(crate) fn scan_additions(
    scan_items: &[EwsItem],
    prior_live: &[String],
    emitted: &std::collections::HashSet<String>,
    include_timestamped: bool,
) -> Vec<String> {
    use std::collections::HashSet;
    let live: HashSet<&str> = prior_live.iter().map(String::as_str).collect();
    scan_items
        .iter()
        .filter(|item| include_timestamped || received_instant(item).is_none())
        .filter(|item| !live.contains(item.item_id.as_str()))
        .filter(|item| !emitted.contains(&item.item_id))
        .map(|item| item.item_id.clone())
        .collect()
}

/// Ids the incremental timestamp poll must emit as `Added`. Always skips
/// ids on the prior boundary second (`prior_boundary`): the inclusive
/// `>=` restriction re-fetches those, and they were already emitted last
/// poll. Additionally, for a **None-watermark** folder the poll is
/// unrestricted and returns the whole established set every cycle, so ids
/// already in the `live_ids` baseline are skipped too - otherwise the
/// folder re-emits its entire inventory on every poll (condition b). Once
/// a watermark is set the restriction bounds the set to genuinely-new
/// items, so the baseline filter is a no-op there and is not applied.
///
/// With a watermark the poll's read starts a step BEFORE it
/// (`KEYSET_STEP_BACK`), so rows below the watermark come back as paging
/// overlap. Admission is judged against the persisted watermark itself, as
/// instants: after it is admitted, at it only off the prior boundary, below
/// it never (that is the full scan's territory, as it always was). A row
/// with no parseable received time is likewise the scan's.
///
/// This lane emits ARRIVALS only. An item edited in place without its
/// `DateTimeReceived` moving never reaches here, by construction of the
/// `>=` timestamp restriction upstream; the complete scan is what catches
/// it. See `advance_watermark` for the accepted limit that follows and what
/// would change it.
pub(crate) fn incremental_added_ids(
    items: &[EwsItem],
    watermark: Option<&str>,
    prior_boundary: &[String],
    live_ids: &[String],
) -> Vec<String> {
    use std::collections::HashSet;
    let boundary: HashSet<&str> = prior_boundary.iter().map(String::as_str).collect();
    let known: HashSet<&str> = live_ids.iter().map(String::as_str).collect();
    let floor = watermark.and_then(parse_received);
    items
        .iter()
        .filter(|item| !boundary.contains(item.item_id.as_str()))
        .filter(|item| match watermark {
            None => !known.contains(item.item_id.as_str()),
            Some(_) => match (received_instant(item), floor) {
                (Some(at), Some(floor)) => at >= floor,
                (Some(_), None) => true,
                (None, _) => false,
            },
        })
        .map(|item| item.item_id.clone())
        .collect()
}

/// The item classes seen unhandled this poll that have NOT yet been warned
/// about (source order, deduped). The caller emits one `Warning` for these
/// and folds them into the cursor's `warned_classes`, so a class warns at
/// most once per folder lifetime (condition d). `seen` is the union of the
/// incremental poll's and the full scan's unhandled classes.
pub(crate) fn newly_unhandled(seen: &[String], already_warned: &[String]) -> Vec<String> {
    use std::collections::HashSet;
    let known: HashSet<&str> = already_warned.iter().map(String::as_str).collect();
    let mut out: Vec<String> = Vec::new();
    for class in seen {
        if !known.contains(class.as_str()) && !out.contains(class) {
            out.push(class.clone());
        }
    }
    out
}

/// Fold the ids emitted this poll into the live-id deletion baseline,
/// deduped, prior ids first then the newly-added ones in emission order.
///
/// Without this, a None-watermark folder's unrestricted poll re-emits a
/// new untimestamped item on every poll until the next hourly full scan
/// finally installs it (the `live_ids` filter in `incremental_added_ids`
/// only bites once the id is in the baseline). Persisting emitted ids the
/// same cycle closes that (condition b). It is also correct for deletion
/// reconcile: an emitted id is genuinely live, so a later full scan that
/// no longer sees it still diffs it out as `Destroyed`.
///
/// The result is passed through `capped_baseline` by the caller, so a fold that
/// crosses `PUBLIC_FOLDER_LIVE_IDS_CAP` degrades exactly like the full-scan
/// path rather than shipping an over-cap baseline with `degraded == false`.
pub(crate) fn extend_live_ids(mut live: Vec<String>, added: &[String]) -> Vec<String> {
    use std::collections::HashSet;
    let mut seen: HashSet<String> = live.iter().cloned().collect();
    for id in added {
        if seen.insert(id.clone()) {
            live.push(id.clone());
        }
    }
    live
}

/// Apply the live-id hard cap to a candidate baseline, returning the
/// baseline to store, the new `degraded` flag, and whether THIS call
/// transitioned the folder into degraded mode (so the caller warns exactly
/// once). At/under the cap the candidate is kept and `degraded` clears; over
/// the cap the baseline empties, `degraded` sets, and the transition flag is
/// true only if the folder was not already degraded. Shared by the full-scan
/// reassignment and the incremental admission fold so both honor the
/// cap and the one-warning-on-transition rule identically.
///
/// Cap the ids, change keys and flag observations together. Clearing ids
/// separately can leave an unbounded observation map beside a degraded cursor.
fn capped_baseline(
    candidate: Vec<String>,
    versions: Vec<(String, String)>,
    flags: Vec<(String, u64)>,
    was_degraded: bool,
) -> Baseline {
    match cap_live_ids(candidate, PUBLIC_FOLDER_LIVE_IDS_CAP) {
        Some(set) => {
            let live: std::collections::HashSet<&str> = set.iter().map(String::as_str).collect();
            let live_versions = versions
                .into_iter()
                .filter(|(id, _)| live.contains(id.as_str()))
                .collect();
            let live_flags = flags
                .into_iter()
                .filter(|(id, _)| live.contains(id.as_str()))
                .collect();
            Baseline {
                live_ids: set,
                live_versions,
                live_flags,
                degraded: false,
                degrade_transition: false,
            }
        }
        None => Baseline {
            live_ids: Vec::new(),
            live_versions: Vec::new(),
            live_flags: Vec::new(),
            degraded: true,
            degrade_transition: !was_degraded,
        },
    }
}

/// The persisted public-folder baseline, produced only by `capped_baseline`.
pub(crate) struct Baseline {
    pub(crate) live_ids: Vec<String>,
    pub(crate) live_versions: Vec<(String, String)>,
    pub(crate) live_flags: Vec<(String, u64)>,
    pub(crate) degraded: bool,
    /// True when THIS call transitioned the folder into degraded mode, so
    /// the caller warns exactly once.
    pub(crate) degrade_transition: bool,
}

/// Collect the `(item id, change key)` pairs an item walk observed. Items
/// without a change key contribute nothing: absence is not a version, and
/// storing a placeholder would make the next scan report a spurious update.
fn item_versions(items: &[EwsItem]) -> Vec<(String, String)> {
    items
        .iter()
        .filter_map(|item| {
            item.change_key
                .clone()
                .map(|key| (item.item_id.clone(), key))
        })
        .collect()
}

fn item_flags_hash(item: &EwsItem) -> u64 {
    super::inventory::tracked_flags_hash(
        item.is_read.value().copied(),
        item.flag_status.value().map(String::as_str),
        item.categories
            .value()
            .into_iter()
            .flatten()
            .map(String::as_str),
    )
}

/// The complete flag observations an item walk gave (`observed_flags`). An
/// item with incomplete flags contributes nothing: it stays unknown.
fn item_flags(items: &[EwsItem]) -> Vec<(String, u64)> {
    items
        .iter()
        .filter_map(|item| observed_flags(item).map(|flags| (item.item_id.clone(), flags)))
        .collect()
}

/// The one fingerprint a public-folder item has, whichever read produced it:
/// the inventory entry, the `Metadata` hydration (which is that entry) and a
/// scan or probe `Observation` all build it here, so a consumer comparing an
/// observation against the hydration it applied compares like with like.
fn ews_fingerprint(change_key: Option<String>, flags_hash: u64) -> Fingerprint {
    Fingerprint {
        server_version: change_key
            .map(|etag| {
                ServerVersion::etag(
                    bifrost_types::Protocol::Ews,
                    bifrost_types::ObjectType::Email,
                    etag,
                )
            })
            .unwrap_or(ServerVersion::Unavailable),
        size: None,
        flags_hash,
    }
}

/// An `Observation` of a public-folder item, from a ChangeKey and a complete
/// flag observation (`observed_flags`).
fn observation(folder: &FolderId, item_id: &str, change_key: &str, flags: u64) -> Change {
    Change::Observed(bifrost_types::Observation {
        id: super::foreign::encode_public_item_id(folder, item_id),
        fingerprint: ews_fingerprint(Some(change_key.to_string()), flags),
    })
}

/// Project an `EwsItem` to an inventory entry, owner-tagged with both
/// the public folder and its content mailbox (the A5a owner-tag
/// pattern, so the consumer maps the scope to its public owner).
///
/// The id is folder-qualified (`encode_public_item_id`): a raw EWS `ItemId`
/// carries no hint of where it lives, so an unqualified id would reach
/// `get_stream` / `open_blob` with nothing to route on and fall through to
/// the Graph REST arm, which cannot address an EWS item at all.
pub(crate) fn item_to_inventory_entry(
    item: &EwsItem,
    folder: &FolderId,
    content_mailbox: &str,
) -> InventoryEntry {
    InventoryEntry {
        id: super::foreign::encode_public_item_id(folder, &item.item_id),
        memberships: vec![
            MembershipScope::Folder(public_folder_id(&folder.0)),
            MembershipScope::Owner(PrincipalId(content_mailbox.to_string())),
        ],
        blob_id: None,
        // Unusable evidence hashes as unknown (`None` / no status / no
        // categories), never as "unread" or "unflagged".
        fingerprint: ews_fingerprint(item.change_key.clone(), item_flags_hash(item)),
        thread_id: None,
        message_id: None,
        references: Vec::new(),
        in_reply_to: None,
    }
}

/// The hierarchy routing to browse with when Autodiscover did not answer
/// `PublicFolderInformation`.
///
/// Anchoring on the caller's own mailbox is what Exchange does when no
/// hierarchy hint is published, and it keeps `anchor_mailbox` a real,
/// non-empty identity - the value that later becomes the owner
/// `PrincipalId` on every item this leg emits. An empty anchor would tag
/// every public item with `Mailbox("")`.
///
/// Pure so the degradation decision is unit-pinnable without Autodiscover.
pub(crate) fn hierarchy_routing_fallback(user_email: &str) -> PublicFolderRouting {
    PublicFolderRouting {
        anchor_mailbox: user_email.to_string(),
        // No `InternalRpcClientServer` hint: send no `X-PublicFolderMailbox`
        // rather than inventing a server name.
        public_folder_mailbox: None,
    }
}

/// The routing a discovered public folder is seeded with: its own
/// content-mailbox routing when Autodiscover resolved one, else the
/// hierarchy routing the browse already succeeded with.
///
/// Split out (and pure) because it is the decision that separates "this
/// folder is projected but routes suboptimally" from the prior behavior,
/// "this folder does not exist as far as the consumer is concerned".
pub(crate) fn content_routing_or_hierarchy(
    content: Option<PublicFolderRouting>,
    hierarchy: &PublicFolderRouting,
) -> PublicFolderRouting {
    content.unwrap_or_else(|| hierarchy.clone())
}

/// Read-gate a discovered folder list: keep only folders the caller can
/// read. Advisory at discovery (don't emit an unreadable scope); the
/// authoritative per-operation gate is the live `ErrorAccessDenied`.
/// Pure so the read decision is unit-pinnable over a folder list.
pub(crate) fn readable_folders(folders: Vec<EwsFolder>) -> Vec<EwsFolder> {
    folders
        .into_iter()
        .filter(|folder| folder.effective_rights.read)
        .collect()
}

/// Collect rejected parsed classes alongside classes the parser cannot decode.
/// Each walk contributes a class once; the cursor suppresses repeat poll warnings.
fn admit_mail(mut walk: ItemWalk) -> ItemWalk {
    walk.items.retain(|item| {
        if item.is_mail() {
            return true;
        }
        let class = if item.item_class.is_empty() {
            &item.wire_kind
        } else {
            &item.item_class
        };
        if !walk.unhandled_classes.contains(class) {
            walk.unhandled_classes.push(class.clone());
        }
        false
    });
    walk
}

/// Build a scoped warning for item classes a poll returned that the parser
/// or admission rejects (`Task`, `IPM.Contact`, ...), so the
/// silent omission is visible to an operator. `None` when nothing was
/// dropped.
fn unhandled_classes_warning(folder_id: &str, unhandled: &[String]) -> Option<Warning> {
    if unhandled.is_empty() {
        return None;
    }
    Some(Warning::support_only(
        WarningKind::OperatorAttentionNeeded,
        format!(
            "public folder {folder_id} contains item classes not yet synced: {}",
            unhandled.join(", "),
        ),
    ))
}

/// Emit an appearing item and its routing membership. EWS gives no
/// created/updated split, matching Graph delta's upsert convention.
///
/// Only the folder membership belongs to this cursor. The content-mailbox
/// owner remains an inventory/discovery annotation: emitting it as a change
/// would leave it uncovered by the folder cursor. Outlook users expect each
/// public-folder change to route back to the folder that can refresh it.
/// The folder-qualified id also routes hydration through EWS.
fn emit_item_added(changes: &mut Vec<Change>, item_id: &str, folder: &FolderId) {
    let id = super::foreign::encode_public_item_id(folder, item_id);
    changes.push(Change::ObjectChange(ObjectChange {
        id: id.clone(),
        kind: ObjectChangeKind::Updated,
    }));
    changes.push(Change::ScopeChange(ScopeChange {
        id,
        membership: MembershipScope::Folder(public_folder_id(&folder.0)),
        kind: ScopeChangeKind::Added,
    }));
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The EWS client over the account's attached transport.
///
/// A missing transport is unreachable (the factory attaches before any
/// `GraphAccount` exists and nothing detaches it), so it is the client's own
/// invariant failing: `EwsError::Internal`, never a network fault. A retry of
/// the same request cannot re-attach, so a retryable classification here
/// could only loop.
pub(crate) fn ews_client(account: &GraphAccount) -> Result<EwsClient, EwsError> {
    account
        .mailboxes
        .primary()
        .account_net()
        .map(|net| {
            EwsClient::new(
                net,
                account.mailboxes.primary().ews_url(),
                account.mailboxes.primary().outlook_auth(),
            )
            .with_tally(account.mailboxes.primary().batch_tally())
        })
        .ok_or_else(|| EwsError::Internal("EWS client has no attached account transport".into()))
}

/// The result of walking a folder's `FindItem` pages.
#[derive(Clone)]
struct ItemWalk {
    items: Vec<EwsItem>,
    /// Deduped item classes the parser does not collect, in source order.
    unhandled_classes: Vec<String>,
    /// Whether the walk reached the last page. `false` means the walk
    /// stalled or hit the page cap: `items` is PARTIAL and must not drive
    /// the watermark, deletion diff, baseline, or checkpoint. See the
    /// module-level emission/paging contract, condition (e).
    complete: bool,
    /// Ids the walk listed without settling what they are: rows of one id
    /// that disagree on whether it is mail (a class change landing between
    /// pages of a shifting listing), or a row with no `ItemClass`. Their rows
    /// are not trusted to retire or destroy anything; the deletion probe
    /// decides them (`scan_candidates`).
    unresolved: Vec<String>,
}

/// Settle the rows of a keyset walk. Each page re-reads its step-back
/// overlap, so the same id comes back twice; the first row stands. Rows of one id
/// that disagree on mail-ness are both dropped and the id is unresolved, as is
/// any id whose row carries no class.
fn settle_rows(rows: Vec<EwsItem>) -> (Vec<EwsItem>, Vec<String>) {
    use std::collections::{HashMap, HashSet};
    let mut first_mail: HashMap<String, bool> = HashMap::new();
    let mut unresolved: Vec<String> = Vec::new();
    let mut conflicted: HashSet<String> = HashSet::new();
    let mut kept: Vec<EwsItem> = Vec::new();
    for row in rows {
        if row.item_class.is_empty() && !unresolved.contains(&row.item_id) {
            unresolved.push(row.item_id.clone());
        }
        match first_mail.get(&row.item_id) {
            None => {
                first_mail.insert(row.item_id.clone(), row.is_mail());
                kept.push(row);
            }
            Some(mail) if *mail != row.is_mail() => {
                if conflicted.insert(row.item_id.clone()) && !unresolved.contains(&row.item_id) {
                    unresolved.push(row.item_id.clone());
                }
            }
            Some(_) => {}
        }
    }
    kept.retain(|row| !conflicted.contains(&row.item_id));
    (kept, unresolved)
}

impl ItemWalk {
    /// The error an incomplete walk is reported as. Every walk is a keyset
    /// walk, and the places one stops (the page cap, a dense window whose
    /// rows the article number cannot page, a row without a readable sort
    /// time) recur on every poll over the same
    /// folder, so it is the crate's own limit, never a transient a retry of
    /// the same request would heal.
    fn incomplete_error(folder_id: &str) -> EwsError {
        EwsError::LimitExceeded(format!(
            "public folder {folder_id} cannot be paged: it needs more than \
             {PUBLIC_FOLDER_PAGE_CAP} pages, or rows stamped within one second \
             past a {FIND_ITEM_RESPONSE_LIMIT}-row response carry no article number \
             the walk can page on; the walk would \
             stop there again on every poll"
        ))
    }
}

/// What a live (non-repair) read covers.
#[derive(Debug, Clone, Copy)]
enum LiveRead<'a> {
    /// The incremental poll: timestamped rows from the watermark on.
    Since(&'a str),
    /// Establishment, the full scan, and a None-watermark poll: every row.
    Whole,
}

/// How far each keyset bound steps back from the last row it read.
///
/// The bound is the server's own rendering of a received time, sent back as
/// a restriction constant. If the store sorts at a finer precision than the
/// response renders and the rendering rounded UP, `>=` on it would jump
/// unread rows of the same instant. Stepping back covers any rendering and
/// comparison error up to this margin, which is the precision assumption
/// the walk rests on; the overlap it re-reads is deduplicated by
/// `settle_rows` and kept out of admission by the persisted watermark
/// (`incremental_added_ids`).
const KEYSET_STEP_BACK: jiff::SignedDuration = jiff::SignedDuration::from_secs(1);

/// The most rows one `FindItem` response is asked for: Exchange's default
/// per-response limit. A server may still answer fewer; every caller checks
/// what the response proves rather than assuming the request was honored.
const FIND_ITEM_RESPONSE_LIMIT: u32 = 1_000;

/// The next step of a keyset walk (`ItemRange::Received`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeysetStep {
    /// The server marked the last row in range: the walk is complete.
    Complete,
    /// Read on from this lower bound.
    Continue(jiff::Timestamp),
    /// The page does not move the bound forward (the caller reads it as a
    /// dense window): rows within one step-back of each other fill it,
    /// it came back short or empty without being the last, or its last wire
    /// row carries no parseable received time. No progress is proven.
    Stalled,
}

/// Decide a keyset page's next step. Progress is defined by the next query
/// bound strictly passing the current one; the bound is the LAST WIRE ROW's
/// received time (any class, `last_row_received`) stepped back by
/// `KEYSET_STEP_BACK`, so rows tied at that instant stay eligible.
fn keyset_step(
    includes_last: bool,
    last_row_received: Option<&str>,
    bound: Option<jiff::Timestamp>,
) -> KeysetStep {
    if includes_last {
        return KeysetStep::Complete;
    }
    let Some(next) = last_row_received
        .and_then(parse_received)
        .and_then(|last| last.checked_sub(KEYSET_STEP_BACK).ok())
    else {
        return KeysetStep::Stalled;
    };
    if bound.is_none_or(|bound| next > bound) {
        KeysetStep::Continue(next)
    } else {
        KeysetStep::Stalled
    }
}

/// Rows a walk has collected so far.
#[derive(Default)]
struct Collected {
    rows: Vec<EwsItem>,
    unhandled: Vec<String>,
    pages: usize,
}

impl Collected {
    fn take(&mut self, page: crate::ews::FindItemsResult) {
        for class in page.unhandled_classes {
            if !self.unhandled.contains(&class) {
                self.unhandled.push(class);
            }
        }
        self.rows.extend(page.items);
        self.pages += 1;
    }

    fn incomplete(self) -> ItemWalk {
        ItemWalk {
            items: self.rows,
            unhandled_classes: self.unhandled,
            complete: false,
            unresolved: Vec::new(),
        }
    }
}

/// Which keyset a walk segment pages on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keyset {
    /// Rows carrying a `DateTimeReceived`, ordered on it.
    Received,
    /// The untimestamped complement, ordered on `DateTimeCreated`.
    Created,
}

impl Keyset {
    fn range(self, bound: Option<&str>) -> crate::ews::ItemRange<'_> {
        match self {
            Self::Received => crate::ews::ItemRange::Received(bound),
            Self::Created => crate::ews::ItemRange::Unreceived(bound),
        }
    }

    fn last_row(self, page: &crate::ews::FindItemsResult) -> Option<&str> {
        match self {
            Self::Received => page.last_row_received.as_deref(),
            Self::Created => page.last_row_created.as_deref(),
        }
    }

    fn segment(self) -> crate::ews::Segment {
        match self {
            Self::Received => crate::ews::Segment::Received,
            Self::Created => crate::ews::Segment::Unreceived,
        }
    }
}

/// Reject a page that does not account for the rows it lists.
///
/// A page that dropped a row it carried (a second response or root, a row
/// outside `Items`, a supported row without an id) proves nothing about
/// that row; a last page must account for the whole restricted range in its
/// own rows, or an empty "last" page of a non-empty range would end the walk
/// with a live row unlisted; and one response naming an id twice stood that
/// row in for another it did not list. Repeats ACROSS pages are the overlap
/// a keyset re-reads, settled later. The server's malformation, not a place
/// the walk stops on every poll: it fails the way other malformed EWS
/// replies do, rather than as the crate's paging limit.
fn check_page(folder_id: &str, page: &crate::ews::FindItemsResult) -> Result<(), EwsError> {
    let mut ids = std::collections::HashSet::new();
    if !page.well_formed
        || (page.includes_last && !page.single_response_complete)
        || !page
            .items
            .iter()
            .all(|item| ids.insert(item.item_id.as_str()))
    {
        return Err(EwsError::MalformedXml(
            bifrost_types::DiagnosticText::support_only(format!(
                "public folder {folder_id}: a FindItem page does not account for the \
                 rows it lists"
            )),
        ));
    }
    Ok(())
}

/// Whether a page of the received segment lists a row whose received time
/// does not parse. Every such row matched `Exists(DateTimeReceived)`; one
/// whose time does not parse could never be admitted by the watermark,
/// which would still advance past it, so the walk proves nothing. Exchange
/// renders `xs:dateTime`; a reply that does not is the crate's limit. The
/// created segment judges only its boundary row: no admission rule reads a
/// creation time.
fn unreadable_received(keyset: Keyset, page: &crate::ews::FindItemsResult) -> bool {
    keyset == Keyset::Received
        && page
            .items
            .iter()
            .any(|item| received_instant(item).is_none())
}

/// Read every row of one segment whose sort time lies in `[from, before)`,
/// the window a time keyset page could not pass. Returns whether the window
/// was exhausted.
///
/// A bulk import or migration stamps thousands of items in one second, and
/// an enterprise user expects such a public folder to sync and repair
/// completely, not to stop at the crate's limit on every poll. Paging the
/// window by offset would reopen the tear the keyset closes (a balanced
/// insert and delete between two requests skips a stationary row, and a
/// degraded folder's watermark then passes it for good), so the window is
/// walked on a second keyset that is unique where the time is not: the
/// item's internet article number, each page a fresh query from offset zero
/// asking for numbers at or after the last one read. The inclusive bound
/// re-reads ties at the cut, so even a duplicated number cannot be stepped
/// over; a page whose last number does not pass the previous one proves no
/// progress and stops the walk. Every row of a numbered page must carry one
/// number, in ascending order, at or after the bound, or the page proves
/// nothing about the ordering it rests on. The rows carrying no number are
/// then read as their own partition, which must come back whole in one
/// accounted response.
///
/// The window's bounds are the very `>=` restriction the outer walk resumes
/// on (the upper one negated), so the two partition the segment at whatever
/// precision the server compares. A server that does not number its rows
/// leaves the window to the unnumbered read, which passes only a window of
/// one response: the limit the walk had before this fallback.
async fn window_walk(
    ews: &EwsClient,
    folder_id: &str,
    keyset: Keyset,
    from: Option<&str>,
    before: &str,
    headers: &crate::ews::EwsHeaders,
    out: &mut Collected,
) -> Result<bool, EwsError> {
    use crate::ews::{ItemRange, RowArticle, WindowPart};
    let range = |part| ItemRange::Window {
        segment: keyset.segment(),
        from,
        before,
        part,
    };
    let mut after: Option<i64> = None;
    loop {
        if out.pages >= PUBLIC_FOLDER_PAGE_CAP {
            return Ok(false);
        }
        let page = ews
            .find_items(
                folder_id,
                range(WindowPart::Numbered(after)),
                0,
                FIND_ITEM_RESPONSE_LIMIT,
                headers,
            )
            .await?;
        check_page(folder_id, &page)?;
        let numbers: Option<Vec<i64>> = page
            .row_articles
            .iter()
            .map(|article| match article {
                RowArticle::Number(number) => Some(*number),
                RowArticle::Absent | RowArticle::Malformed => None,
            })
            .collect();
        let ordered = numbers.as_ref().is_some_and(|numbers| {
            numbers.windows(2).all(|pair| pair[0] <= pair[1])
                && after.is_none_or(|after| numbers.first().is_none_or(|first| *first >= after))
        });
        let last = numbers.as_ref().and_then(|numbers| numbers.last().copied());
        let includes_last = page.includes_last;
        let unreadable = unreadable_received(keyset, &page);
        out.take(page);
        if !ordered || unreadable {
            return Ok(false);
        }
        if includes_last {
            break;
        }
        match last {
            Some(last) if after.is_none_or(|after| last > after) => after = Some(last),
            _ => return Ok(false),
        }
    }
    if out.pages >= PUBLIC_FOLDER_PAGE_CAP {
        return Ok(false);
    }
    let page = ews
        .find_items(
            folder_id,
            range(WindowPart::Unnumbered),
            0,
            FIND_ITEM_RESPONSE_LIMIT,
            headers,
        )
        .await?;
    check_page(folder_id, &page)?;
    let whole = page.single_response_complete && !unreadable_received(keyset, &page);
    out.take(page);
    Ok(whole)
}

/// Walk one keyset segment oldest first, each page a fresh query from
/// offset zero asked for `FIND_ITEM_RESPONSE_LIMIT` rows, the next bound one
/// `KEYSET_STEP_BACK` before the last wire row's sort time.
///
/// What the walk proves, and what the repair and the certificate rest on: a
/// STATIONARY row - in the folder for the whole walk, its sort time
/// unchanged - is never skipped. Every page is a fresh `>=` query, so an
/// insertion or deletion anywhere can only make the walk re-read a row
/// whose sort time is past the bound, never step over it. The only rows a
/// walk can miss are rows that enter the folder (or leave and re-enter it)
/// while it runs, and those are new to the consumer (`fetch_rebaseline_items`).
///
/// A page that does not move the bound (rows packed within a second of each
/// other past a full response, or a short page that is not the last) is
/// read as a window on the article number (`window_walk`), which carries the
/// same guarantee given its own assumptions. The walk ends incomplete only
/// where that window cannot be exhausted (a server that does not number
/// rows past one response, a response's worth of rows sharing one number,
/// a row without a readable sort time) or at the page cap: these recur on
/// every poll, so they are the crate's limit.
async fn keyset_walk(
    ews: &EwsClient,
    folder_id: &str,
    keyset: Keyset,
    start: Option<&str>,
    headers: &crate::ews::EwsHeaders,
    out: &mut Collected,
) -> Result<bool, EwsError> {
    let mut bound_text: Option<String> = start.map(|start| {
        parse_received(start)
            .and_then(|at| at.checked_sub(KEYSET_STEP_BACK).ok())
            .map_or_else(|| start.to_string(), |at| at.to_string())
    });
    let mut bound = bound_text.as_deref().and_then(parse_received);
    loop {
        if out.pages >= PUBLIC_FOLDER_PAGE_CAP {
            return Ok(false);
        }
        let page = ews
            .find_items(
                folder_id,
                keyset.range(bound_text.as_deref()),
                0,
                FIND_ITEM_RESPONSE_LIMIT,
                headers,
            )
            .await?;
        check_page(folder_id, &page)?;
        if unreadable_received(keyset, &page) {
            out.take(page);
            return Ok(false);
        }
        let step = keyset_step(page.includes_last, keyset.last_row(&page), bound);
        let last = keyset.last_row(&page).and_then(parse_received);
        out.take(page);
        let next = match step {
            KeysetStep::Complete => return Ok(true),
            KeysetStep::Continue(next) => next,
            // A page that cannot move the bound (more than a response's
            // worth of rows within a second of each other, or a server
            // answering short) is read as a window by `window_walk`, up to
            // one step past both its last row and the bound, and the walk
            // resumes at the window's end. A page whose last row carries no
            // readable sort time places no window: the crate's limit.
            KeysetStep::Stalled => {
                let Some(last) = last.filter(|_| false) else {
                    return Ok(false);
                };
                let floor = bound.map_or(last, |bound| bound.max(last));
                let Ok(end) = floor.checked_add(KEYSET_STEP_BACK) else {
                    return Ok(false);
                };
                let end_text = end.to_string();
                if !window_walk(
                    ews,
                    folder_id,
                    keyset,
                    bound_text.as_deref(),
                    &end_text,
                    headers,
                    out,
                )
                .await?
                {
                    return Ok(false);
                }
                end
            }
        };
        bound = Some(next);
        bound_text = Some(next.to_string());
    }
}

/// Read a folder. Also returns the deduped set of item classes the parser
/// does not collect (surfaced by the caller as a scoped warning) and whether
/// the walk COMPLETED.
///
/// Timestamped rows come from the received keyset walk, which an offset
/// shift cannot tear: before it, a deletion above a page boundary could skip
/// a live row the incremental watermark then advanced past, and a degraded
/// folder never admits a timestamped row below its watermark, so that
/// arrival was lost. `Whole` adds the untimestamped complement, keyset-walked
/// on its creation time, so neither segment can skip a stationary row. The
/// two segments are disjoint and a row does not move between them (an
/// item's received time is not added or removed in place). Both segments
/// share one page budget. A stalled or capped walk yields `complete =
/// false`: an incomplete walk the caller must reject rather than treat as a
/// full result.
async fn fetch_live_items(
    ews: &EwsClient,
    folder_id: &str,
    read: LiveRead<'_>,
    routing: &PublicFolderRouting,
) -> Result<ItemWalk, EwsError> {
    let headers = routing.headers();
    let mut out = Collected::default();
    let start = match read {
        LiveRead::Since(watermark) => Some(watermark),
        LiveRead::Whole => None,
    };
    if !keyset_walk(ews, folder_id, Keyset::Received, start, &headers, &mut out).await? {
        return Ok(out.incomplete());
    }
    if matches!(read, LiveRead::Whole)
        && !keyset_walk(ews, folder_id, Keyset::Created, None, &headers, &mut out).await?
    {
        return Ok(out.incomplete());
    }
    let (items, unresolved) = settle_rows(out.rows);
    Ok(ItemWalk {
        items,
        unhandled_classes: out.unhandled,
        complete: true,
        unresolved,
    })
}

/// Read the whole folder for a consumer repair: the same two-segment keyset
/// walk as the live lane's full scan, at any folder size.
///
/// A repair is asked to list the folder's membership so its continuation
/// can replay every difference from it (sighting closure). No EWS read can
/// list a public folder of more than one response at ONE state: a FindItem
/// response holds at most `FIND_ITEM_RESPONSE_LIMIT` rows on Exchange
/// Online, `SyncFolderItems` excludes public folders, and no folder-wide
/// fence is documented for them. So the repair rests on what the keyset
/// walk does prove (`keyset_walk`): no stationary row is skipped. A row it
/// lists that is deleted before the walk ends is probed and destroyed by the
/// first poll, which scans at once; a row that entered during the walk and
/// was missed is new to the baseline, and that scan admits it, below the
/// watermark too. What it cannot rule out is a row the consumer already
/// holds that left the mail projection and returned while the walk passed
/// it (an in-place class change and back, or a move out and in that keeps
/// the item id): the repair drops it and the first poll gives it back.
///
/// Chosen by the Outlook yardstick: an enterprise user expects a public
/// folder of tens of thousands of posts to repair and sync. Refusing every
/// folder over one response, as the single-response repair did, left the
/// repair owed for good on exactly the folders deployments have, to guard a
/// message that briefly leaves view under a concurrent round trip that a
/// public folder practically never sees.
///
/// Refused (`None`, the demand stays owed and is retried) when the walk
/// settles nothing about some row (`ItemWalk::unresolved`: a row with no
/// class, or rows of one id that disagree on mail-ness), since dropping it
/// would list a membership that omits a possibly live message; or when a
/// mail row carries no ChangeKey, since the continuation would have no
/// version to compare and could absorb an update unreported, so it could
/// never certify. An incomplete walk is returned as such and terminates as
/// the crate's limit.
async fn fetch_rebaseline_items(
    ews: &EwsClient,
    folder: &FolderId,
    routing: &PublicFolderRouting,
) -> Result<Option<ItemWalk>, EwsError> {
    let walk = fetch_live_items(ews, &folder.0, LiveRead::Whole, routing).await?;
    if walk.complete
        && (!walk.unresolved.is_empty()
            || walk
                .items
                .iter()
                .any(|item| item.is_mail() && item.change_key.is_none()))
    {
        return Ok(None);
    }
    Ok(Some(walk))
}

// ── Discovery ───────────────────────────────────────────────

/// Browse the public-folder hierarchy, seeding `routing_map` (content-mailbox
/// routing) and `public_folder_meta` (display name, folder class, parent,
/// effective rights) for every readable folder, and emit a
/// `CursorScope::Folder` ONLY for the folders the configured
/// [`PublicFolderScope`] allows.
///
/// The browse/seed half is deliberately unconditional: `containers_list`
/// projects the full readable hierarchy off these two maps, so a consumer can
/// see (and later pin) a folder it is not yet syncing. The scope half is
/// allowlisted, because an organization can carry thousands of public folders
/// holding millions of items and syncing all of them uninvited is exactly the
/// defect a silently-permissive default produces.
///
/// Both maps are filled here, synchronously under `SyncEngine::attach`'s
/// discovery call, which is what makes them populated by the time
/// `containers_list` runs. Do not defer either seeding to a lazier point.
///
/// Opt-in (`with_public_folders`); a per-folder Autodiscover/permission
/// failure is skipped with a scoped warning, never a discovery-wide failure
/// (A5a per-mailbox robustness). On a routing-resolution failure (no
/// public-folder hierarchy at all) the whole public-folder leg is skipped with
/// a single warning - the primary and shared mailboxes still discover.
pub(crate) async fn discover_public_folder_scopes(
    account: &GraphAccount,
    scope_policy: &PublicFolderScope,
) -> (
    Vec<CursorScope>,
    Vec<Warning>,
    Vec<bifrost_types::SkippedScope>,
) {
    let mut scopes = Vec::new();
    let mut warnings = Vec::new();
    // Every early return below leaves this false: only a browse that reached
    // the end of the whole hierarchy may prove a folder absent.
    account.public_folders.set_discovery_complete(false);
    let mut skips = Vec::new();
    let record_skip = |skips: &mut Vec<_>, scope, error| {
        skips.push(bifrost_types::SkippedScope {
            scope,
            error: super::graph_error::ews_error_to_account_error(
                error,
                GraphErrorContext::ews(AccountOperation::DiscoverCursorScopes),
            ),
        });
    };

    let Some(user_email) = account.user_email.clone() else {
        warnings.push(Warning::support_only(
            WarningKind::OperatorAttentionNeeded,
            "public-folder discovery skipped: no account email available".to_string(),
        ));
        record_skip(
            &mut skips,
            ErrorScope::Account,
            EwsError::Configuration(
                "public-folder discovery requires the account SMTP address".into(),
            ),
        );
        return (scopes, warnings, skips);
    };
    // Split the domain off the right of `@`; a malformed (no-`@`) email
    // has no usable domain (the prior `rsplit('@').next()` returned the
    // whole string, producing a bogus `guid@whole-email` replica SMTP).
    let Some(domain) = user_email.rsplit_once('@').map(|(_, d)| d.to_string()) else {
        warnings.push(Warning::support_only(
            WarningKind::OperatorAttentionNeeded,
            "public-folder discovery skipped: account email has no domain".to_string(),
        ));
        record_skip(
            &mut skips,
            ErrorScope::Account,
            EwsError::Configuration(
                "public-folder discovery requires the account SMTP address".into(),
            ),
        );
        return (scopes, warnings, skips);
    };

    // A missing Autodiscover hierarchy hint is a DEGRADATION, not a reason to
    // abandon the leg. `PublicFolderInformation` only names a preferred
    // hierarchy mailbox; the caller's own mailbox is a valid `X-AnchorMailbox`
    // for `publicfoldersroot`, and a deployment (or a harness) that does not
    // answer `GetUserSettings` still serves the hierarchy. Returning here
    // meant a single unanswered Autodiscover setting produced zero public
    // containers with nothing but a support-only warning to show for it.
    let routing = match account.discover_public_folder_routing(&user_email).await {
        Ok(routing) => routing,
        Err(_) => {
            warnings.push(Warning::support_only(
                WarningKind::OperatorAttentionNeeded,
                "public-folder hierarchy routing unavailable; browsing anchored on the \
                 account mailbox"
                    .to_string(),
            ));
            hierarchy_routing_fallback(&user_email)
        }
    };

    // Best-effort like every other failure in this leg, which has no error
    // channel: the warning names the internal invariant, so the missing
    // containers are not mistaken for an account with no public folders.
    let ews = match ews_client(account) {
        Ok(ews) => ews,
        Err(error) => {
            warnings.push(Warning::support_only(
                WarningKind::OperatorAttentionNeeded,
                format!("public-folder discovery skipped: internal invariant failed: {error}"),
            ));
            record_skip(&mut skips, ErrorScope::Account, error);
            return (scopes, warnings, skips);
        }
    };

    // Browse the hierarchy from the root using hierarchy headers (the
    // routing's anchor/server pair). FindFolder is a hierarchy op. The
    // hierarchy is a tree, so walk it breadth-first: each folder with
    // children re-enters the worklist as a parent to browse. The depth
    // bound is a defensive cap against a pathological (cyclic) hierarchy.
    let hierarchy_headers = routing.headers();
    let mut to_visit: Vec<String> = vec!["publicfoldersroot".to_string()];
    let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut steps = 0usize;

    while let Some(parent_id) = to_visit.pop() {
        if !visited.insert(parent_id.clone()) {
            continue;
        }
        // The root is a distinguished id, not a real folder, so a child of
        // it has no projectable parent container.
        let parent_container =
            (parent_id != "publicfoldersroot").then(|| FolderId(parent_id.clone()));
        steps += 1;
        if steps > PUBLIC_FOLDER_BROWSE_STEP_CAP {
            warnings.push(Warning::support_only(
                WarningKind::OperatorAttentionNeeded,
                "public-folder discovery truncated: hierarchy browse step cap reached".to_string(),
            ));
            record_skip(
                &mut skips,
                ErrorScope::Account,
                EwsError::LimitExceeded("public-folder hierarchy browse step cap reached".into()),
            );
            break;
        }

        let branch = parent_container
            .as_ref()
            .map_or(ErrorScope::Account, |folder| {
                ErrorScope::Cursor(CursorScope::Folder(public_folder_id(&folder.0)))
            });
        let (children, exhausted) = match ews.find_folder(&parent_id, &hierarchy_headers).await {
            Ok(children) => children,
            Err(error) => {
                // The root failing is fatal to the whole leg (no
                // hierarchy at all); a sub-folder failing is skipped.
                let msg = if parent_id == "publicfoldersroot" {
                    "public-folder discovery skipped: hierarchy browse failed".to_string()
                } else {
                    format!("public folder subtree {parent_id} skipped: browse failed")
                };
                warnings.push(Warning::support_only(
                    WarningKind::OperatorAttentionNeeded,
                    msg,
                ));
                record_skip(&mut skips, branch, error);
                continue;
            }
        };

        if !exhausted {
            record_skip(
                &mut skips,
                branch,
                EwsError::MalformedXml(bifrost_types::DiagnosticText::support_only(
                    "FindFolder did not identify a complete child listing",
                )),
            );
        }
        for folder in children
            .iter()
            .filter(|folder| !folder.effective_rights.read)
        {
            record_skip(
                &mut skips,
                ErrorScope::Cursor(CursorScope::Folder(public_folder_id(&folder.folder_id))),
                EwsError::SoapFault {
                    code: crate::ews::SoapFaultCode::ErrorAccessDenied,
                    detail: bifrost_types::DiagnosticText::support_only(
                        "public folder is unreadable",
                    ),
                },
            );
        }

        for folder in readable_folders(children) {
            // Recurse into branches before resolving routing, so a
            // routing failure on one folder never prunes its subtree.
            if folder.child_folder_count > 0 {
                to_visit.push(folder.folder_id.clone());
            }
            // Seeding is UNCONDITIONAL (that is the documented contract:
            // `containers_list` projects the full readable hierarchy off these
            // maps). Content-mailbox routing is a per-folder optimization -
            // it needs `PR_REPLICA_LIST` plus one Autodiscover round-trip per
            // replica GUID - so gating the seed on it, as this previously did,
            // silently produced an EMPTY routing map (and therefore zero public
            // containers and zero pinned scopes) on any deployment that does
            // not serve that chain. Fall back to the hierarchy routing, which
            // is the routing the browse itself just succeeded with.
            let content_routing =
                resolve_content_routing(account, &ews, &folder, &hierarchy_headers, &domain)
                    .await
                    .ok();
            if content_routing.is_none() {
                warnings.push(Warning::support_only(
                    WarningKind::OperatorAttentionNeeded,
                    format!(
                        "public folder {} content-mailbox routing unresolved; \
                         routing content ops on the hierarchy mailbox",
                        folder.display_name
                    ),
                ));
            }
            if let Some(scope) = seed_and_scope(
                account,
                scope_policy,
                &folder,
                parent_container.clone(),
                content_routing_or_hierarchy(content_routing, &routing),
            )
            .await
            {
                scopes.push(scope);
            }
        }
    }

    account
        .public_folders
        .set_discovery_complete(skips.is_empty());
    (scopes, warnings, skips)
}

/// Seed one discovered public folder into BOTH discovery maps and decide
/// whether it becomes a cursor scope.
///
/// The seeding is unconditional (that is what makes the folder visible in
/// `containers_list`); only the scope is allowlisted. Split out of the browse
/// loop so the seed-vs-sync split is unit-pinnable without a live EWS server.
async fn seed_and_scope(
    account: &GraphAccount,
    scope_policy: &PublicFolderScope,
    folder: &EwsFolder,
    parent: Option<FolderId>,
    routing: PublicFolderRouting,
) -> Option<CursorScope> {
    let folder_id = FolderId(folder.folder_id.clone());
    account
        .public_folders
        .seed(
            folder_id.clone(),
            routing,
            PublicFolderMeta {
                display_name: folder.display_name.clone(),
                folder_class: folder.folder_class.clone(),
                parent,
                effective_rights: folder.effective_rights.clone(),
            },
        )
        .await;
    (folder.folder_class.as_deref().is_some_and(|class| {
        crate::ews::EwsItemKind::from_folder_class(class) == crate::ews::EwsItemKind::Mail
    }) && scope_policy.syncs(&folder_id))
    .then(|| CursorScope::Folder(public_folder_id(&folder_id.0)))
}

/// Resolve a single public folder's content-mailbox routing: fetch its
/// `PR_REPLICA_LIST`, build the synthetic replica SMTP, and Autodiscover
/// the real content mailbox. The content ops route by that mailbox on
/// BOTH `X-AnchorMailbox` and `X-PublicFolderMailbox`.
async fn resolve_content_routing(
    account: &GraphAccount,
    ews: &EwsClient,
    folder: &EwsFolder,
    hierarchy_headers: &crate::ews::EwsHeaders,
    domain: &str,
) -> Result<PublicFolderRouting, ()> {
    // The replica list may already be on the FindFolder result, but
    // FindFolder does not request 0x6698; GetFolder does.
    let detailed = ews
        .get_folder(&folder.folder_id, hierarchy_headers)
        .await
        .map_err(|_| ())?;
    let replica = detailed.replica_list.ok_or(())?;
    // The bytes are already base64-decoded by the GetFolder parser; parse
    // them straight rather than re-encode-then-decode.
    let guids = crate::ews::decode_replica_bytes(&replica);
    if guids.is_empty() {
        return Err(());
    }
    // A public folder can be replicated across several content mailboxes;
    // try each replica GUID's Autodiscover lookup until one resolves
    // rather than committing to an arbitrary first entry.
    for guid in &guids {
        let stripped = guid.trim_matches(['{', '}']);
        let replica_smtp = super::autodiscover::construct_replica_smtp(stripped, domain);
        if let Ok(content_mailbox) = account.discover_content_mailbox(&replica_smtp).await {
            return Ok(PublicFolderRouting {
                anchor_mailbox: content_mailbox.clone(),
                public_folder_mailbox: Some(content_mailbox),
            });
        }
    }
    Err(())
}

// ── Streams ─────────────────────────────────────────────────

#[cfg(test)]
fn public_folder_inventory_stream(
    account: GraphAccount,
    scope: CursorScope,
) -> AccountStream<bifrost_types::InventoryEvent> {
    let super::scope::GraphScope::PublicFolder { native: folder, .. } =
        super::scope::GraphScope::parse(&scope).expect("public scope")
    else {
        panic!("public scope")
    };
    public_folder_inventory_stream_admitted(account, scope, folder)
}

pub(crate) fn public_folder_inventory_stream_admitted(
    account: GraphAccount,
    scope: CursorScope,
    folder: FolderId,
) -> AccountStream<bifrost_types::InventoryEvent> {
    public_folder_inventory(account, scope, folder, None)
}

pub(super) fn public_folder_rebaseline_stream(
    account: GraphAccount,
    scope: CursorScope,
    installed: PublicFolderCursor,
) -> AccountStream<bifrost_types::InventoryEvent> {
    public_folder_inventory(
        account,
        scope,
        FolderId(installed.folder_id),
        Some(installed.routing),
    )
}

fn public_folder_inventory(
    account: GraphAccount,
    scope: CursorScope,
    folder: FolderId,
    installed_routing: Option<PublicFolderRouting>,
) -> AccountStream<bifrost_types::InventoryEvent> {
    Box::pin(async_stream::stream! {
        use bifrost_types::{CoverageDomain, InventoryCompletion, InventoryEvent, PartitionEnd};

        let rebaseline = installed_routing.is_some();
        // Repair the same route a cold continuation would use. Discovery
        // need not still be available when Outlook repairs a saved folder.
        let routing = match installed_routing {
            Some(routing) => Some(routing),
            None => account.public_folders.public_folder_routing(&folder).await,
        };
        let Some(routing) = routing else {
            yield bifrost_types::InventoryEvent::Terminated(
                account.public_folders.missing_public_collection_route_error(
                    AccountOperation::SyncInventory,
                    &folder,
                    ErrorScope::Cursor(scope.clone()),
                    bifrost_types::ResourceKind::Mailbox,
                    &folder.0,
                ));
            return;
        };
        let owner = PrincipalId(routing.anchor_mailbox.clone());

        let (account, tally) = account.metered();

        let ews = match ews_client(&account) {
            Ok(ews) => ews,
            Err(error) => {
                let ctx = GraphErrorContext::ews(AccountOperation::SyncInventory)
                    .with_scope(ErrorScope::Cursor(scope.clone()));
                yield bifrost_types::InventoryEvent::Terminated(ews_shared_scope_error(
                    error, &scope, None, ctx,
                ));
                return;
            }
        };

        let observed = if rebaseline {
            fetch_rebaseline_items(&ews, &folder, &routing).await
        } else {
            fetch_live_items(&ews, &folder.0, LiveRead::Whole, &routing).await.map(Some)
        };
        let walk = match observed {
            Ok(Some(walk)) => walk,
            Ok(None) => {
                let message = "Public-folder repair listed a row it could not settle \
                               (no item class, conflicting classes, or a mail row without a \
                               ChangeKey); the repair stays owed and is retried";
                yield InventoryEvent::Warning(Warning::support_only(
                    WarningKind::StrategyDowngraded, message,
                ));
                let obligation = bifrost_types::InventoryObligation::Region {
                    key: bifrost_types::ObligationKey(b"ews:rebaseline-find-item".to_vec()),
                    failure_label: "ews:rebaseline-find-item".into(),
                    error: cursor_error_to_account_error(
                        super::cursor::CursorError::Unsupported,
                        CursorErrorContext::new(AccountOperation::SyncInventory, scope.clone()),
                    ),
                    recovery: bifrost_types::RegionRecovery::CheckpointBarrier { transient_replay: None },
                };
                yield InventoryEvent::Done(InventoryCompletion::new(
                    None, super::inventory::coverage_of(&scope, &[obligation]), PartitionEnd::MoreBeyond,
                ));
                return;
            }
            Err(error) => {
                let ctx = GraphErrorContext::ews(AccountOperation::SyncInventory)
                    .with_scope(ErrorScope::Cursor(scope.clone()));
                yield bifrost_types::InventoryEvent::Terminated(ews_shared_scope_error(
                    error, &scope, Some(&owner), ctx));
                return;
            }
        };
        // An incomplete establish or repair walk would seed a PARTIAL
        // deletion baseline, so the first incremental's reconcile would diff
        // the real inventory against a partial scan and falsely emit the tail
        // as Destroyed. Refuse to establish off it; retry next cycle.
        if !walk.complete {
            let ctx = GraphErrorContext::ews(AccountOperation::SyncInventory)
                .with_scope(ErrorScope::Cursor(scope.clone()));
            yield bifrost_types::InventoryEvent::Terminated(ews_shared_scope_error(
                ItemWalk::incomplete_error(&folder.0), &scope, Some(&owner), ctx));
            return;
        }
        let ItemWalk { items, unhandled_classes: unhandled, .. } = admit_mail(walk.clone());
        // The walk parsed every item's `ItemClass`; retain it so hydration
        // can build a class-conditional `GetItem` for an id whose class no
        // amount of parsing the id could recover.
        account.public_folders.record_public_item_classes(&folder, &walk.items).await;
        // The repair walks the mail projection. Outlook users expect it to
        // complete even if the folder also holds contacts or tasks. Record
        // those classes in the cursor without sending an inventory warning,
        // which the engine treats as incomplete coverage.
        if !rebaseline && let Some(warning) = unhandled_classes_warning(&folder.0, &unhandled) {
            yield bifrost_types::InventoryEvent::Warning(warning);
        }

        let watermark = advance_watermark(None, &items);
        let scan_set: Vec<String> = items.iter().map(|i| i.item_id.clone()).collect();
        let entries: Vec<InventoryEntry> = items
            .iter()
            .map(|item| item_to_inventory_entry(item, &folder, &routing.anchor_mailbox))
            .collect();

        // Establishment and rebaseline seed the deletion baseline from the
        // same items they publish. The first poll scans immediately so Outlook
        // sees removals of items deleted after this observation. An empty
        // `live_ids` above the cap degrades to
        // additions-only - emit the same one-warning-on-degrade the
        // changes path emits, rather than silently entering the degraded
        // mode (the documented one-warning-on-degrade contract).
        let baseline = capped_baseline(scan_set, item_versions(&items), item_flags(&items), false);
        let degraded = baseline.degraded;
        if degraded {
            yield bifrost_types::InventoryEvent::Warning(Warning::support_only(
                WarningKind::StrategyDowngraded,
                format!(
                    "public folder {} exceeds {} items; deletion reconcile \
                     disabled, syncing additions only",
                    folder.0, PUBLIC_FOLDER_LIVE_IDS_CAP,
                ),
            ));
        }
        // A repaired baseline over the cap is empty, so its continuation
        // could never retract a sighting the repair published. The repair is
        // incomplete, never a completion the engine has to see through.
        if rebaseline && degraded {
            let obligation = bifrost_types::InventoryObligation::Region {
                key: bifrost_types::ObligationKey(b"ews:rebaseline-over-cap".to_vec()),
                failure_label: "ews:rebaseline-over-cap".into(),
                error: cursor_error_to_account_error(
                    super::cursor::CursorError::Unsupported,
                    CursorErrorContext::new(AccountOperation::SyncInventory, scope.clone()),
                ),
                recovery: bifrost_types::RegionRecovery::CheckpointBarrier { transient_replay: None },
            };
            yield InventoryEvent::Done(InventoryCompletion::new(
                None, super::inventory::coverage_of(&scope, &[obligation]), PartitionEnd::MoreBeyond,
            ));
            return;
        }
        let boundary_ids = boundary_ids_at(watermark.as_deref(), &items);
        // Carry the known non-mail classes forward so the next poll does not
        // warn about rows this walk already classified.
        let first = PublicFolderCursor {
            folder_id: folder.0.clone(),
            routing: routing.clone(),
            watermark,
            last_full_scan_at: None,
            live_ids: baseline.live_ids,
            live_versions: baseline.live_versions,
            live_flags: baseline.live_flags,
            boundary_ids,
            degraded,
            warned_classes: unhandled.clone(),
            // A repair's walk settled every row and keyed every mail row
            // (`fetch_rebaseline_items`): the baseline stands for exactly
            // what the consumer is about to hold, so the continuation may
            // certify. A row with incomplete flags is not
            // refused: it enters the baseline unknown, so the continuation
            // reports an update at its first complete observation and cannot
            // certify while a listing still lacks it.
            continuous: rebaseline && !degraded,
        };
        let cursor = match encode_cursor(scope.clone(), GraphCursorPayload::public_folder(first)) {
            Ok(cursor) => cursor,
            Err(error) => {
                let ctx = CursorErrorContext::new(AccountOperation::SyncInventory, scope.clone());
                yield bifrost_types::InventoryEvent::Terminated(cursor_error_to_account_error(error, ctx));
                return;
            }
        };

        // Every inventory termination above returns before this success-only tail;
        // an Outlook user must never see a failed inventory marked complete.
        let checkpoint = Checkpoint::Change(cursor.clone());
        yield super::inventory::inventory_batch(
            entries,
            Vec::new(),
            PageBoundary::Final,
            if rebaseline { None } else { Some(cursor) },
            bifrost_types::InventoryCoverageReport::complete(CoverageDomain::full(scope.clone())),
            tally.take(),
        );
        yield InventoryEvent::Done(InventoryCompletion::complete(
            CoverageDomain::full(scope),
            Some(checkpoint),
            PartitionEnd::Exhausted,
        ));
    })
}

/// The outcome of reducing one public-folder changes poll. Keeps the whole
/// state machine (conditions a-e) pure and unit-pinnable: the async stream
/// only fetches the page walks and enacts this decision.
enum PollOutcome {
    /// An incomplete walk (the incremental poll or the full scan). Advance
    /// nothing, checkpoint nothing: the caller terminates retryably so the
    /// engine re-polls next cycle (condition e). No `Added`, no `Destroyed`,
    /// no watermark/baseline move.
    Retry,
    /// A completed poll: emit `changes` and any `warnings`, then checkpoint
    /// `cursor` (the advanced state).
    Apply {
        changes: Vec<Change>,
        warnings: Vec<Warning>,
        cursor: Box<PublicFolderCursor>,
        /// The cycle observed every change kind through the instant sampled
        /// before its first request (see `reduce_public_folder_poll`): end
        /// with `SyncEvent::CaughtUp`.
        certified: bool,
    },
}

/// Reduce one changes poll to a `PollOutcome`. Pure: the incremental page
/// walk (`poll`) and the optional full-scan walk (`scan`, `Some` only when
/// a deletion reconcile was due AND fetched) are already-fetched data, so
/// every branch of the emission/paging contract is testable without a live
/// EWS server. `now` is the reconcile clock stamped into `last_full_scan_at`.
///
/// A cycle certifies its frontier only with a complete scan, and only when
/// the cursor's baseline has stood for the consumer since its repair
/// (`PublicFolderCursor::continuous`), every listed mail row carries a
/// ChangeKey and complete flags (an update comparison against missing
/// evidence is inconclusive), every row the scan left unresolved is a
/// tracked id the probe judged, and every probe decided - a kept item with
/// the same evidence observed, so its update comparison ran too. The scan is
/// a keyset walk, which skips no row that stayed in the folder through it
/// (`keyset_walk`); a row that entered after the frontier and was missed is
/// not the certificate's to cover, and an untracked row that left the mail
/// projection and returned while the scan passed it is the same round trip
/// `fetch_rebaseline_items` accepts. Then the poll covered arrivals, the scan
/// arrivals below the watermark, updates and deletions, all through an
/// instant before the poll's first request. A scanless cycle sees no
/// deletion and no update, so it does not certify.
///
/// What the certificate covers is the scan-based reconciliation: every
/// difference between the cursor's baseline and observations made after the
/// frontier is announced, and every complete observation the scan made is
/// delivered as a `Change::Observed`. The baseline alone cannot see a state
/// the consumer fetched itself in between: a hydration that returns an
/// intermediate read state, reverted before the next scan under an unchanged
/// ChangeKey, leaves the baseline and the listing equal. Graph sees what it
/// fetched, not what the consumer applied or in what order, so an
/// account-side hydration ledger was rejected as unsound, and re-announcing
/// every item as `Updated` (a full-folder rehydration every scan interval)
/// as a standing cost. The observations move the comparison to the consumer,
/// which holds the hydrated fingerprint and re-reads only what differs; an
/// Outlook user then sees the server's read state within one scan interval.
fn reduce_public_folder_poll(
    mut pf: PublicFolderCursor,
    poll: &ItemWalk,
    scan: Option<&ItemWalk>,
    probes: &std::collections::HashMap<String, Probe>,
    now: u64,
) -> PollOutcome {
    use std::collections::HashSet;

    // (e) An incomplete incremental walk skips the tail it did not reach;
    // advancing off it would drop those pages forever. Retry next cycle.
    if !poll.complete {
        return PollOutcome::Retry;
    }
    // (e) A PARTIAL scan would falsely emit the unvisited tail as Destroyed
    // and drop it from the baseline, so it drives nothing: the cycle applies
    // as a scanless one and the scan stays due. It does not hold back the
    // complete incremental poll, or a range the scan cannot page through
    // would stop every arrival reaching an Outlook user.
    let scan = scan.filter(|scan| scan.complete);
    let was_continuous = pf.continuous;
    // Judged against the cursor as it stood, before this poll moves it.
    let candidates: HashSet<String> = scan
        .map(|scan| scan_candidates(&pf, poll, scan))
        .unwrap_or_default()
        .into_iter()
        .collect();
    // A row the scan listed without settling what it is (`ItemWalk::
    // unresolved`) is judged only by a probe, and only tracked ids are
    // probed. An unresolved id the cursor does not track may be a live
    // arrival the scan dropped, so the cycle cannot certify over it.
    let unresolved_judged = scan.is_none_or(|scan| {
        scan.unresolved
            .iter()
            .all(|id| candidates.contains(id.as_str()))
    });

    let poll = admit_mail(poll.clone());
    let scan = scan.cloned().map(admit_mail);
    // Every listed mail row must carry the evidence its update comparison
    // needs: a ChangeKey, and complete flags, since EWS is not proven to move
    // the key on a per-user read change in a public folder.
    let keyed_scan = scan.as_ref().is_some_and(|scan| {
        scan.items
            .iter()
            .all(|item| item.change_key.is_some() && observed_flags(item).is_some())
    });

    let folder = FolderId(pf.folder_id.clone());
    let mut changes: Vec<Change> = Vec::new();
    let mut warnings: Vec<Warning> = Vec::new();
    // Ids emitted this poll, so the deletion-scan additions pass does not
    // double-emit them.
    let mut emitted: HashSet<String> = HashSet::new();
    // Unhandled classes observed across BOTH the incremental poll and the
    // full scan; warned about once at the end (condition d).
    let mut unhandled_seen: Vec<String> = Vec::new();
    for class in &poll.unhandled_classes {
        if !unhandled_seen.contains(class) {
            unhandled_seen.push(class.clone());
        }
    }

    // 1. Incremental emissions. Skip the prior boundary second (re-fetched
    // by the inclusive `>=`) and, for a None-watermark folder, ids already
    // in the baseline (condition b).
    let incremental_ids = incremental_added_ids(
        &poll.items,
        pf.watermark.as_deref(),
        &pf.boundary_ids,
        &pf.live_ids,
    );
    for id in &incremental_ids {
        emitted.insert(id.clone());
        emit_item_added(&mut changes, id, &folder);
    }
    let prior_watermark = pf.watermark.as_deref().and_then(parse_received);
    pf.watermark = advance_watermark(pf.watermark.take(), &poll.items);
    // While the watermark stands still, the ids already on its boundary stay
    // there: the overlapping read re-lists them every poll, and forgetting
    // one would replay it.
    let mut boundary = if pf.watermark.as_deref().and_then(parse_received) == prior_watermark {
        std::mem::take(&mut pf.boundary_ids)
    } else {
        Vec::new()
    };
    boundary = extend_live_ids(
        boundary,
        &boundary_ids_at(pf.watermark.as_deref(), &poll.items),
    );

    // 2. Throttled deletion reconcile (only when a scan was due + fetched).
    let mut degrade_transition = false;
    if let Some(scan) = scan.as_ref() {
        for class in &scan.unhandled_classes {
            if !unhandled_seen.contains(class) {
                unhandled_seen.push(class.clone());
            }
        }
        let scan_set: Vec<String> = scan.items.iter().map(|i| i.item_id.clone()).collect();
        let prior_versions: std::collections::HashMap<&str, &str> = pf
            .live_versions
            .iter()
            .map(|(id, version)| (id.as_str(), version.as_str()))
            .collect();
        let prior_flags: std::collections::HashMap<&str, u64> = pf
            .live_flags
            .iter()
            .map(|(id, hash)| (id.as_str(), *hash))
            .collect();
        let tracked_before: HashSet<&str> = pf.live_ids.iter().map(String::as_str).collect();
        for item in &scan.items {
            if emitted.contains(&item.item_id) {
                continue;
            }
            let key_changed = item
                .change_key
                .as_deref()
                .zip(prior_versions.get(item.item_id.as_str()))
                .is_some_and(|(key, prior)| *prior != key);
            // Only a complete observation is compared. Against an unknown
            // baseline (an earlier row or poll row without complete flags,
            // or a cursor from before this rule) it reports an update: what
            // the consumer holds was never compared, so it is refreshed. An
            // incomplete row against a known baseline also reports one: a
            // field it did read may have moved, and any refresh leaves the
            // consumer holding flags this cursor never observed, so the
            // entry drops to unknown below and the next complete row
            // reports again. Keeping the old entry instead would let a read
            // toggle under the same key, landing after that refresh, compare
            // equal later. The cycle cannot certify (`keyed_scan`).
            // An untracked row is an arrival, emitted below with its scope.
            let flags_changed = tracked_before.contains(item.item_id.as_str())
                && match observed_flags(item) {
                    Some(now) => prior_flags.get(item.item_id.as_str()) != Some(&now),
                    None => prior_flags.contains_key(item.item_id.as_str()),
                };
            if key_changed || flags_changed {
                changes.push(Change::ObjectChange(ObjectChange {
                    id: super::foreign::encode_public_item_id(&folder, &item.item_id),
                    kind: ObjectChangeKind::Updated,
                }));
                emitted.insert(item.item_id.clone());
            }
        }
        // A degraded (empty snapshot, was over cap) folder skips the
        // deletion diff and emits no Destroyed.
        //
        // The diff runs over everything the cursor tracks: the prior baseline
        // and this cycle's incremental admissions, which the consumer is
        // about to hold. An id the scan listed as non-mail is an observed
        // retirement. An id the scan did not settle is destroyed only on the
        // probe's `Gone`; otherwise it stays tracked with the observations it
        // already had. A torn offset-paged walk cannot make an Outlook user
        // watch a live post vanish, and a post really deleted elsewhere still
        // leaves view at this scan.
        let mut retained: Vec<String> = Vec::new();
        if !pf.degraded {
            let tracked = extend_live_ids(pf.live_ids.clone(), &incremental_ids);
            let mut gone_ids: Vec<String> = Vec::new();
            for id in deleted_ids(&tracked, &scan_set) {
                if candidates.contains(&id) && probes.get(&id) != Some(&Probe::Gone) {
                    retained.push(id);
                } else {
                    gone_ids.push(id);
                }
            }
            // A removal verdict governs the whole batch: an `Updated` before
            // the `Destroyed` would send the consumer to hydrate a deleted
            // item, so this cycle's other changes for the id are withdrawn.
            let gone_encoded: HashSet<ObjectId> = gone_ids
                .iter()
                .map(|id| super::foreign::encode_public_item_id(&folder, id))
                .collect();
            changes.retain(|change| match change {
                Change::ObjectChange(object) => !gone_encoded.contains(&object.id),
                Change::ScopeChange(scope) => !gone_encoded.contains(&scope.id),
                _ => true,
            });
            for gone in gone_ids {
                // Same folder-qualified id form the additions use, so the
                // consumer's destroy matches the id it stored.
                changes.push(Change::ObjectChange(ObjectChange {
                    id: super::foreign::encode_public_item_id(&folder, &gone),
                    kind: ObjectChangeKind::Destroyed,
                }));
            }
        }
        // A degraded cursor ran no diff, so nothing above retained this
        // cycle's poll admissions. If this scan recovers the baseline, an
        // admission the scan did not list must still be tracked: the
        // consumer is about to hold it, and only a tracked id can be probed
        // and destroyed later.
        if pf.degraded {
            let listed: HashSet<&str> = scan_set.iter().map(String::as_str).collect();
            retained.extend(
                incremental_ids
                    .iter()
                    .filter(|id| !listed.contains(id.as_str()))
                    .cloned(),
            );
        }
        // The full scan is authoritative for the baseline (it already
        // includes this cycle's incremental emissions), so reassign from the
        // scan set and cap/degrade uniformly. A retained id keeps the
        // observations it had: the prior baseline's, or for an admission made
        // this cycle, the poll row's.
        let mut versions = item_versions(&scan.items);
        // A listed row whose ChangeKey went unobserved keeps the key the
        // consumer's copy was last compared against, so the next keyed scan
        // still reports an update made meanwhile rather than seeding it.
        let keyless: HashSet<&str> = scan
            .items
            .iter()
            .filter(|item| item.change_key.is_none())
            .map(|item| item.item_id.as_str())
            .collect();
        versions.extend(
            pf.live_versions
                .iter()
                .filter(|(id, _)| keyless.contains(id.as_str()))
                .cloned(),
        );
        // A listed row with incomplete flags leaves its id unknown (see the
        // comparison above), unlike a keyless row's retained key.
        let mut flags = item_flags(&scan.items);
        if !retained.is_empty() {
            let keep: HashSet<&str> = retained.iter().map(String::as_str).collect();
            let prior_ids: HashSet<&str> = pf.live_ids.iter().map(String::as_str).collect();
            versions.extend(
                pf.live_versions
                    .iter()
                    .filter(|(id, _)| keep.contains(id.as_str()))
                    .cloned(),
            );
            flags.extend(
                pf.live_flags
                    .iter()
                    .filter(|(id, _)| keep.contains(id.as_str()))
                    .cloned(),
            );
            for item in poll.items.iter().filter(|item| {
                keep.contains(item.item_id.as_str()) && !prior_ids.contains(item.item_id.as_str())
            }) {
                if let Some(key) = &item.change_key {
                    versions.push((item.item_id.clone(), key.clone()));
                }
                if let Some(seen) = observed_flags(item) {
                    flags.push((item.item_id.clone(), seen));
                }
            }
            // A kept id's probe observation is compared exactly as a listed
            // row would be, and replaces what it is compared against. With no
            // observation nothing moves: the evidence stays as the consumer
            // last saw it, so the next scan or probe still reports a change
            // made meanwhile, and this cycle does not certify. A same-cycle
            // admission already sent the consumer to hydrate it, so it only
            // takes the newer observation.
            for id in &retained {
                let Some(Probe::Kept(Some(seen))) = probes.get(id) else {
                    continue;
                };
                if !emitted.contains(id) {
                    let changed = prior_versions.get(id.as_str())
                        != Some(&seen.change_key.as_str())
                        || prior_flags.get(id.as_str()) != Some(&seen.flags);
                    if changed {
                        changes.push(Change::ObjectChange(ObjectChange {
                            id: super::foreign::encode_public_item_id(&folder, id),
                            kind: ObjectChangeKind::Updated,
                        }));
                        emitted.insert(id.clone());
                    }
                }
                versions.retain(|(other, _)| other != id);
                versions.push((id.clone(), seen.change_key.clone()));
                flags.retain(|(other, _)| other != id);
                flags.push((id.clone(), seen.flags));
            }
        }
        let baseline = capped_baseline(
            extend_live_ids(scan_set, &retained),
            versions,
            flags,
            pf.degraded,
        );
        // A complete scan admits any newly projected mail, even below the
        // watermark. Degraded mode has no prior set and cannot distinguish
        // old timestamped mail from new admissions, so it stays
        // additions-only while degraded. The scan that RECOVERS the baseline
        // emits every row it lists instead (idempotent `Added`, at most the
        // cap): the baseline it installs would otherwise silently absorb a
        // timestamped row the consumer never got, such as one moved in below
        // the watermark while the folder was degraded.
        let recovered = pf.degraded && !baseline.degraded;
        for added in scan_additions(
            &scan.items,
            &pf.live_ids,
            &emitted,
            !pf.degraded || pf.watermark.is_none() || recovered,
        ) {
            emitted.insert(added.clone());
            emit_item_added(&mut changes, &added, &folder);
        }
        // Every listed mail row with complete evidence that this cycle did
        // not already invalidate is handed to the consumer as an
        // `Observation`, and so is every kept probe's read-back. The baseline
        // comparison above is a value compare: a read toggle that moved and
        // moved back under an unchanged ChangeKey compares equal to it, while
        // a consumer that hydrated in between still shows the intermediate
        // state. Only the consumer knows what it applied, so the comparison
        // that closes that gap is its own. Untracked rows are included: a
        // degraded folder tracks nothing, and the consumer ignores ids it
        // does not hold. A row without a ChangeKey or with incomplete flags
        // gives nothing comparable and already withholds the certificate.
        for item in &scan.items {
            if emitted.contains(&item.item_id) {
                continue;
            }
            if let (Some(key), Some(flags)) = (item.change_key.as_deref(), observed_flags(item)) {
                changes.push(observation(&folder, &item.item_id, key, flags));
            }
        }
        for id in &retained {
            if let Some(Probe::Kept(Some(seen))) = probes.get(id)
                && !emitted.contains(id)
            {
                changes.push(observation(&folder, id, &seen.change_key, seen.flags));
            }
        }
        // A scan row at the watermark instant is re-listed by the next
        // poll's overlapping read. Only one the consumer already holds or
        // got this cycle joins the boundary: a degraded scan does not emit a
        // timestamped arrival, and the boundary would then suppress it in
        // the poll that is its only way in.
        let delivered: Vec<String> = boundary_ids_at(pf.watermark.as_deref(), &scan.items)
            .into_iter()
            .filter(|id| emitted.contains(id) || pf.live_ids.contains(id))
            .collect();
        boundary = extend_live_ids(boundary, &delivered);
        pf.live_ids = baseline.live_ids;
        pf.live_versions = baseline.live_versions;
        pf.live_flags = baseline.live_flags;
        pf.degraded = baseline.degraded;
        degrade_transition = baseline.degrade_transition;
        // A recovering cycle ran no probes, so the next poll scans at once:
        // a retained admission the scan did not list is judged there.
        pf.last_full_scan_at = if recovered { None } else { Some(now) };
    } else if !pf.degraded && !incremental_ids.is_empty() {
        // Persist every admission, including timestamped mail, so the next
        // full scan can distinguish it from a sub-watermark class transition.
        // Only a complete scan can recover a degraded baseline.
        let candidate = extend_live_ids(std::mem::take(&mut pf.live_ids), &incremental_ids);
        let mut versions = std::mem::take(&mut pf.live_versions);
        let mut flags = std::mem::take(&mut pf.live_flags);
        // Updating unreported items here would absorb their change before
        // the full scan has a chance to emit it.
        versions.retain(|(id, _)| !emitted.contains(id));
        flags.retain(|(id, _)| !emitted.contains(id));
        for item in poll
            .items
            .iter()
            .filter(|item| emitted.contains(&item.item_id))
        {
            if let Some(key) = &item.change_key {
                versions.push((item.item_id.clone(), key.clone()));
            }
            if let Some(seen) = observed_flags(item) {
                flags.push((item.item_id.clone(), seen));
            }
        }
        let baseline = capped_baseline(candidate, versions, flags, pf.degraded);
        pf.live_ids = baseline.live_ids;
        pf.live_versions = baseline.live_versions;
        pf.live_flags = baseline.live_flags;
        pf.degraded = baseline.degraded;
        degrade_transition = baseline.degrade_transition;
    }

    pf.boundary_ids = boundary;
    // Continuity ends where the baseline stops standing for the consumer:
    // a degraded baseline drops ids, and a tracked id with no recorded
    // ChangeKey can absorb an update unreported.
    if pf.continuous {
        let keyed: HashSet<&str> = pf.live_versions.iter().map(|(id, _)| id.as_str()).collect();
        pf.continuous = !pf.degraded && pf.live_ids.iter().all(|id| keyed.contains(id.as_str()));
    }
    let certified = scan.is_some()
        && unresolved_judged
        && keyed_scan
        && was_continuous
        && pf.continuous
        && probes
            .values()
            .all(|probe| !matches!(probe, Probe::Undecided | Probe::Kept(None)));

    // (d) Warn once per folder lifetime on newly-seen unhandled classes,
    // pooling the incremental poll's and the full scan's observations.
    let newly = newly_unhandled(&unhandled_seen, &pf.warned_classes);
    if let Some(warning) = unhandled_classes_warning(&pf.folder_id, &newly) {
        pf.warned_classes.extend(newly);
        warnings.push(warning);
    }
    if degrade_transition {
        warnings.push(Warning::support_only(
            WarningKind::StrategyDowngraded,
            format!(
                "public folder {} exceeds {} items; deletion reconcile \
                 disabled, syncing additions only",
                pf.folder_id, PUBLIC_FOLDER_LIVE_IDS_CAP,
            ),
        ));
    }

    PollOutcome::Apply {
        changes,
        warnings,
        cursor: Box::new(pf),
        certified,
    }
}

/// The folder-qualified ids a reduced poll emitted as `Destroyed`.
///
/// Read off the emitted changes rather than recomputed from the baseline
/// diff so the prune can never name an id the consumer was not told is
/// gone - the degraded and incomplete-scan paths deliberately emit no
/// `Destroyed`, and this follows them by construction.
fn destroyed_ids(changes: &[Change]) -> Vec<ObjectId> {
    changes
        .iter()
        .filter_map(|change| match change {
            Change::ObjectChange(object) if object.kind == ObjectChangeKind::Destroyed => {
                Some(object.id.clone())
            }
            _ => None,
        })
        .collect()
}

pub(crate) fn public_folder_changes_stream(
    account: GraphAccount,
    cursor: ChangeCursor,
    parsed: Result<super::scope::GraphScope, super::cursor::CursorError>,
) -> AccountStream<SyncEvent<Change>> {
    Box::pin(async_stream::stream! {
        // Terminated is the sole terminal event on failure. A following Done
        // would falsely tell the consumer that this poll completed.
        let scope = cursor.scope.clone();
        let payload = match decode_cursor(&cursor) {
            Ok(payload) => payload,
            Err(error) => {
                let ctx = CursorErrorContext::new(AccountOperation::SyncChanges, scope.clone());
                yield SyncEvent::Terminated(cursor_error_to_account_error(error, ctx));
                return;
            }
        };
        // Guard that the cursor's scope names the folder the payload polls,
        // mirroring the delta `changes_stream` (changes.rs). Without it a
        // mismatched cursor would poll the payload's folder while
        // checkpointing under the request's scope. The tagged public scope
        // must name the same folder as the persisted poll route.
        if !parsed.is_ok_and(|parsed| parsed.matches_payload(&payload)) {
            let ctx = CursorErrorContext::new(AccountOperation::SyncChanges, scope.clone());
            yield SyncEvent::Terminated(cursor_error_to_account_error(
                super::cursor::CursorError::ScopeMismatch, ctx));
            return;
        }
        let GraphCursorPayload::PublicFolder(pf) = payload else {
            // changes_stream routes only `PublicFolder` payloads here.
            let ctx = CursorErrorContext::new(AccountOperation::SyncChanges, scope.clone());
            yield SyncEvent::Terminated(cursor_error_to_account_error(
                super::cursor::CursorError::SchemaIncompatible, ctx));
            return;
        };

        // A resumed poll already owns durable routing in its cursor. Do not
        // gate it on the discovery map: an Outlook user expects a saved public
        // folder to keep syncing while hierarchy discovery is unavailable.
        // Live EWS errors remain authoritative for a vanished folder.
        let owner = PrincipalId(pf.routing.anchor_mailbox.clone());
        let folder = FolderId(pf.folder_id.clone());

        let (account, tally) = account.metered();

        let ews = match ews_client(&account) {
            Ok(ews) => ews,
            Err(error) => {
                let ctx = GraphErrorContext::ews(AccountOperation::SyncChanges)
                    .with_scope(ErrorScope::Cursor(scope.clone()));
                yield SyncEvent::Terminated(ews_shared_scope_error(error, &scope, None, ctx));
                return;
            }
        };

        // 1. Incremental timestamp poll: items at/after the watermark. An
        // incomplete walk drives no state - terminate and re-poll next cycle
        // (condition e). The async stream only fetches;
        // `reduce_public_folder_poll` owns the state machine.
        let read = match pf.watermark.as_deref() {
            Some(watermark) => LiveRead::Since(watermark),
            None => LiveRead::Whole,
        };
        // Sampled before the first request: everything a certified cycle
        // observed was already true at this instant (`LiveFrontier`).
        let frontier = bifrost_types::LiveFrontier::new(tokio::time::Instant::now());
        let poll = match fetch_live_items(&ews, &pf.folder_id, read, &pf.routing).await {
            Ok(walk) => walk,
            Err(error) => {
                let ctx = GraphErrorContext::ews(AccountOperation::SyncChanges)
                    .with_scope(ErrorScope::Cursor(scope.clone()));
                yield SyncEvent::Terminated(ews_shared_scope_error(
                    error, &scope, Some(&owner), ctx));
                return;
            }
        };

        // Retain the polled items' classes for hydration (see the inventory
        // pass); the poll is the only place a NEW item's class is seen.
        account.public_folders.record_public_item_classes(&folder, &poll.items).await;

        // 2. Throttled deletion reconcile: fetch the full scan only when it
        // is due AND the incremental poll completed (a stalled poll retries
        // before spending a full scan). The scan is the same keyset walk a
        // repair reads, at any folder size.
        let now = now_unix_secs();
        let scan = if poll.complete && scan_due(&pf, now) {
            match fetch_live_items(&ews, &pf.folder_id, LiveRead::Whole, &pf.routing).await {
                Ok(walk) => Some(walk),
                Err(error) => {
                    let ctx = GraphErrorContext::ews(AccountOperation::SyncChanges)
                        .with_scope(ErrorScope::Cursor(scope.clone()));
                    yield SyncEvent::Terminated(ews_shared_scope_error(
                        error, &scope, Some(&owner), ctx));
                    return;
                }
            }
        } else {
            None
        };
        if let Some(scan) = &scan {
            account.public_folders.record_public_item_classes(&folder, &scan.items).await;
            // An incomplete scan applies nothing and stays due (the reducer
            // drops it). The crate's limit recurs, so the operator is told
            // reconcile is stuck.
            if !scan.complete {
                yield SyncEvent::Warning(Warning::support_only(
                    WarningKind::OperatorAttentionNeeded,
                    ItemWalk::incomplete_error(&folder.0).to_string(),
                ));
            }
        }

        // 3. Judge every tracked id the scan did not settle before anything
        // is destroyed (`scan_candidates`). This rests on public folders
        // granting read per folder, never per item: in a cycle whose FindItem
        // on this folder just succeeded under the same routing, a correlated
        // ErrorItemNotFound means the item is gone, not hidden. Any failure
        // that is not about the one item - transport, throttling, access,
        // every other EWS code - terminates the poll through the usual
        // mapping and nothing from this cycle applies; only a reply that
        // settles nothing about the item (malformed or uncorrelated) leaves
        // it tracked for the next scan. Every candidate is probed every scan:
        // a mass purge costs one point read per removed item, once, and a
        // live unlisted item two (`probe_item`).
        let mut probes = std::collections::HashMap::new();
        if let Some(scan) = &scan {
            let headers = pf.routing.headers();
            let mut kept_items = Vec::new();
            for id in scan_candidates(&pf, &poll, scan) {
                let verdict = match probe_item(&ews, &id, &pf.folder_id, &headers).await {
                    Ok((verdict, kept)) => {
                        kept_items.extend(kept);
                        verdict
                    }
                    Err(error) => {
                        let ctx = GraphErrorContext::ews(AccountOperation::SyncChanges)
                            .with_scope(ErrorScope::Cursor(scope.clone()));
                        yield SyncEvent::Terminated(ews_shared_scope_error(
                            error, &scope, Some(&owner), ctx));
                        return;
                    }
                };
                probes.insert(id, verdict);
            }
            // The probe is the newest class observation of a kept item, so
            // a hydration it prompts picks the GetItem shape from it.
            account.public_folders.record_public_item_classes(&folder, &kept_items).await;
        }

        match reduce_public_folder_poll(*pf, &poll, scan.as_ref(), &probes, now) {
            PollOutcome::Retry => {
                // An incomplete walk: no batch, no checkpoint. Retry next
                // cycle (the folder id is stable across the moved cursor).
                let ctx = GraphErrorContext::ews(AccountOperation::SyncChanges)
                    .with_scope(ErrorScope::Cursor(scope.clone()));
                // Only the incremental walk can fall short here, and an
                // incomplete keyset walk is the crate's limit.
                yield SyncEvent::Terminated(ews_shared_scope_error(
                    ItemWalk::incomplete_error(&folder.0), &scope, Some(&owner), ctx));
                return;
            }
            PollOutcome::Apply { changes, warnings, cursor: advanced_pf, certified } => {
                // The destroy site is also the class cache's only eviction
                // point: an id this poll just declared gone will never be
                // hydrated again, and the cap is an admission bound, so a
                // retained dead entry permanently denies a live one its
                // slot. Prune before the batch goes out.
                account.public_folders.forget_public_item_classes(&destroyed_ids(&changes)).await;
                for warning in warnings {
                    yield SyncEvent::Warning(warning);
                }
                // Checkpoint the advanced cursor. A no-change poll re-emits
                // the same cursor; the engine's adaptive cadence backs off.
                let advanced = match encode_cursor(
                    scope.clone(), GraphCursorPayload::public_folder(*advanced_pf),
                ) {
                    Ok(cursor) => cursor,
                    Err(error) => {
                        let ctx = CursorErrorContext::new(AccountOperation::SyncChanges, scope.clone());
                        yield SyncEvent::Terminated(cursor_error_to_account_error(error, ctx));
                        return;
                    }
                };
                let checkpoint = Checkpoint::Change(advanced.clone());
                yield batch(changes, PageBoundary::Final, Some(advanced), tally.take());
                yield if certified {
                    SyncEvent::CaughtUp { checkpoint: Some(checkpoint), frontier }
                } else {
                    SyncEvent::Done(Some(checkpoint))
                };
            }
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::super::cursor::GraphCursorKind;
    use super::*;

    fn rebaseline_fixture(
        responses: impl IntoIterator<Item = bifrost_net::test_support::Canned>,
    ) -> (
        GraphAccount,
        ChangeCursor,
        std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>,
    ) {
        let (account, script) = scripted_ews_account(responses);
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(cursor(None, None, &[])),
        )
        .unwrap();
        (account, installed, script)
    }

    fn find_item_response(root: &str) -> bifrost_net::test_support::Canned {
        ews_response(format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"
                    xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"
                    xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types">
                    <s:Body><m:FindItemResponse><m:ResponseMessages>
                    <m:FindItemResponseMessage ResponseClass="Success">
                    <m:ResponseCode>NoError</m:ResponseCode>{root}
                    </m:FindItemResponseMessage></m:ResponseMessages></m:FindItemResponse></s:Body>
                    </s:Envelope>"#,
        ))
    }

    #[tokio::test]
    async fn graph_rebaseline_ews_removes_mail_added_before_repair_and_deleted_after() {
        use bifrost_types::{Account, InventoryEvent, PageCheckpoint, PartitionEnd};
        use futures::StreamExt;

        let empty = r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#;
        let (account, installed, script) = rebaseline_fixture([
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>
                <t:Message><t:ItemId Id="added" ChangeKey="ck"/><t:ItemClass>IPM.Note</t:ItemClass>
                <t:DateTimeReceived>2026-01-01T00:00:00Z</t:DateTimeReceived></t:Message>
                </t:Items></m:RootFolder>"#,
            ),
            // The repair's untimestamped complement.
            find_item_response(empty),
            // The live poll, then the scan's two keyset segments.
            find_item_response(empty),
            find_item_response(empty),
            find_item_response(empty),
            // The scan no longer lists it, so the probe reads it on its own.
            not_found_get_item(),
        ]);

        let repair: Vec<_> = account.rebaseline_stream(&installed).collect().await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = repair.as_slice() else {
            panic!("expected one repair page and completion: {repair:?}");
        };
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, emitted_id("added"));
        assert_eq!(page.checkpoint, PageCheckpoint::None);
        assert!(done.coverage.is_complete());
        assert_eq!(done.end, PartitionEnd::Exhausted);
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("repair must supply a live cursor");
        };
        assert_eq!(
            account.rebaseline_domain(rebased).unwrap(),
            account.rebaseline_domain(&installed).unwrap(),
        );

        // The repaired continuation's first poll scans the folder by keyset
        // and every probe decides, so it certifies its frontier: the
        // continuation certificate the account demand's children proof needs.
        let changes: Vec<_> = account.changes_stream(rebased.clone()).collect().await;
        let [
            SyncEvent::Batch(batch),
            SyncEvent::CaughtUp {
                checkpoint: Some(_),
                ..
            },
        ] = changes.as_slice()
        else {
            panic!("expected a certified live poll: {changes:?}");
        };
        assert_eq!(destroyed_ids(&batch.items), vec![emitted_id("added")]);
        assert_eq!(script.requests().len(), 6);
    }

    #[tokio::test]
    async fn graph_rebaseline_ews_mixed_classes_complete_the_mail_repair() {
        use bifrost_types::{Account, InventoryEvent, PartitionEnd};
        use futures::StreamExt;

        let (account, installed, _) = rebaseline_fixture([
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                rows(&["mail"]),
            )),
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>
                <t:Contact><t:ItemId Id="contact"/><t:ItemClass>IPM.Contact</t:ItemClass>
                <t:DateTimeCreated>2026-01-01T00:00:00Z</t:DateTimeCreated></t:Contact>
                </t:Items></m:RootFolder>"#,
            ),
        ]);

        let events: Vec<_> = account.rebaseline_stream(&installed).collect().await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = events.as_slice() else {
            panic!("the engine requires a warning-free repair: {events:?}");
        };
        assert!(page.coverage.is_complete());
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, emitted_id("mail"));
        assert!(done.coverage.is_complete());
        assert_eq!(done.end, PartitionEnd::Exhausted);
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("repair must supply a live cursor");
        };
        let GraphCursorPayload::PublicFolder(pf) = decode_cursor(rebased).unwrap() else {
            panic!("public-folder cursor");
        };
        assert_eq!(pf.live_ids, ["mail"]);
        assert_eq!(pf.warned_classes, ["IPM.Contact"]);
    }

    fn not_found_get_item() -> bifrost_net::test_support::Canned {
        ews_response(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorItemNotFound</m:ResponseCode></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#.to_string(),
        )
    }

    const SAME_PARENT: &str = r#"<t:ParentFolderId Id="AAMkPF="/>"#;
    const OTHER_PARENT: &str = r#"<t:ParentFolderId Id="other"></t:ParentFolderId>"#;

    fn present_get_item(id: &str, class: &str, parent: &str) -> bifrost_net::test_support::Canned {
        ews_response(format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages" xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:Items><t:Message><t:ItemId Id="{id}" ChangeKey="ck-{id}"/>{parent}<t:ItemClass>{class}</t:ItemClass></t:Message></m:Items></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#
        ))
    }

    /// The probe's flag read-back of a mail item: key, read bit, no flag or
    /// categories (both read as empty).
    fn flags_get_item(
        id: &str,
        key: &str,
        is_read: bool,
        parent: &str,
    ) -> bifrost_net::test_support::Canned {
        ews_response(format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages" xmlns:t="http://schemas.microsoft.com/exchange/services/2006/types"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:Items><t:Message><t:ItemId Id="{id}" ChangeKey="{key}"/>{parent}<t:ItemClass>IPM.Note</t:ItemClass><t:IsRead>{is_read}</t:IsRead></t:Message></m:Items></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#
        ))
    }

    fn get_item_error(code: &str) -> bifrost_net::test_support::Canned {
        ews_response(format!(
            r#"<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" xmlns:m="http://schemas.microsoft.com/exchange/services/2006/messages"><s:Body><m:GetItemResponse><m:ResponseMessages><m:GetItemResponseMessage ResponseClass="Error"><m:ResponseCode>{code}</m:ResponseCode></m:GetItemResponseMessage></m:ResponseMessages></m:GetItemResponse></s:Body></s:Envelope>"#
        ))
    }

    /// A continuous cursor tracking K at an old key, unread, whose next scan
    /// is a keyset walk that lists nothing: K is a probe candidate.
    fn kept_fixture(
        probe: [bifrost_net::test_support::Canned; 2],
    ) -> (
        GraphAccount,
        std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>,
        ChangeCursor,
    ) {
        let empty = r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#;
        let [presence, flags] = probe;
        let (account, script) = scripted_ews_account([
            find_item_response(empty),
            find_item_response(empty),
            find_item_response(empty),
            presence,
            flags,
        ]);
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["K"]);
        pf.live_versions = vec![("K".to_string(), "ck-old".to_string())];
        pf.live_flags = vec![("K".to_string(), item_flags_hash(&item("K", None, false)))];
        pf.continuous = true;
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(pf),
        )
        .unwrap();
        (account, script, installed)
    }

    /// An item the scan did not list but that is still mail was kept on
    /// presence alone, and the cycle certified with the consumer holding the
    /// version from before the frontier. The flag read-back now supplies the
    /// update evidence a listed row would: a moved key reaches the consumer
    /// as `Updated`, and with the comparison made the frontier certifies.
    #[tokio::test]
    async fn a_kept_item_whose_key_moved_is_updated_before_the_frontier_certifies() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, script, installed) = kept_fixture([
            present_get_item("K", "IPM.Note", SAME_PARENT),
            flags_get_item("K", "ck-new", false, SAME_PARENT),
        ]);
        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [
            SyncEvent::Batch(batch),
            SyncEvent::CaughtUp {
                checkpoint: Some(_),
                ..
            },
        ] = events.as_slice()
        else {
            panic!("expected an updated, certified poll: {events:?}");
        };
        assert_eq!(script.requests().len(), 5);
        assert!(request_body(&script, 4).contains("message:IsRead"));
        let [object] = batch.items.as_slice() else {
            panic!("exactly the update: {:?}", batch.items);
        };
        let Change::ObjectChange(change) = object else {
            panic!("an object change: {object:?}");
        };
        assert_eq!(change.id, emitted_id("K"));
        assert_eq!(change.kind, ObjectChangeKind::Updated);
    }

    #[tokio::test]
    async fn public_folder_probe_retracts_an_item_that_moved_with_its_id() {
        use bifrost_types::Account;
        use futures::StreamExt;

        for (presence_parent, flags_parent, requests) in [
            (OTHER_PARENT, SAME_PARENT, 4),
            (SAME_PARENT, OTHER_PARENT, 5),
        ] {
            let (account, script, installed) = kept_fixture([
                present_get_item("K", "IPM.Note", presence_parent),
                flags_get_item("K", "ck-new", false, flags_parent),
            ]);
            let events: Vec<_> = account.changes_stream(installed).collect().await;
            let [SyncEvent::Batch(batch), SyncEvent::CaughtUp { .. }] = events.as_slice() else {
                panic!("expected a certified departure: {events:?}");
            };
            assert_eq!(destroyed_ids(&batch.items), [emitted_id("K")]);
            assert_eq!(script.requests().len(), requests);
            for index in 3..requests {
                assert!(request_body(&script, index).contains("item:ParentFolderId"));
            }
        }
    }

    #[tokio::test]
    async fn public_folder_probe_cannot_certify_mail_without_parent_evidence() {
        use bifrost_types::Account;
        use futures::StreamExt;

        for (presence_parent, flags_parent, requests) in
            [("", SAME_PARENT, 4), (SAME_PARENT, "", 5)]
        {
            let (account, script, installed) = kept_fixture([
                present_get_item("K", "IPM.Note", presence_parent),
                flags_get_item("K", "ck-new", false, flags_parent),
            ]);
            let events: Vec<_> = account.changes_stream(installed).collect().await;
            let [SyncEvent::Batch(batch), SyncEvent::Done(Some(_))] = events.as_slice() else {
                panic!("expected an uncertified poll: {events:?}");
            };
            assert!(batch.items.is_empty());
            assert_eq!(script.requests().len(), requests);
        }
    }

    /// The read-back of an item that changed class after the presence read is
    /// refused over `message:IsRead`. That settles nothing: no destroy, no
    /// termination, and no certificate.
    #[tokio::test]
    async fn a_refused_flag_read_back_leaves_the_probe_undecided() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, _script, installed) = kept_fixture([
            present_get_item("K", "IPM.Note", SAME_PARENT),
            get_item_error("ErrorInvalidPropertyRequest"),
        ]);
        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(Some(_))] = events.as_slice() else {
            panic!("expected an uncertified poll: {events:?}");
        };
        assert!(batch.items.is_empty(), "{:?}", batch.items);
    }

    fn rows(ids: &[&str]) -> String {
        ids.iter()
            .map(|id| {
                format!(
                    r#"<t:Message><t:ItemId Id="{id}" ChangeKey="ck-{id}"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeReceived>2026-01-01T00:00:00Z</t:DateTimeReceived></t:Message>"#
                )
            })
            .collect()
    }

    /// A listing that misses a live row: the baseline is A..E, the scan never
    /// lists C (a row the walk could not see, such as one that left the mail
    /// projection and came back while the walk passed it), while E really
    /// was deleted. Absence alone used to
    /// destroy both. Now each unlisted id is read on its own: C answers as
    /// live mail and stays, E answers not-found and is destroyed.
    #[tokio::test]
    async fn a_torn_scan_destroys_only_what_the_probe_proves_gone() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, script) = scripted_ews_account([
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#,
            ),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="4" IncludesLastItemInRange="false" IndexedPagingOffset="2"><t:Items>{}</t:Items></m:RootFolder>"#,
                rows(&["A", "B"]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                rows(&["D"]),
            )),
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#,
            ),
            present_get_item("C", "IPM.Note", SAME_PARENT),
            // The flag read-back answers without a read bit: C stays with the
            // observation it had.
            present_get_item("C", "IPM.Note", SAME_PARENT),
            not_found_get_item(),
        ]);
        let mut pf = cursor(
            Some("2026-01-01T00:00:00Z"),
            None,
            &["A", "B", "C", "D", "E"],
        );
        pf.live_versions = vec![("C".to_string(), "ck-C".to_string())];
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(pf),
        )
        .unwrap();

        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(Some(_))] = events.as_slice() else {
            panic!("expected a complete live poll: {events:?}");
        };
        assert_eq!(destroyed_ids(&batch.items), vec![emitted_id("E")]);
        assert_eq!(script.requests().len(), 7);
        let Some(Checkpoint::Change(advanced)) = batch.checkpoint.as_ref() else {
            panic!("an applied poll checkpoints");
        };
        let GraphCursorPayload::PublicFolder(next) = decode_cursor(advanced).unwrap() else {
            panic!("public-folder cursor");
        };
        let mut live = next.live_ids.clone();
        live.sort();
        assert_eq!(live, ["A", "B", "C", "D"]);
        // The kept id keeps the observation it had, so no update is lost.
        assert!(
            next.live_versions
                .contains(&("C".to_string(), "ck-C".to_string()))
        );
    }

    fn request_body(script: &bifrost_net::test_support::ScriptedDispatch, index: usize) -> String {
        String::from_utf8(script.requests()[index].body.clone().unwrap().to_vec()).unwrap()
    }

    fn received_rows(rows: &[(&str, &str)]) -> String {
        rows.iter()
            .map(|(id, at)| {
                format!(
                    r#"<t:Message><t:ItemId Id="{id}" ChangeKey="ck-{id}"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeReceived>{at}</t:DateTimeReceived></t:Message>"#
                )
            })
            .collect()
    }

    /// The incremental poll pages by keyset: every page is a fresh ascending
    /// query from offset zero, bounded one second before the last row read.
    /// An offset walk is what let a deletion between pages shift a live row
    /// past the cursor while the watermark advanced over it, which a
    /// degraded folder never recovered. The overlap row is emitted once.
    #[tokio::test]
    async fn the_incremental_poll_pages_by_keyset_from_offset_zero() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, script) = scripted_ews_account([
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="3" IncludesLastItemInRange="false" IndexedPagingOffset="2"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[("x", "2026-01-01T10:00:00Z"), ("y", "2026-01-01T10:00:05Z")]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[("y", "2026-01-01T10:00:05Z"), ("z", "2026-01-01T10:00:09Z")]),
            )),
        ]);
        let mut pf = cursor(Some("2026-01-01T09:00:00Z"), Some(u64::MAX), &[]);
        pf.degraded = true;
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(pf),
        )
        .unwrap();
        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(Some(_))] = events.as_slice() else {
            panic!("expected a complete live poll: {events:?}");
        };
        for id in ["x", "y", "z"] {
            assert_eq!(count_object_change(&batch.items, id, false), 1, "{id}");
        }
        let first = request_body(&script, 0);
        assert!(first.contains(r#"Value="2026-01-01T08:59:59Z""#), "{first}");
        assert!(first.contains(r#"Offset="0""#));
        assert!(first.contains(r#"Order="Ascending""#));
        let second = request_body(&script, 1);
        assert!(
            second.contains(r#"Value="2026-01-01T10:00:04Z""#),
            "{second}"
        );
        assert!(second.contains(r#"Offset="0""#), "{second}");
        assert_eq!(script.requests().len(), 2);
    }

    /// Received rows carrying article numbers, as a dense window's numbered
    /// pages list them.
    fn numbered_rows(rows: &[(&str, &str, i64)]) -> String {
        rows.iter()
            .map(|(id, at, number)| {
                format!(
                    r#"<t:Message><t:ItemId Id="{id}" ChangeKey="ck-{id}"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeReceived>{at}</t:DateTimeReceived><t:ExtendedProperty><t:ExtendedFieldURI PropertyTag="0xe23" PropertyType="Integer"/><t:Value>{number}</t:Value></t:ExtendedProperty></t:Message>"#
                )
            })
            .collect()
    }

    /// The installed cursor of a degraded folder polled from 10:00:00.
    fn dense_poll_cursor() -> ChangeCursor {
        let mut pf = cursor(Some("2026-01-01T10:00:00Z"), Some(u64::MAX), &[]);
        pf.degraded = true;
        encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(pf),
        )
        .unwrap()
    }

    /// A page packed inside one step-back (a bulk import stamping rows in
    /// one second) cannot move the time bound. The walk does not page on by
    /// the server's offset, which a balanced insert and delete between
    /// requests would tear: it reads the window up to one step past the page
    /// by article number, inclusive of the last number so a tie at the cut is
    /// re-read, then the window's unnumbered rows, then resumes at the
    /// window's end on the exact restriction that closed the window. Every
    /// row is emitted once.
    #[tokio::test]
    async fn a_dense_window_is_walked_on_the_article_number() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, script) = scripted_ews_account([
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="5000" IncludesLastItemInRange="false" IndexedPagingOffset="2"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[("a", "2026-01-01T10:00:00Z"), ("b", "2026-01-01T10:00:00Z")]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="3" IncludesLastItemInRange="false" IndexedPagingOffset="2"><t:Items>{}</t:Items></m:RootFolder>"#,
                numbered_rows(&[
                    ("a", "2026-01-01T10:00:00Z", 7),
                    ("b", "2026-01-01T10:00:00Z", 9)
                ]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                numbered_rows(&[
                    ("b", "2026-01-01T10:00:00Z", 9),
                    ("c", "2026-01-01T10:00:00Z", 12)
                ]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[("u", "2026-01-01T10:00:00Z")]),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[("d", "2026-01-01T10:00:05Z")]),
            )),
        ]);
        let events: Vec<_> = account.changes_stream(dense_poll_cursor()).collect().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(Some(_))] = events.as_slice() else {
            panic!("expected a complete live poll: {events:?}");
        };
        for id in ["a", "b", "c", "u", "d"] {
            assert_eq!(count_object_change(&batch.items, id, false), 1, "{id}");
        }
        assert_eq!(script.requests().len(), 5);
        let lower = r#"<t:Constant Value="2026-01-01T09:59:59Z"/>"#;
        let end = r#"<t:Constant Value="2026-01-01T10:00:01Z"/>"#;
        let first = request_body(&script, 1);
        assert!(first.contains(lower), "{first}");
        assert!(first.contains(end), "{first}");
        assert!(first.contains("PropertyTag=\"0x0E23\""), "{first}");
        assert!(first.contains(r#"Offset="0""#), "{first}");
        let second = request_body(&script, 2);
        assert!(second.contains(r#"<t:Constant Value="9"/>"#), "{second}");
        assert!(second.contains(r#"Offset="0""#), "{second}");
        let unnumbered = request_body(&script, 3);
        assert!(
            unnumbered.contains("<t:Not><t:Exists><t:ExtendedFieldURI"),
            "{unnumbered}"
        );
        let resumed = request_body(&script, 4);
        assert!(resumed.contains(end), "{resumed}");
        assert!(!resumed.contains("0x0E23"), "{resumed}");
        assert!(
            !resumed.contains("<t:Not><t:IsGreaterThanOrEqualTo>"),
            "{resumed}"
        );
    }

    /// Where the article number cannot page a dense window - a numbered page
    /// listing a row with no number, a page whose last number does not pass
    /// the previous one, an unnumbered remainder past one response - the
    /// poll ends as the crate's limit, never as a transient to loop on, and
    /// nothing applies.
    #[tokio::test]
    async fn a_dense_window_the_article_number_cannot_page_is_the_crates_limit() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let dense = || {
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="5000" IncludesLastItemInRange="false"><t:Items>{}</t:Items></m:RootFolder>"#,
                received_rows(&[
                    ("a", "2026-01-01T09:59:59.5Z"),
                    ("b", "2026-01-01T09:59:59.9Z")
                ]),
            ))
        };
        let numbered = |rows: &[(&str, &str, i64)], last: bool| {
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="{}" IncludesLastItemInRange="{last}"><t:Items>{}</t:Items></m:RootFolder>"#,
                rows.len(),
                numbered_rows(rows),
            ))
        };
        let cases = [
            (
                "a numbered page lists a row with no number",
                vec![
                    dense(),
                    find_item_response(&format!(
                        r#"<m:RootFolder TotalItemsInView="9" IncludesLastItemInRange="false"><t:Items>{}{}</t:Items></m:RootFolder>"#,
                        numbered_rows(&[("a", "2026-01-01T09:59:59.5Z", 4)]),
                        received_rows(&[("b", "2026-01-01T09:59:59.9Z")]),
                    )),
                ],
            ),
            (
                "the last number does not pass the previous one",
                vec![
                    dense(),
                    numbered(&[("a", "2026-01-01T09:59:59.5Z", 4)], false),
                    numbered(&[("a", "2026-01-01T09:59:59.5Z", 4)], false),
                ],
            ),
            (
                "the numbers go backwards",
                vec![
                    dense(),
                    numbered(
                        &[
                            ("a", "2026-01-01T09:59:59.5Z", 5),
                            ("b", "2026-01-01T09:59:59.9Z", 4),
                        ],
                        true,
                    ),
                ],
            ),
            (
                "the unnumbered remainder is past one response",
                vec![
                    dense(),
                    numbered(&[("a", "2026-01-01T09:59:59.5Z", 4)], true),
                    find_item_response(&format!(
                        r#"<m:RootFolder TotalItemsInView="2000" IncludesLastItemInRange="false"><t:Items>{}</t:Items></m:RootFolder>"#,
                        received_rows(&[("b", "2026-01-01T09:59:59.9Z")]),
                    )),
                ],
            ),
        ];
        for (case, responses) in cases {
            let expected = responses.len();
            let (account, script) = scripted_ews_account(responses);
            let events: Vec<_> = account.changes_stream(dense_poll_cursor()).collect().await;
            let [SyncEvent::Terminated(error)] = events.as_slice() else {
                panic!("{case}: a stalled walk applies nothing: {events:?}");
            };
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Internal(
                    bifrost_types::InternalErrorKind::LimitExceeded
                ),
                "{case}: {error:?}"
            );
            assert_eq!(script.requests().len(), expected, "{case}");
        }
    }

    #[test]
    fn keyset_step_needs_the_bound_to_move() {
        let at = |raw: &str| raw.parse::<jiff::Timestamp>().unwrap();
        assert_eq!(keyset_step(true, None, None), KeysetStep::Complete);
        assert_eq!(
            keyset_step(false, Some("2026-01-01T10:00:05Z"), None),
            KeysetStep::Continue(at("2026-01-01T10:00:04Z"))
        );
        assert_eq!(
            keyset_step(
                false,
                Some("2026-01-01T10:00:05Z"),
                Some(at("2026-01-01T10:00:03Z"))
            ),
            KeysetStep::Continue(at("2026-01-01T10:00:04Z"))
        );
        // The bound would not pass the current one.
        assert_eq!(
            keyset_step(
                false,
                Some("2026-01-01T10:00:05Z"),
                Some(at("2026-01-01T10:00:04Z"))
            ),
            KeysetStep::Stalled
        );
        // No usable boundary row: no progress is proven, even unbounded.
        assert_eq!(keyset_step(false, None, None), KeysetStep::Stalled);
        assert_eq!(keyset_step(false, Some("junk"), None), KeysetStep::Stalled);
    }

    /// Admission is judged against the persisted watermark, not the
    /// stepped-back read: overlap rows below it are the scan's, a row at it
    /// is admitted only off the prior boundary, and a row with no parseable
    /// received time is left to the scan too.
    #[test]
    fn incremental_admission_ignores_the_overlap_below_the_watermark() {
        let rows = vec![
            item("below", Some("2026-01-01T09:59:59.5Z"), false),
            item("on-boundary", Some("2026-01-01T10:00:00.000Z"), false),
            item("at", Some("2026-01-01T10:00:00Z"), false),
            item("after", Some("2026-01-01T10:00:01Z"), false),
            item("junk", Some("yesterday"), false),
        ];
        assert_eq!(
            incremental_added_ids(
                &rows,
                Some("2026-01-01T10:00:00Z"),
                &["on-boundary".to_string()],
                &[]
            ),
            ["at", "after"]
        );
    }

    /// While the watermark stands still the boundary keeps the ids it had,
    /// and the next poll's overlap re-lists none of them as new.
    #[test]
    fn a_standing_watermark_keeps_its_boundary() {
        let mut pf = cursor(Some("2026-01-01T10:00:00Z"), Some(1_000_000), &["p"]);
        pf.boundary_ids = vec!["p".to_string()];
        let poll = walk(
            vec![item("q", Some("2026-01-01T10:00:00Z"), false)],
            &[],
            true,
        );
        let (changes, _, next) = unbox_apply(reduce_public_folder_poll(pf, &poll, None, 1_000_001));
        assert_eq!(count_object_change(&changes, "q", false), 1);
        assert_eq!(next.boundary_ids, ["p", "q"]);
        let again = walk(
            vec![
                item("p", Some("2026-01-01T10:00:00Z"), false),
                item("q", Some("2026-01-01T10:00:00Z"), false),
            ],
            &[],
            true,
        );
        let (changes, _, _) = unbox_apply(reduce_public_folder_poll(next, &again, None, 1_000_002));
        assert!(changes.is_empty(), "{changes:?}");
    }

    /// A degraded scan that lists an arrival at the watermark does not emit
    /// it, so it must not mark it delivered either: the next poll is its
    /// only way in.
    #[test]
    fn a_degraded_scan_does_not_put_an_unsent_arrival_on_the_boundary() {
        let mut pf = cursor(Some("2026-01-01T10:00:00Z"), Some(1_000_000), &[]);
        pf.degraded = true;
        let at = "2026-01-01T10:00:00Z";
        let filler: Vec<EwsItem> = (0..=PUBLIC_FOLDER_LIVE_IDS_CAP)
            .map(|n| item(&format!("f{n}"), Some("2025-01-01T00:00:00Z"), false))
            .collect();
        let mut rows = filler;
        rows.push(item("late", Some(at), false));
        let scan = walk(rows, &[], true);
        let empty = walk(Vec::new(), &[], true);
        let (changes, _, next) = unbox_apply(reduce_public_folder_poll(
            pf,
            &empty,
            Some(&scan),
            9_000_000,
        ));
        assert!(next.degraded);
        assert_eq!(count_object_change(&changes, "late", false), 0);
        assert!(!next.boundary_ids.iter().any(|id| id == "late"));
        let poll = walk(vec![item("late", Some(at), false)], &[], true);
        let (changes, _, _) = unbox_apply(reduce_public_folder_poll(next, &poll, None, 9_000_001));
        assert_eq!(count_object_change(&changes, "late", false), 1);
    }

    /// A timestamped read whose row carries a time that does not parse
    /// proves nothing about that row, so it cannot let the watermark pass it.
    #[tokio::test]
    async fn an_unparseable_received_time_stops_the_keyset_walk() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let (account, _) = scripted_ews_account([find_item_response(&format!(
            r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
            received_rows(&[("odd", "soon"), ("ok", "2026-01-01T10:00:05Z")]),
        ))]);
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(cursor(
                Some("2026-01-01T10:00:00Z"),
                Some(u64::MAX),
                &[],
            )),
        )
        .unwrap();
        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [SyncEvent::Terminated(error)] = events.as_slice() else {
            panic!("nothing applies past an unreadable row: {events:?}");
        };
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::LimitExceeded
            )
        );
    }

    /// The scan that takes a degraded folder back under the cap emits every
    /// row it lists, timestamped ones below the watermark included: the
    /// baseline it installs would otherwise absorb a row the consumer never
    /// got. A poll admission the scan did not list stays tracked with the
    /// poll's observation, and the next poll scans at once to judge it.
    #[test]
    fn a_recovering_scan_emits_its_rows_and_keeps_the_polls_admissions() {
        let mut pf = cursor(Some("2026-01-01T10:00:00Z"), Some(1_000_000), &[]);
        pf.degraded = true;
        let poll = walk(
            vec![item("fresh", Some("2026-01-02T00:00:00Z"), true)],
            &[],
            true,
        );
        let scan = walk(
            vec![item("old", Some("2025-06-01T00:00:00Z"), false)],
            &[],
            true,
        );
        let (changes, _, next) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 9_000_000));
        assert_eq!(count_object_change(&changes, "old", false), 1);
        assert_eq!(count_object_change(&changes, "fresh", false), 1);
        assert!(!next.degraded);
        let mut live = next.live_ids.clone();
        live.sort();
        assert_eq!(live, ["fresh", "old"]);
        assert!(
            next.live_versions
                .contains(&("fresh".to_string(), "ck-fresh".to_string()))
        );
        assert_eq!(next.last_full_scan_at, None);
    }

    /// Timestamped mail rows `prefix{n}` for `range`, two seconds apart from
    /// a fixed origin, so a page's last row moves the keyset bound.
    fn spread_rows(prefix: &str, range: std::ops::Range<i64>) -> String {
        let origin: jiff::Timestamp = "2025-01-01T00:00:00Z".parse().unwrap();
        range
            .map(|n| {
                let at = origin
                    .checked_add(jiff::SignedDuration::from_secs(n * 2))
                    .unwrap();
                format!(
                    r#"<t:Message><t:ItemId Id="{prefix}{n}" ChangeKey="ck-{prefix}{n}"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeReceived>{at}</t:DateTimeReceived><t:DateTimeCreated>{at}</t:DateTimeCreated></t:Message>"#
                )
            })
            .collect()
    }

    /// Untimestamped mail rows `prefix{n}`, created two seconds apart.
    fn created_rows(prefix: &str, range: std::ops::Range<i64>) -> String {
        let origin: jiff::Timestamp = "2024-01-01T00:00:00Z".parse().unwrap();
        range
            .map(|n| {
                let at = origin
                    .checked_add(jiff::SignedDuration::from_secs(n * 2))
                    .unwrap();
                format!(
                    r#"<t:Message><t:ItemId Id="{prefix}{n}" ChangeKey="ck-{prefix}{n}"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeCreated>{at}</t:DateTimeCreated></t:Message>"#
                )
            })
            .collect()
    }

    /// A public folder larger than any one `FindItem` response repairs. The
    /// single-response repair refused every folder over 1,000 rows, which is
    /// exactly the folders an enterprise deployment has. The repair now
    /// walks both keyset segments page by page: the received rows on their
    /// delivery time, the untimestamped rows on their creation time, each
    /// page a fresh query from offset zero bounded one second before the
    /// last row it read, and the step-back overlap is listed once. The
    /// repaired cursor tracks every row and may certify.
    #[tokio::test]
    async fn graph_rebaseline_ews_repairs_a_folder_larger_than_one_response() {
        use bifrost_types::{Account, InventoryEvent};
        use futures::StreamExt;

        let (account, installed, script) = rebaseline_fixture([
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="1500" IncludesLastItemInRange="false"><t:Items>{}</t:Items></m:RootFolder>"#,
                spread_rows("m", 0..1000),
            )),
            // The next page re-reads the overlap row at the bound.
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="501" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                spread_rows("m", 999..1500),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="3" IncludesLastItemInRange="false"><t:Items>{}</t:Items></m:RootFolder>"#,
                created_rows("u", 0..2),
            )),
            find_item_response(&format!(
                r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
                created_rows("u", 1..3),
            )),
        ]);
        let repair: Vec<_> = account.rebaseline_stream(&installed).collect().await;
        let [InventoryEvent::Batch(page), InventoryEvent::Done(done)] = repair.as_slice() else {
            panic!("expected one repair page and completion: {repair:?}");
        };
        assert_eq!(page.items.len(), 1503);
        assert!(done.coverage.is_complete());
        assert_eq!(script.requests().len(), 4);
        let second = request_body(&script, 1);
        // m999 was received at origin + 1998s; the bound steps back a second.
        assert!(
            second.contains(r#"Value="2025-01-01T00:33:17Z""#),
            "{second}"
        );
        assert!(second.contains(r#"FieldURI="item:DateTimeReceived""#));
        let created = request_body(&script, 2);
        assert!(created.contains("<t:Not>"), "{created}");
        assert!(!created.contains("IsGreaterThanOrEqualTo"), "{created}");
        let created_next = request_body(&script, 3);
        assert!(
            created_next.contains(r#"Value="2024-01-01T00:00:01Z""#),
            "{created_next}"
        );
        for index in 0..4 {
            assert!(request_body(&script, index).contains(r#"MaxEntriesReturned="1000""#));
            assert!(request_body(&script, index).contains(r#"Offset="0""#));
        }
        let Some(Checkpoint::Change(rebased)) = done.checkpoint.accepted(false) else {
            panic!("repair must supply a live cursor");
        };
        let GraphCursorPayload::PublicFolder(pf) = decode_cursor(rebased).unwrap() else {
            panic!("public-folder cursor");
        };
        assert_eq!(pf.live_ids.len(), 1503);
        assert!(pf.continuous);
        assert!(!pf.degraded);
    }

    /// A repair whose walk lists a row it cannot settle (no class, or a mail
    /// row without a ChangeKey) is refused: the demand stays owed and is
    /// retried, rather than listing a membership that may omit a live
    /// message or a version the continuation could never compare.
    #[tokio::test]
    async fn graph_rebaseline_ews_refuses_a_walk_with_an_unsettled_row() {
        use bifrost_types::{Account, InventoryEvent, PartitionEnd};
        use futures::StreamExt;

        let empty = r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#;
        for row in [
            r#"<t:Message><t:ItemId Id="m" ChangeKey="ck"/><t:DateTimeReceived>2026-01-01T00:00:00Z</t:DateTimeReceived></t:Message>"#,
            r#"<t:Message><t:ItemId Id="m"/><t:ItemClass>IPM.Note</t:ItemClass><t:DateTimeReceived>2026-01-01T00:00:00Z</t:DateTimeReceived></t:Message>"#,
        ] {
            let (account, installed, _script) = rebaseline_fixture([
                find_item_response(&format!(
                    r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items>{row}</t:Items></m:RootFolder>"#
                )),
                find_item_response(empty),
            ]);
            let repair: Vec<_> = account.rebaseline_stream(&installed).collect().await;
            let [InventoryEvent::Warning(_), InventoryEvent::Done(done)] = repair.as_slice() else {
                panic!("expected a refused repair: {repair:?}");
            };
            assert!(!done.coverage.is_complete(), "{row}");
            assert_eq!(done.end, PartitionEnd::MoreBeyond);
            assert!(done.checkpoint.accepted(false).is_none());
        }
    }

    /// A probe answer that is not about the one item stops the poll: nothing
    /// from the cycle applies, so no unproven absence turns into a removal.
    #[tokio::test]
    async fn a_failed_probe_terminates_the_poll_without_destroying() {
        use bifrost_types::Account;
        use futures::StreamExt;

        let empty = r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#;
        let (account, script) = scripted_ews_account([
            find_item_response(empty),
            find_item_response(empty),
            find_item_response(empty),
            bifrost_net::test_support::Canned::Response {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                headers: reqwest::header::HeaderMap::new(),
                body: bytes::Bytes::new(),
            },
        ]);
        let installed = encode_cursor(
            CursorScope::Folder(public_folder_id("AAMkPF=")),
            GraphCursorPayload::public_folder(cursor(
                Some("2026-01-01T00:00:00Z"),
                None,
                &["gone-or-not"],
            )),
        )
        .unwrap();
        let events: Vec<_> = account.changes_stream(installed).collect().await;
        let [SyncEvent::Terminated(_)] = events.as_slice() else {
            panic!("a failed probe must terminate the poll: {events:?}");
        };
        // The failure was the probe's, after the poll and the scan's two
        // keyset segments.
        assert_eq!(script.requests().len(), 4);
    }

    /// A continuous cursor certifies only a cycle whose complete scan was
    /// fully keyed, left no untracked row unresolved, and had every probe
    /// decided. A keyless scan row keeps its prior key (so the next keyed
    /// scan still reports an update) without breaking continuity; degrading
    /// breaks it for good.
    #[test]
    fn only_a_keyed_settled_decided_scan_of_a_continuous_cursor_certifies() {
        let certified = |pf: PublicFolderCursor, scan: &ItemWalk, probes: &[(&str, Probe)]| {
            let probes = probes
                .iter()
                .map(|(id, probe)| ((*id).to_string(), probe.clone()))
                .collect();
            let poll = walk(Vec::new(), &[], true);
            match super::reduce_public_folder_poll(pf, &poll, Some(scan), &probes, 5) {
                PollOutcome::Apply {
                    certified, cursor, ..
                } => (certified, *cursor),
                PollOutcome::Retry => panic!("a complete poll applies"),
            }
        };
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a", "b"]);
        pf.live_versions = vec![
            ("a".to_string(), "ck-a".to_string()),
            ("b".to_string(), "ck-b".to_string()),
        ];
        pf.continuous = true;
        let keyed = walk(vec![item("a", None, false)], &[], true);

        let (yes, next) = certified(pf.clone(), &keyed, &[("b", Probe::Gone)]);
        assert!(yes);
        assert!(next.continuous);
        assert!(!certified(pf.clone(), &keyed, &[("b", Probe::Undecided)]).0);
        let mut broken = pf.clone();
        broken.continuous = false;
        assert!(!certified(broken, &keyed, &[("b", Probe::Gone)]).0);

        // An unresolved row of a tracked id is a candidate the probe judged;
        // one of an untracked id may be a live arrival the scan dropped, and
        // nothing judged it.
        let mut judged = keyed.clone();
        judged.unresolved = vec!["b".to_string()];
        assert!(certified(pf.clone(), &judged, &[("b", Probe::Gone)]).0);
        let mut unjudged = keyed.clone();
        unjudged.unresolved = vec!["stranger".to_string()];
        assert!(!certified(pf.clone(), &unjudged, &[("b", Probe::Gone)]).0);

        let mut keyless_row = item("a", None, false);
        keyless_row.change_key = None;
        let keyless = walk(vec![keyless_row], &[], true);
        let (yes, next) = certified(pf.clone(), &keyless, &[("b", Probe::Gone)]);
        assert!(!yes, "an update comparison against no key is inconclusive");
        assert!(next.continuous);
        assert!(
            next.live_versions
                .contains(&("a".to_string(), "ck-a".to_string())),
            "the prior key survives a keyless row"
        );

        let over: Vec<String> = (0..=PUBLIC_FOLDER_LIVE_IDS_CAP)
            .map(|n| format!("m{n}"))
            .collect();
        let big = walk(
            over.iter().map(|id| item(id, None, false)).collect(),
            &[],
            true,
        );
        let (yes, next) = certified(pf, &big, &[]);
        assert!(!yes);
        assert!(next.degraded);
        assert!(
            !next.continuous,
            "a degraded baseline never certifies again"
        );
    }

    /// A listed row without complete flags under a known baseline: the cycle
    /// does not certify, the item is refreshed and drops to unknown, and the
    /// next complete row is reported again even under an unchanged ChangeKey,
    /// since the consumer's refreshed flags were never observed here.
    #[test]
    fn a_listed_row_with_incomplete_flags_withholds_the_certificate() {
        let reduce = |pf: PublicFolderCursor, row: EwsItem| {
            let poll = walk(Vec::new(), &[], true);
            let scan = walk(vec![row], &[], true);
            let probes = std::collections::HashMap::new();
            match super::reduce_public_folder_poll(pf, &poll, Some(&scan), &probes, 5) {
                PollOutcome::Apply {
                    certified,
                    cursor,
                    changes,
                    ..
                } => (certified, changes, *cursor),
                PollOutcome::Retry => panic!("a complete poll applies"),
            }
        };
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a"]);
        pf.live_versions = vec![("a".to_string(), "ck-a".to_string())];
        let unread = item_flags_hash(&item("a", None, false));
        pf.live_flags = vec![("a".to_string(), unread)];
        pf.continuous = true;

        let (yes, changes, _) = reduce(pf.clone(), item("a", None, false));
        assert!(yes, "a complete unchanged row certifies");
        assert_eq!(count_object_change(&changes, "a", false), 0, "{changes:?}");

        let mut blind_read = item("a", None, true);
        blind_read.is_read = crate::ews::Observed::Absent;
        let mut bad_read = item("a", None, true);
        bad_read.is_read = crate::ews::Observed::Malformed;
        // The read bit was observed, an unrelated field was not.
        let mut bad_categories = item("a", None, true);
        bad_categories.categories = crate::ews::Observed::Malformed;
        for row in [blind_read, bad_read, bad_categories] {
            let (yes, changes, next) = reduce(pf.clone(), row.clone());
            assert!(!yes, "incomplete flags, no certificate: {row:?}");
            assert_eq!(count_object_change(&changes, "a", false), 1);
            assert!(next.live_flags.is_empty(), "the refreshed item is unknown");
            assert!(next.continuous);

            // Silent while still unobservable, reported at the next
            // complete row whatever it shows.
            let (yes, changes, next) = reduce(next, row);
            assert!(!yes);
            assert!(changes.is_empty(), "{changes:?}");
            let (yes, changes, _) = reduce(next, item("a", None, false));
            assert!(yes);
            assert_eq!(count_object_change(&changes, "a", false), 1);
        }
    }

    /// A read toggle that moved and moved back under an unchanged ChangeKey
    /// compares equal to the baseline, so no `Updated` goes out; the scan
    /// still hands the consumer its complete observation, the same
    /// fingerprint a `Metadata` hydration of that row carries, so a consumer
    /// that hydrated the intermediate state sees it differ and re-reads.
    /// A row without complete flags gives no observation, and a row the
    /// cycle already invalidated gets none beside its change.
    #[test]
    fn a_complete_scan_hands_the_consumer_every_observation_to_compare() {
        let observations = |changes: &[Change]| -> Vec<bifrost_types::Observation> {
            changes
                .iter()
                .filter_map(|change| match change {
                    Change::Observed(seen) => Some(seen.clone()),
                    _ => None,
                })
                .collect()
        };
        let folder = FolderId("PF1".to_string());
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a", "b", "k"]);
        pf.folder_id = folder.0.clone();
        pf.live_versions = vec![
            ("a".to_string(), "ck-a".to_string()),
            ("b".to_string(), "ck-b".to_string()),
            ("k".to_string(), "ck-k".to_string()),
        ];
        pf.live_flags = vec![
            ("a".to_string(), item_flags_hash(&item("a", None, false))),
            ("b".to_string(), item_flags_hash(&item("b", None, false))),
            ("k".to_string(), item_flags_hash(&item("k", None, false))),
        ];
        pf.continuous = true;
        // The consumer hydrated "a" read; the server is back to unread.
        let hydrated_read = item_to_inventory_entry(&item("a", None, true), &folder, "pf@x");
        let row_a = item("a", None, false);
        // "b" moved for real and is announced instead.
        let row_b = item("b", None, true);
        // An untracked row: an arrival, announced as one.
        let row_c = item("c", None, false);
        let scan = walk(vec![row_a.clone(), row_b, row_c], &[], true);
        let probes = [(
            "k".to_string(),
            Probe::Kept(Some(ProbeObservation {
                change_key: "ck-k".to_string(),
                flags: item_flags_hash(&item("k", None, false)),
            })),
        )]
        .into_iter()
        .collect();
        let poll = walk(Vec::new(), &[], true);
        let PollOutcome::Apply {
            changes, certified, ..
        } = super::reduce_public_folder_poll(pf, &poll, Some(&scan), &probes, 5)
        else {
            panic!("a complete poll applies");
        };
        assert!(certified);
        assert_eq!(count_object_change(&changes, "a", false), 0);
        let seen = observations(&changes);
        let ids: Vec<&ObjectId> = seen.iter().map(|o| &o.id).collect();
        let a = super::super::foreign::encode_public_item_id(&folder, "a");
        let k = super::super::foreign::encode_public_item_id(&folder, "k");
        assert_eq!(ids, vec![&a, &k], "{changes:?}");
        assert_eq!(
            seen[0].fingerprint,
            item_to_inventory_entry(&row_a, &folder, "pf@x").fingerprint,
            "the observation is the hydration's projection"
        );
        assert_ne!(seen[0].fingerprint, hydrated_read.fingerprint);

        let mut blind = item("a", None, false);
        blind.is_read = crate::ews::Observed::Absent;
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a"]);
        pf.live_versions = vec![("a".to_string(), "ck-a".to_string())];
        let PollOutcome::Apply { changes, .. } = super::reduce_public_folder_poll(
            pf,
            &poll,
            Some(&walk(vec![blind], &[], true)),
            &std::collections::HashMap::new(),
            5,
        ) else {
            panic!("a complete poll applies");
        };
        assert!(observations(&changes).is_empty(), "{changes:?}");
    }

    /// A kept candidate certifies only with an observation, compared like a
    /// listed row: a moved key or moved flags emit `Updated` and replace the
    /// evidence; an equal one emits nothing; none at all keeps the prior
    /// evidence and withholds the certificate.
    #[test]
    fn a_kept_candidate_certifies_only_on_a_compared_observation() {
        let run = |probe: Probe| {
            let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a", "b"]);
            pf.live_versions = vec![
                ("a".to_string(), "ck-a".to_string()),
                ("b".to_string(), "ck-b".to_string()),
            ];
            // Both items' flags were completely observed; an unknown entry
            // for "a" would make its listed row report a refresh.
            pf.live_flags = vec![
                ("a".to_string(), item_flags_hash(&item("a", None, false))),
                ("b".to_string(), item_flags_hash(&item("b", None, false))),
            ];
            pf.continuous = true;
            let scan = walk(vec![item("a", None, false)], &[], true);
            let poll = walk(Vec::new(), &[], true);
            let probes = [("b".to_string(), probe)].into_iter().collect();
            match super::reduce_public_folder_poll(pf, &poll, Some(&scan), &probes, 5) {
                PollOutcome::Apply {
                    certified,
                    cursor,
                    changes,
                    ..
                } => (certified, changes, *cursor),
                PollOutcome::Retry => panic!("a complete poll applies"),
            }
        };
        let seen = |key: &str, read: bool| {
            Probe::Kept(Some(ProbeObservation {
                change_key: key.to_string(),
                flags: item_flags_hash(&item("b", None, read)),
            }))
        };
        let updated = |changes: &[Change]| {
            changes
                .iter()
                .filter(|change| {
                    matches!(change, Change::ObjectChange(object)
                        if object.id == emitted_id("b")
                            && object.kind == ObjectChangeKind::Updated)
                })
                .count()
        };

        let (yes, changes, next) = run(seen("ck-b", false));
        assert!(
            yes,
            "an unchanged observation is the evidence a listed row gives"
        );
        assert!(only_observations(&changes), "{changes:?}");
        assert!(next.live_ids.iter().any(|id| id == "b"));

        let (yes, changes, next) = run(seen("ck-moved", false));
        assert!(yes);
        assert_eq!(updated(&changes), 1);
        assert!(
            next.live_versions
                .contains(&("b".to_string(), "ck-moved".to_string()))
        );

        let (yes, changes, next) = run(seen("ck-b", true));
        assert!(yes);
        assert_eq!(updated(&changes), 1, "a read-state change the key missed");
        assert!(
            next.live_flags
                .contains(&("b".to_string(), item_flags_hash(&item("b", None, true))))
        );

        let (yes, changes, next) = run(Probe::Kept(None));
        assert!(!yes, "presence alone vouches for no version");
        assert!(only_observations(&changes), "{changes:?}");
        assert!(
            next.live_versions
                .contains(&("b".to_string(), "ck-b".to_string()))
        );
        assert!(next.continuous);
    }

    /// The probe's verdicts drive the pure reducer: a kept id stays tracked
    /// with its prior observations and emits nothing; a gone incremental
    /// admission withdraws its same-cycle Added rather than sending the
    /// consumer to hydrate a deleted item first.
    #[test]
    fn probe_verdicts_keep_or_withdraw_and_destroy() {
        let mut pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["kept"]);
        pf.live_versions = vec![("kept".to_string(), "prior".to_string())];
        let poll = walk(
            vec![item("fresh", Some("2026-01-02T00:00:00Z"), false)],
            &[],
            true,
        );
        let scan = walk(Vec::new(), &[], true);
        assert_eq!(
            scan_candidates(&pf, &poll, &scan),
            vec!["kept".to_string(), "fresh".to_string()]
        );
        let probes = [
            ("kept".to_string(), Probe::Kept(None)),
            ("fresh".to_string(), Probe::Gone),
        ]
        .into_iter()
        .collect();
        let (changes, _, next) = unbox_apply(super::reduce_public_folder_poll(
            pf,
            &poll,
            Some(&scan),
            &probes,
            5,
        ));
        let [Change::ObjectChange(only)] = changes.as_slice() else {
            panic!("exactly the withdrawal's Destroyed: {changes:?}");
        };
        assert_eq!(only.id, emitted_id("fresh"));
        assert_eq!(only.kind, ObjectChangeKind::Destroyed);
        assert_eq!(next.live_ids, ["kept"]);
        assert_eq!(
            next.live_versions,
            [("kept".to_string(), "prior".to_string())]
        );
    }

    /// A kept incremental admission the scan skipped stays tracked, seeded
    /// from its poll row, so a later deletion of it can still be reported.
    #[test]
    fn a_kept_admission_the_scan_skipped_enters_the_baseline() {
        let pf = cursor(Some("2026-01-01T00:00:00Z"), None, &[]);
        let poll = walk(
            vec![item("fresh", Some("2026-01-02T00:00:00Z"), false)],
            &[],
            true,
        );
        let scan = walk(Vec::new(), &[], true);
        let probes = [("fresh".to_string(), Probe::Kept(None))]
            .into_iter()
            .collect();
        let (changes, _, next) = unbox_apply(super::reduce_public_folder_poll(
            pf,
            &poll,
            Some(&scan),
            &probes,
            5,
        ));
        assert_eq!(count_object_change(&changes, "fresh", true), 0);
        assert_eq!(next.live_ids, ["fresh"]);
        assert_eq!(
            next.live_versions,
            [("fresh".to_string(), "ck-fresh".to_string())]
        );
    }

    /// A shifting listing can repeat a row; the first stands. Rows of one id
    /// that disagree on mail-ness, or a row with no class, settle nothing.
    #[test]
    fn settle_rows_dedupes_and_marks_contradictions_unresolved() {
        let mut task = item("flip", None, false);
        task.item_class = "IPM.Task".to_string();
        let mut classless = item("bare", None, false);
        classless.item_class = String::new();
        let (kept, unresolved) = settle_rows(vec![
            item("dup", None, false),
            item("flip", None, false),
            item("dup", None, true),
            task,
            classless,
        ]);
        let ids: Vec<&str> = kept.iter().map(|row| row.item_id.as_str()).collect();
        assert_eq!(ids, ["dup", "bare"]);
        assert_eq!(unresolved, ["flip", "bare"]);
    }

    #[tokio::test]
    /// A repair walk that cannot reach its last page (a page that does not
    /// move the keyset bound, in either segment) or that reads a page not
    /// accounting for its rows lists nothing: it terminates with no
    /// checkpoint, and the demand stays owed.
    async fn graph_rebaseline_ews_stops_on_a_walk_that_cannot_advance() {
        use bifrost_types::{Account, InventoryEvent};
        use futures::StreamExt;

        let stalled = r#"<m:RootFolder TotalItemsInView="101" IncludesLastItemInRange="false"/>"#;
        let empty = r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#;
        // A "last" page that does not carry the rows its range counts, or a
        // supported row the parser had to drop: completing on either would
        // list a membership missing a live row.
        let short = r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"/>"#;
        let idless = r#"<m:RootFolder TotalItemsInView="1" IncludesLastItemInRange="true"><t:Items><t:Message/></t:Items></m:RootFolder>"#;
        // One response naming an id twice stands it in for a row it did not
        // list, while its row count still matches.
        let repeated = format!(
            r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>{}</t:Items></m:RootFolder>"#,
            rows(&["A", "A"])
        );
        let limit = bifrost_types::AccountErrorKind::Internal(
            bifrost_types::InternalErrorKind::LimitExceeded,
        );
        for (script_roots, requests, is_limit) in [
            (vec![stalled], 1, true),
            (vec![empty, stalled], 2, true),
            // A reply that does not account for its rows is the server's
            // malformation, not the crate's paging limit.
            (vec![short], 1, false),
            (vec![empty, idless], 2, false),
            (vec![repeated.as_str()], 1, false),
        ] {
            let (account, installed, script) =
                rebaseline_fixture(script_roots.into_iter().map(find_item_response));
            let repair: Vec<_> = account.rebaseline_stream(&installed).collect().await;
            let [InventoryEvent::Terminated(error)] = repair.as_slice() else {
                panic!("expected a terminated repair: {repair:?}");
            };
            assert_eq!(error.kind() == &limit, is_limit, "{error:?}");
            assert_eq!(script.requests().len(), requests);
        }
    }

    #[test]
    fn public_folder_change_memberships_are_covered_by_the_poll_cursor() {
        let folder = FolderId("AAMkPF=".to_string());
        let scope = CursorScope::Folder(public_folder_id(&folder.0));
        let unrelated = CursorScope::Folder(FolderId("other".to_string()));
        let rows = walk(vec![item("arrival", None, false)], &[], true);
        let empty = walk(Vec::new(), &[], true);
        // Exercise both incremental admission and an arrival found only by
        // the deletion scan. Both must route to the poll's own folder.
        for (poll, scan) in [(&rows, None), (&empty, Some(&rows))] {
            let (changes, _, _) = unbox_apply(reduce_public_folder_poll(
                cursor(None, None, &[]),
                poll,
                scan,
                1,
            ));
            assert_eq!(count_object_change(&changes, "arrival", false), 1);
            let mut memberships = 0;
            for change in &changes {
                if let Change::ScopeChange(change) = change {
                    assert!(scope.covers(&change.membership));
                    assert!(!unrelated.covers(&change.membership));
                    assert_eq!(
                        change.membership,
                        MembershipScope::Folder(public_folder_id(&folder.0))
                    );
                    assert_eq!(change.id, emitted_id("arrival"));
                    assert_eq!(change.kind, ScopeChangeKind::Added);
                    memberships += 1;
                }
            }
            assert_eq!(memberships, 1);
        }
    }

    #[tokio::test]
    async fn nc2a_inventory_baseline_contains_only_returned_mail() {
        use futures::StreamExt;
        let (account, _) = scripted_ews_account([
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="2" IncludesLastItemInRange="true"><t:Items>
<t:MeetingRequest><t:ItemId Id="meeting" ChangeKey="mail-v"/><t:ItemClass>IPM.Schedule.Meeting.Request</t:ItemClass><t:DateTimeReceived>2026-01-01T00:00:00Z</t:DateTimeReceived></t:MeetingRequest>
<t:Contact><t:ItemId Id="contact" ChangeKey="contact-v"/><t:ItemClass>IPM.Contact</t:ItemClass><t:DateTimeReceived>2026-12-01T00:00:00Z</t:DateTimeReceived></t:Contact>
</t:Items></m:RootFolder>"#,
            ),
            // The untimestamped complement.
            find_item_response(
                r#"<m:RootFolder TotalItemsInView="0" IncludesLastItemInRange="true"/>"#,
            ),
        ]);
        let folder = FolderId("pf".to_string());
        account
            .seed_public_folder_for_tests(
                folder.clone(),
                PublicFolderRouting {
                    anchor_mailbox: "owner".to_string(),
                    public_folder_mailbox: None,
                },
            )
            .await;
        // Wrong cached classes cannot alter inventory admission.
        let mut cached = item("contact", None, false);
        account
            .public_folders
            .record_public_item_classes(&folder, &[cached.clone()])
            .await;
        cached.item_id = "meeting".to_string();
        cached.item_class = "IPM.Contact".to_string();
        account
            .public_folders
            .record_public_item_classes(&folder, &[cached])
            .await;
        let mut stream = public_folder_inventory_stream(
            account,
            CursorScope::Folder(public_folder_id(&folder.0)),
        );
        assert!(matches!(
            stream.next().await,
            Some(bifrost_types::InventoryEvent::Warning(_))
        ));
        let Some(bifrost_types::InventoryEvent::Batch(batch)) = stream.next().await else {
            panic!("inventory batch expected")
        };
        assert_eq!(batch.items.len(), 1);
        let bifrost_types::PageCheckpoint::Advance(Checkpoint::Change(cursor)) = batch.checkpoint
        else {
            panic!("complete checkpoint expected")
        };
        let GraphCursorKind::PublicFolder(pf) = decode_cursor(&cursor).expect("decode").kind()
        else {
            panic!("public folder cursor expected")
        };
        assert_eq!(pf.live_ids, vec!["meeting"]);
        assert_eq!(pf.boundary_ids, vec!["meeting"]);
        assert_eq!(
            pf.live_versions,
            vec![("meeting".to_string(), "mail-v".to_string())]
        );
        assert_eq!(pf.watermark.as_deref(), Some("2026-01-01T00:00:00Z"));
    }

    #[test]
    fn nc2a_excluded_disappearance_is_silent() {
        let mut excluded = item("excluded", Some("2026-12-01T00:00:00Z"), false);
        excluded.item_class = "IPM.Contact".to_string();
        excluded.wire_kind = "Contact".to_string();
        let scan = walk(vec![excluded], &[], true);
        let (changes, _, baseline) = unbox_apply(reduce_public_folder_poll(
            cursor(None, None, &[]),
            &scan,
            Some(&scan),
            1,
        ));
        assert!(changes.is_empty());
        assert!(baseline.watermark.is_none());
        assert!(baseline.live_ids.is_empty());
        let empty = walk(Vec::new(), &[], true);
        let (changes, _, _) =
            unbox_apply(reduce_public_folder_poll(baseline, &empty, Some(&empty), 2));
        assert!(changes.is_empty());
    }

    #[test]
    fn nc2a_mail_projection_transitions() {
        let empty = walk(Vec::new(), &[], true);
        let mail = item("changing", Some("2026-01-01T00:00:00Z"), false);
        let mut contact = mail.clone();
        contact.item_class = "IPM.Contact".to_string();
        contact.wire_kind = "Contact".to_string();
        let pf = cursor(Some("2026-03-05T12:00:00Z"), None, &["changing"]);
        let (changes, _, excluded) = unbox_apply(reduce_public_folder_poll(
            pf,
            &walk(vec![contact.clone()], &[], true),
            Some(&walk(vec![contact.clone()], &[], true)),
            1,
        ));
        assert_eq!(count_object_change(&changes, "changing", true), 1);
        assert_eq!(changes.len(), 1);
        assert!(excluded.live_ids.is_empty());
        assert!(excluded.live_versions.is_empty());
        assert!(excluded.boundary_ids.is_empty());
        assert_eq!(excluded.watermark.as_deref(), Some("2026-03-05T12:00:00Z"));

        // A non-mail item vanishes without ever becoming a mail deletion.
        let (changes, _, _) = unbox_apply(reduce_public_folder_poll(
            excluded.clone(),
            &empty,
            Some(&empty),
            2,
        ));
        assert!(changes.is_empty());

        // The same id becomes mail below the retained received-time watermark.
        let (changes, _, admitted) = unbox_apply(reduce_public_folder_poll(
            excluded,
            &empty,
            Some(&walk(vec![mail], &[], true)),
            3,
        ));
        assert_eq!(count_object_change(&changes, "changing", false), 1);
        assert_eq!(
            changes.len(),
            2,
            "object plus its routing folder membership"
        );
        assert_eq!(admitted.live_ids, vec!["changing"]);
        assert_eq!(admitted.live_versions.len(), 1);
    }

    #[tokio::test]
    async fn nc2a_pinned_non_mail_folders_remain_metadata_only() {
        let account = GraphAccount::new_for_tests(
            crate::client::GraphClient::new("token"),
            super::super::PushMode::EwsStreaming,
        );
        for class in ["IPF.Contact", "IPF.Appointment", "IPF.NoteBook"] {
            let mut entry = folder(class, true);
            entry.folder_class = Some(class.to_string());
            let id = FolderId(class.to_string());
            let result = seed_and_scope(
                &account,
                &PublicFolderScope::pinned([id.clone()]),
                &entry,
                None,
                PublicFolderRouting {
                    anchor_mailbox: "owner".to_string(),
                    public_folder_mailbox: None,
                },
            )
            .await;
            assert!(result.is_none(), "{class}");
            assert_eq!(
                account
                    .public_folders
                    .snapshot()
                    .await
                    .metadata
                    .get(&id)
                    .expect("hierarchy metadata")
                    .folder_class
                    .as_deref(),
                Some(class)
            );
            assert!(
                account
                    .public_folders
                    .public_folder_routing(&id)
                    .await
                    .is_some()
            );
        }
    }

    /// An account whose client has no attached transport cannot build an
    /// EWS client, and that is the client's own invariant: `Internal`, where
    /// every EWS lane used to mint a `Network(Unsent)` error the engine
    /// retried forever on the mistaken belief that a reopen was coming.
    #[test]
    fn an_unattached_account_has_no_ews_client_and_says_why() {
        use super::super::{GraphAccount, PushMode};
        use crate::client::GraphClient;

        let account =
            GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
        let Err(error) = ews_client(&account) else {
            panic!("an unattached account must not build an EWS client");
        };
        assert!(matches!(error, EwsError::Internal(_)));
        let account_error = crate::account::graph_error::ews_error_to_account_error(
            error,
            GraphErrorContext::ews(AccountOperation::SyncChanges),
        );
        assert_eq!(
            account_error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::InvariantViolated
            )
        );
    }

    #[tokio::test]
    async fn metered_account_enrolls_buffered_ews_responses() {
        use std::sync::Arc;

        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use bytes::Bytes;

        use super::super::{GraphAccount, PushMode};
        use crate::client::GraphClient;

        let response = "<Envelope/>";
        let script = ScriptedDispatch::new([Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from(response),
        }]);
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let (account, tally) = account.metered();
        let ews = ews_client(&account).expect("metered account has an EWS client");

        assert_eq!(
            ews.execute(
                "<m:GetFolder/>",
                &crate::ews::EwsHeaders::default(),
                bifrost_net::ReplayPolicy::Idempotent
            )
            .await
            .expect("scripted EWS response"),
            response
        );
        assert_eq!(tally.take(), u64::try_from(response.len()).unwrap());
        assert_eq!(
            script.requests().len(),
            1,
            "the filtered test made a request"
        );
    }

    // A terminal HTTP status is drained, metered and throttled by
    // `bifrost-net` before it becomes an `Error`, and the hydration arm
    // turns that error into per-item failures while STILL emitting a
    // batch. If the tally were written only on the success path, such a
    // batch would report zero bytes for traffic that really happened.
    #[tokio::test]
    async fn metered_account_enrolls_failed_ews_responses() {
        use std::sync::Arc;

        use bifrost_net::test_support::{Canned, ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};
        use bytes::Bytes;

        use super::super::{GraphAccount, PushMode};
        use crate::client::GraphClient;

        let body = "<fault-detail/>";
        let script = ScriptedDispatch::new([Canned::Response {
            status: reqwest::StatusCode::FORBIDDEN,
            headers: reqwest::header::HeaderMap::new(),
            body: Bytes::from(body),
        }]);
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        let account = GraphAccount::new_for_tests(client, PushMode::EwsStreaming);
        let (account, tally) = account.metered();
        let ews = ews_client(&account).expect("metered account has an EWS client");

        let result = ews
            .execute(
                "<m:GetItem/>",
                &crate::ews::EwsHeaders::default(),
                bifrost_net::ReplayPolicy::Idempotent,
            )
            .await;
        assert!(result.is_err(), "a 403 must surface as an EWS error");
        assert_eq!(
            tally.take(),
            u64::try_from(body.len()).unwrap(),
            "the drained error body counts toward the batch total"
        );
        assert_eq!(
            script.requests().len(),
            1,
            "the filtered test made a request"
        );
    }

    // Discovery must project a folder it browsed successfully even when the
    // per-folder content-mailbox chain (PR_REPLICA_LIST -> Autodiscover) does
    // not resolve. The prior behavior dropped such a folder entirely, so a
    // deployment without that chain saw an empty routing map, zero public
    // containers, and zero pinned scopes.
    #[test]
    fn unresolved_content_routing_falls_back_to_the_hierarchy_routing() {
        let hierarchy = PublicFolderRouting {
            anchor_mailbox: "hierarchy@contoso.com".to_string(),
            public_folder_mailbox: Some("server01.contoso.com".to_string()),
        };
        let fallback = content_routing_or_hierarchy(None, &hierarchy);
        assert_eq!(fallback.anchor_mailbox, "hierarchy@contoso.com");
        assert_eq!(
            fallback.public_folder_mailbox.as_deref(),
            Some("server01.contoso.com")
        );
        // Resolved content routing still wins - the fallback never overrides
        // a real answer.
        let content = PublicFolderRouting {
            anchor_mailbox: "content@contoso.com".to_string(),
            public_folder_mailbox: Some("content@contoso.com".to_string()),
        };
        assert_eq!(
            content_routing_or_hierarchy(Some(content), &hierarchy).anchor_mailbox,
            "content@contoso.com"
        );
    }

    // An unanswered `PublicFolderInformation` degrades the anchor to the
    // account's own mailbox rather than abandoning the whole leg. The anchor
    // must stay a real identity: it becomes the owner `PrincipalId` on every
    // item this leg emits.
    #[test]
    fn missing_hierarchy_hint_anchors_on_the_account_mailbox() {
        let routing = hierarchy_routing_fallback("user@contoso.com");
        assert_eq!(routing.anchor_mailbox, "user@contoso.com");
        assert!(routing.public_folder_mailbox.is_none());
        assert!(!routing.anchor_mailbox.is_empty());
        // The headers it materializes carry the anchor and omit the
        // public-folder mailbox rather than sending an invented server.
        let pairs = routing.headers().pairs();
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "X-AnchorMailbox");
    }

    fn item(id: &str, received: Option<&str>, is_read: bool) -> EwsItem {
        EwsItem {
            parent_folder_id: None,
            wire_kind: "Message".to_string(),
            item_id: id.to_string(),
            change_key: Some(format!("ck-{id}")),
            subject: None,
            sender_email: None,
            sender_name: None,
            received_at: received.map(str::to_string),
            body_preview: None,
            body_html: None,
            is_read: crate::ews::Observed::Value(is_read),
            flag_status: crate::ews::Observed::Absent,
            categories: crate::ews::Observed::Absent,
            item_class: "IPM.Note".to_string(),
            to_recipients: Vec::new(),
            cc_recipients: Vec::new(),
            attachments: Vec::new(),
        }
    }

    /// The folder-qualified `ObjectId` the emission path mints for a native
    /// EWS item id in the test folder. Emissions carry the folder so the
    /// hydration path can route the item onto EWS `GetItem`; the cursor's
    /// own `live_ids` / `boundary_ids` stay native.
    fn emitted_id(native: &str) -> bifrost_types::ObjectId {
        super::super::foreign::encode_public_item_id(&FolderId("AAMkPF=".to_string()), native)
    }

    fn cursor(
        watermark: Option<&str>,
        last_scan: Option<u64>,
        live: &[&str],
    ) -> PublicFolderCursor {
        PublicFolderCursor {
            folder_id: "AAMkPF=".to_string(),
            routing: PublicFolderRouting {
                anchor_mailbox: "content@contoso.com".to_string(),
                public_folder_mailbox: Some("pf@contoso.com".to_string()),
            },
            watermark: watermark.map(str::to_string),
            last_full_scan_at: last_scan,
            live_ids: live.iter().map(|s| (*s).to_string()).collect(),
            live_versions: Vec::new(),
            live_flags: Vec::new(),
            boundary_ids: Vec::new(),
            degraded: false,
            warned_classes: Vec::new(),
            continuous: false,
        }
    }

    // A None-watermark folder already in the over-cap degraded mode: empty
    // baseline, `degraded = true`, previously scanned.
    fn cursor_degraded() -> PublicFolderCursor {
        PublicFolderCursor {
            degraded: true,
            ..cursor(None, Some(2_000_000), &[])
        }
    }

    #[test]
    fn watermark_advances_to_newest_received() {
        let items = vec![
            item("a", Some("2026-02-01T00:00:00Z"), false),
            item("b", Some("2026-03-05T12:00:00Z"), false),
            item("c", Some("2026-01-10T00:00:00Z"), false),
        ];
        assert_eq!(
            advance_watermark(None, &items).as_deref(),
            Some("2026-03-05T12:00:00Z")
        );
        // A prior watermark newer than the batch holds.
        assert_eq!(
            advance_watermark(Some("2026-12-01T00:00:00Z".to_string()), &items).as_deref(),
            Some("2026-12-01T00:00:00Z")
        );
        // Empty batch leaves the prior watermark untouched.
        assert_eq!(advance_watermark(None, &[]), None);
    }

    #[test]
    fn watermark_orders_by_instant_not_lexically() {
        // Mixed fractional-second precision: `...00.5Z` is chronologically
        // NEWER than `...00Z`, but lexically `'Z'`(0x5A) > `'.'`(0x2E)
        // would pick `...00Z`. The instant comparison must pick the
        // fractional one.
        let items = vec![
            item("a", Some("2026-03-01T10:00:00Z"), false),
            item("b", Some("2026-03-01T10:00:00.5Z"), false),
        ];
        assert_eq!(
            advance_watermark(None, &items).as_deref(),
            Some("2026-03-01T10:00:00.5Z")
        );
        // A prior fractional watermark must not regress to a whole-second
        // value that is chronologically older.
        assert_eq!(
            advance_watermark(
                Some("2026-03-01T10:00:00.9Z".to_string()),
                &[item("c", Some("2026-03-01T10:00:00Z"), false)],
            )
            .as_deref(),
            Some("2026-03-01T10:00:00.9Z")
        );
    }

    #[test]
    fn boundary_ids_collects_items_at_watermark() {
        let items = vec![
            item("old", Some("2026-03-01T09:00:00Z"), false),
            item("edge1", Some("2026-03-05T12:00:00Z"), false),
            item("edge2", Some("2026-03-05T12:00:00Z"), false),
        ];
        let wm = advance_watermark(None, &items);
        let boundary = boundary_ids_at(wm.as_deref(), &items);
        assert_eq!(boundary, vec!["edge1".to_string(), "edge2".to_string()]);
        // No watermark -> no boundary set.
        assert!(boundary_ids_at(None, &items).is_empty());
    }

    #[test]
    fn deletion_scan_diffs_against_snapshot() {
        let prior = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let scan = vec!["a".to_string(), "c".to_string()];
        assert_eq!(deleted_ids(&prior, &scan), vec!["b".to_string()]);
        // Nothing deleted -> empty.
        assert!(deleted_ids(&prior, &prior).is_empty());
    }

    #[test]
    fn public_folder_fingerprint_tracks_read_flag_and_categories() {
        let folder = FolderId("folder".to_string());
        let base = item("same", None, false);
        let base_hash = item_to_inventory_entry(&base, &folder, "owner")
            .fingerprint
            .flags_hash;
        let mut changed = base.clone();
        changed.flag_status = crate::ews::Observed::Value("Flagged".to_string());
        changed.categories = crate::ews::Observed::Value(vec!["Important".to_string()]);
        assert_ne!(
            base_hash,
            item_to_inventory_entry(&changed, &folder, "owner")
                .fingerprint
                .flags_hash
        );
        // An unknown read bit is not "unread": it hashes apart from false.
        let mut unknown = base.clone();
        unknown.is_read = crate::ews::Observed::Absent;
        assert_ne!(
            base_hash,
            item_to_inventory_entry(&unknown, &folder, "owner")
                .fingerprint
                .flags_hash
        );
    }

    /// A tracked item with no complete flag observation (a cursor from before
    /// the rule, or a row that lacked its read bit) is refreshed once at its
    /// first complete observation, then compared like any other.
    #[test]
    fn an_unknown_flag_baseline_refreshes_once_then_compares_read_changes() {
        let mut prior = cursor(None, Some(0), &["same"]);
        prior.live_versions = vec![("same".into(), "ck-same".into())];
        let empty = walk(Vec::new(), &[], true);
        let unread = walk(vec![item("same", None, false)], &[], true);
        let (changes, _, seeded) =
            unbox_apply(reduce_public_folder_poll(prior, &empty, Some(&unread), 1));
        assert_eq!(count_object_change(&changes, "same", false), 1);
        let (changes, _, seeded) =
            unbox_apply(reduce_public_folder_poll(seeded, &empty, Some(&unread), 2));
        assert!(only_observations(&changes), "{changes:?}");

        let read = walk(vec![item("same", None, true)], &[], true);
        let (changes, _, updated) =
            unbox_apply(reduce_public_folder_poll(seeded, &empty, Some(&read), 2));
        assert_eq!(count_object_change(&changes, "same", false), 1);
        let (changes, _, _) =
            unbox_apply(reduce_public_folder_poll(updated, &empty, Some(&read), 3));
        assert!(only_observations(&changes), "{changes:?}");
    }

    #[test]
    fn full_scan_emits_an_in_place_change_key_update() {
        let mut pf = cursor(Some("2026-03-05T12:00:00Z"), Some(0), &["same"]);
        pf.live_versions = vec![("same".to_string(), "old-key".to_string())];
        // Flags already observed as the scan shows them, so only the key moved.
        pf.live_flags = vec![(
            "same".to_string(),
            item_flags_hash(&item("same", None, true)),
        )];
        let poll = ItemWalk {
            items: Vec::new(),
            unhandled_classes: Vec::new(),
            complete: true,
            unresolved: Vec::new(),
        };
        let scan = ItemWalk {
            items: vec![item("same", Some("2026-01-01T00:00:00Z"), true)],
            unhandled_classes: Vec::new(),
            complete: true,
            unresolved: Vec::new(),
        };
        let PollOutcome::Apply {
            changes, cursor, ..
        } = reduce_public_folder_poll(pf, &poll, Some(&scan), 4_000)
        else {
            panic!("complete scan applies")
        };
        assert!(changes.iter().any(|change| matches!(change, Change::ObjectChange(change) if change.id == emitted_id("same") && change.kind == ObjectChangeKind::Updated)));
        assert_eq!(
            cursor.live_versions,
            vec![("same".to_string(), "ck-same".to_string())]
        );
    }

    #[test]
    fn never_scanned_cursor_is_due_even_without_watermark() {
        // `scan_due` is only ever called from `changes_stream`, where the
        // folder is already established. A never-scanned cursor is due even
        // with a `None` watermark - a no-timestamp folder keeps `None`
        // forever, and the scan is its only deletion-reconcile and
        // no-timestamp-addition path, so it MUST run.
        assert!(scan_due(&cursor(None, None, &[]), 10_000));
        assert!(scan_due(&cursor(None, None, &["a"]), 10_000));
    }

    #[test]
    fn none_watermark_folder_still_reconciles_after_interval() {
        // A no-timestamp folder (watermark None) that scanned recently is
        // throttled, and becomes due again past the interval - the
        // watermark never gates the scan.
        let now = 1_700_000_000;
        assert!(!scan_due(&cursor(None, Some(now - 600), &["a"]), now));
        assert!(scan_due(&cursor(None, Some(now - 3700), &["a"]), now));
    }

    /// Every walk is a keyset walk, and where one stops (the page cap, a
    /// dense instant, a page that does not move its bound) it stops again on
    /// every poll, so it reports the crate's own limit instead of retrying
    /// as a network fault forever.
    #[test]
    fn an_incomplete_walk_is_the_crates_limit() {
        let error = super::super::graph_error::ews_error_to_account_error(
            ItemWalk::incomplete_error("big-folder"),
            GraphErrorContext::ews(AccountOperation::SyncChanges),
        );
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::LimitExceeded
            )
        );
    }

    #[test]
    fn incremental_added_ids_skips_boundary_and_baseline() {
        // Timestamped (watermark = Some): the baseline filter is a no-op;
        // only the prior boundary second is skipped.
        let items = vec![
            item("new1", Some("2026-03-05T12:00:00Z"), false),
            item("edge", Some("2026-03-05T12:00:00Z"), false),
        ];
        let boundary = vec!["edge".to_string()];
        let live = vec!["new1".to_string()]; // present, but must NOT filter here
        assert_eq!(
            incremental_added_ids(&items, Some("2026-03-05T12:00:00Z"), &boundary, &live),
            vec!["new1".to_string()]
        );

        // None-watermark folder: the unrestricted poll returns the whole
        // set; established ids (in the baseline) are filtered so only the
        // genuinely-new one emits. The next baseline is produced by the
        // REAL production merge (`extend_live_ids`), not hand-built, so the
        // second poll proves the id does not recur (condition b).
        let full = vec![
            item("known1", None, false),
            item("known2", None, false),
            item("fresh", None, false),
        ];
        let live = vec!["known1".to_string(), "known2".to_string()];
        let emitted = incremental_added_ids(&full, None, &[], &live);
        assert_eq!(emitted, vec!["fresh".to_string()]);
        // Fold the emitted ids into the baseline exactly as the reducer does.
        let live = extend_live_ids(live, &emitted);
        assert!(incremental_added_ids(&full, None, &[], &live).is_empty());
    }

    // Build an `ItemWalk` result the pure reducer consumes, so the caller
    // contract is testable without a live EWS server.
    fn walk(items: Vec<EwsItem>, unhandled: &[&str], complete: bool) -> ItemWalk {
        ItemWalk {
            items,
            unhandled_classes: unhandled.iter().map(|s| (*s).to_string()).collect(),
            complete,
            unresolved: Vec::new(),
        }
    }

    // The reducer with every deletion candidate confirmed gone by the probe:
    // the verdict a scan's absence carried before the probe existed, so the
    // tests that pin the rest of the contract read as they always did. The
    // probe's own tests call `super::reduce_public_folder_poll` with
    // explicit verdicts.
    fn reduce_public_folder_poll(
        pf: PublicFolderCursor,
        poll: &ItemWalk,
        scan: Option<&ItemWalk>,
        now: u64,
    ) -> PollOutcome {
        let probes = scan
            .map(|scan| scan_candidates(&pf, poll, scan))
            .unwrap_or_default()
            .into_iter()
            .map(|id| (id, Probe::Gone))
            .collect();
        super::reduce_public_folder_poll(pf, poll, scan, &probes, now)
    }

    #[test]
    fn incomplete_incremental_walk_makes_caller_retry() {
        // (e) caller contract: an incomplete incremental walk yields
        // `Retry` - the stream then emits NO batch and NO checkpoint, and
        // the watermark/baseline never move (the cursor is not returned).
        let pf = cursor(Some("2026-03-01T10:00:00Z"), Some(1_000_000), &["a", "b"]);
        let poll = walk(
            vec![item("c", Some("2026-04-01T00:00:00Z"), false)],
            &[],
            false, // did not reach the last page
        );
        assert!(
            matches!(
                reduce_public_folder_poll(pf, &poll, None, 2_000_000),
                PollOutcome::Retry
            ),
            "an incomplete poll must retry, not advance/checkpoint"
        );
    }

    #[test]
    fn incomplete_full_scan_applies_the_poll_and_stays_due() {
        // (e) caller contract: the incremental poll completed, but the
        // deletion scan came back partial. Diffing the full baseline
        // {a,b,c} against a partial scan {a} would falsely emit b,c as
        // Destroyed; instead the scan is dropped: the poll's arrival still
        // applies, the baseline only gains it, and the scan stays due.
        let pf = cursor(
            Some("2026-03-01T10:00:00Z"),
            Some(1_000_000),
            &["a", "b", "c"],
        );
        let poll = walk(
            vec![item("d", Some("2026-03-02T00:00:00Z"), false)],
            &[],
            true,
        );
        let scan = walk(vec![item("a", None, false)], &[], false);
        let (changes, _, next) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 6_000_000));
        assert!(destroyed_ids(&changes).is_empty());
        assert_eq!(count_object_change(&changes, "d", false), 1);
        assert_eq!(next.live_ids, ["a", "b", "c", "d"]);
        assert_eq!(next.last_full_scan_at, Some(1_000_000));
        assert!(scan_due(&next, 6_000_000));
    }

    #[test]
    fn none_watermark_addition_persists_and_does_not_reemit() {
        // (b) real production path: poll -> checkpoint -> poll again. A
        // None-watermark folder emits the genuinely-new untimestamped item
        // once; the reducer folds it into the checkpointed baseline, so the
        // next identical unrestricted poll re-emits nothing. Scan not due
        // (recently scanned) so this exercises the incremental path alone.
        let pf = cursor(None, Some(2_000_000), &["known"]);
        let set = || vec![item("known", None, false), item("fresh", None, false)];
        let out1 = reduce_public_folder_poll(pf, &walk(set(), &[], true), None, 2_000_050);
        let cursor1 = match out1 {
            PollOutcome::Apply {
                changes, cursor, ..
            } => {
                // "fresh" emits (Updated + 2 Added); "known" does not.
                assert!(changes.iter().any(|c| matches!(
                    c,
                    Change::ObjectChange(o)
                        if o.id == emitted_id("fresh")
                            && matches!(o.kind, ObjectChangeKind::Updated)
                )));
                assert!(!changes.iter().any(|c| matches!(
                    c, Change::ObjectChange(o) if o.id == emitted_id("known")
                )));
                assert!(cursor.live_ids.iter().any(|id| id == "fresh"));
                *cursor
            }
            PollOutcome::Retry => panic!("complete poll must Apply"),
        };
        // Second poll, same set, updated baseline -> nothing re-emits.
        let out2 = reduce_public_folder_poll(cursor1, &walk(set(), &[], true), None, 2_000_100);
        match out2 {
            PollOutcome::Apply { changes, .. } => assert!(
                changes.is_empty(),
                "the persisted baseline stops the second-poll re-emission"
            ),
            PollOutcome::Retry => panic!("complete poll must Apply"),
        }
    }

    #[test]
    fn full_scan_only_unhandled_class_warns_exactly_once() {
        // (d) caller contract, combined sources: the incremental poll sees
        // no unhandled class; the full scan surfaces a `Task`. It must warn
        // once, record the class, and never re-warn on a later scan.
        let pf = cursor(Some("2026-01-01T00:00:00Z"), None, &["a"]); // never scanned -> due
        let poll = walk(Vec::new(), &[], true);
        let scan = walk(vec![item("a", None, false)], &["Task"], true);
        let out1 = reduce_public_folder_poll(pf, &poll, Some(&scan), 3_000_000);
        let cursor1 = match out1 {
            PollOutcome::Apply {
                warnings, cursor, ..
            } => {
                assert_eq!(warnings.len(), 1, "a scan-only unhandled class warns once");
                assert!(cursor.warned_classes.iter().any(|class| class == "Task"));
                *cursor
            }
            PollOutcome::Retry => panic!("complete poll must Apply"),
        };
        // A later due scan still seeing `Task` does not re-warn.
        let later = 3_000_000 + FULL_SCAN_INTERVAL_SECS + 1;
        let scan2 = walk(vec![item("a", None, false)], &["Task"], true);
        match reduce_public_folder_poll(cursor1, &poll, Some(&scan2), later) {
            PollOutcome::Apply { warnings, .. } => assert!(
                warnings.is_empty(),
                "an already-warned class does not re-warn across polls"
            ),
            PollOutcome::Retry => panic!("complete poll must Apply"),
        }
    }

    // Count `ObjectChange`s of a given kind for a specific id.
    /// Whether a cycle announced nothing but `Change::Observed` hints.
    fn only_observations(changes: &[Change]) -> bool {
        changes
            .iter()
            .all(|change| matches!(change, Change::Observed(_)))
    }

    fn count_object_change(changes: &[Change], id: &str, destroyed: bool) -> usize {
        changes
            .iter()
            .filter(|c| match c {
                Change::ObjectChange(o) => {
                    o.id == emitted_id(id)
                        && matches!(o.kind, ObjectChangeKind::Destroyed) == destroyed
                }
                _ => false,
            })
            .count()
    }

    fn unbox_apply(out: PollOutcome) -> (Vec<Change>, Vec<Warning>, PublicFolderCursor) {
        match out {
            PollOutcome::Apply {
                changes,
                warnings,
                cursor,
                ..
            } => (changes, warnings, *cursor),
            PollOutcome::Retry => panic!("complete poll must Apply"),
        }
    }

    #[test]
    fn persisted_fresh_id_deleted_emits_one_destroyed() {
        // (b) persistence + deletion: cycle 1 (None wm, no scan) emits a
        // fresh untimestamped id and folds it into the baseline; cycle 2's
        // complete scan no longer sees it, so exactly one Destroyed fires.
        let pf = cursor(None, Some(2_000_000), &["known"]);
        let poll1 = walk(
            vec![item("known", None, false), item("fresh", None, false)],
            &[],
            true,
        );
        let (_c1, _w1, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll1, None, 2_000_050));
        assert!(
            cursor1.live_ids.iter().any(|id| id == "fresh"),
            "fresh must be folded into the persisted baseline"
        );

        // Cycle 2: fresh gone from both the poll and the (due) scan.
        let poll2 = walk(vec![item("known", None, false)], &[], true);
        let scan2 = walk(vec![item("known", None, false)], &[], true);
        let (changes, _w2, cursor2) = unbox_apply(reduce_public_folder_poll(
            cursor1,
            &poll2,
            Some(&scan2),
            9_000_000,
        ));
        assert_eq!(
            count_object_change(&changes, "fresh", true),
            1,
            "exactly one Destroyed for the vanished persisted id"
        );
        assert!(!cursor2.live_ids.iter().any(|id| id == "fresh"));
    }

    /// A bare account, enough to exercise the item-class cache. The scripted
    /// net is never driven here: the cache is pure account state.
    fn class_cache_account() -> super::super::GraphAccount {
        account_with_ews_response("<Envelope/>".to_string())
    }

    fn account_with_ews_response(response: String) -> GraphAccount {
        scripted_ews_account([ews_response(response)]).0
    }

    fn ews_response(response: String) -> bifrost_net::test_support::Canned {
        bifrost_net::test_support::Canned::Response {
            status: reqwest::StatusCode::OK,
            headers: reqwest::header::HeaderMap::new(),
            body: bytes::Bytes::from(response),
        }
    }

    fn scripted_ews_account(
        responses: impl IntoIterator<Item = bifrost_net::test_support::Canned>,
    ) -> (
        GraphAccount,
        std::sync::Arc<bifrost_net::test_support::ScriptedDispatch>,
    ) {
        use std::sync::Arc;

        use bifrost_net::test_support::{ScriptedDispatch, scripted_account};
        use bifrost_net::{NetConfig, RetryPolicy, StaticTokenSource, TokenSource};

        use super::super::PushMode;
        use crate::client::GraphClient;

        let script = ScriptedDispatch::new(responses);
        let token_source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("token", None));
        let net = scripted_account(
            &script,
            NetConfig::default(),
            Vec::new(),
            Arc::clone(&token_source),
            RetryPolicy::disabled(),
        );
        let client =
            GraphClient::with_account_net(net, "https://graph.contoso.test/v1.0", token_source);
        (
            GraphAccount::new_for_tests(client, PushMode::EwsStreaming),
            script,
        )
    }

    // The class cache is filled at every EWS walk and read at hydration.
    // Nothing else removes from it, so a destroyed item's entry used to sit
    // there until the account died - and because the cap is an ADMISSION
    // bound (a full map refuses new inserts rather than evicting), those
    // dead entries deny later live items their slot. Pruning at the destroy
    // site is what keeps the resident set proportional to the live set.
    #[tokio::test]
    async fn destroyed_item_is_pruned_from_the_class_cache() {
        let account = class_cache_account();
        let folder = FolderId("AAMkPF=".to_string());
        account
            .public_folders
            .record_public_item_classes(
                &folder,
                &[item("known", None, false), {
                    let mut contact = item("fresh", None, false);
                    contact.item_class = "IPM.Contact".to_string();
                    contact
                }],
            )
            .await;
        assert_eq!(account.public_folders.item_classes().await.len(), 2);

        // Cycle 1 folds `fresh` into the baseline; cycle 2's complete scan
        // no longer sees it, so the reducer emits its Destroyed - the same
        // production path `persisted_fresh_id_deleted_emits_one_destroyed`
        // pins, not a hand-built change list.
        let poll1 = walk(
            vec![item("known", None, false), item("fresh", None, false)],
            &[],
            true,
        );
        let (_c1, _w1, cursor1) = unbox_apply(reduce_public_folder_poll(
            cursor(None, Some(2_000_000), &["known"]),
            &poll1,
            None,
            2_000_050,
        ));
        let poll2 = walk(vec![item("known", None, false)], &[], true);
        let scan2 = walk(vec![item("known", None, false)], &[], true);
        let (changes, _w2, _c2) = unbox_apply(reduce_public_folder_poll(
            cursor1,
            &poll2,
            Some(&scan2),
            9_000_000,
        ));
        assert_eq!(count_object_change(&changes, "fresh", true), 1);

        account
            .public_folders
            .forget_public_item_classes(&destroyed_ids(&changes))
            .await;

        let map = account.public_folders.item_classes().await;
        assert!(
            !map.contains_key(&emitted_id("fresh")),
            "the destroyed item's class entry must not survive the poll"
        );
        assert!(
            map.contains_key(&emitted_id("known")),
            "a live item's entry must be untouched"
        );
    }

    // The cap refuses new inserts once full rather than evicting, so a
    // freshly recorded item is never the victim: the entries that survive
    // are the oldest ones. That is only tenable because the destroy path
    // above frees the slots; pin the admission order so a later change to
    // an eviction policy has to face the question deliberately.
    #[tokio::test]
    async fn class_cache_cap_refuses_new_entries_and_never_evicts_recent_ones() {
        let account = class_cache_account();
        let folder = FolderId("AAMkPF=".to_string());
        let filler: Vec<EwsItem> = (0..super::super::PUBLIC_ITEM_CLASS_CACHE_CAP)
            .map(|n| item(&format!("fill-{n}"), None, false))
            .collect();
        account
            .public_folders
            .record_public_item_classes(&folder, &filler)
            .await;
        assert_eq!(
            account.public_folders.item_classes().await.len(),
            super::super::PUBLIC_ITEM_CLASS_CACHE_CAP
        );

        account
            .public_folders
            .record_public_item_classes(&folder, &[item("late", None, false)])
            .await;
        let map = account.public_folders.item_classes().await;
        assert_eq!(map.len(), super::super::PUBLIC_ITEM_CLASS_CACHE_CAP);
        assert!(
            !map.contains_key(&emitted_id("late")),
            "a full cache admits nothing; it does not evict for the newcomer"
        );
        assert!(
            map.contains_key(&emitted_id("fill-0")),
            "the oldest entry is the one that survives"
        );
    }

    // The cap bounds ADMISSION of new ids, not refreshes of resident ones.
    // An id already in a full map used to be skipped along with the
    // newcomers, so an item whose `ItemClass` changed kept the shape of its
    // first sighting for the account's lifetime - and hydration then asked
    // for a property shape that class rejects.
    #[tokio::test]
    async fn class_cache_refreshes_a_resident_id_even_when_full() {
        let account = class_cache_account();
        let folder = FolderId("AAMkPF=".to_string());
        let filler: Vec<EwsItem> = (0..super::super::PUBLIC_ITEM_CLASS_CACHE_CAP)
            .map(|n| item(&format!("fill-{n}"), None, false))
            .collect();
        account
            .public_folders
            .record_public_item_classes(&folder, &filler)
            .await;
        assert_eq!(
            account.public_folders.item_classes().await.len(),
            super::super::PUBLIC_ITEM_CLASS_CACHE_CAP
        );
        assert_eq!(
            account
                .public_folders
                .public_item_shape(&emitted_id("fill-0"), &folder)
                .await,
            crate::ews::EwsItemShape::Message
        );

        // Same id, different class, map still full.
        let mut reclassed = item("fill-0", None, false);
        reclassed.item_class = "IPM.Contact".to_string();
        account
            .public_folders
            .record_public_item_classes(&folder, &[reclassed])
            .await;

        assert_eq!(
            account.public_folders.item_classes().await.len(),
            super::super::PUBLIC_ITEM_CLASS_CACHE_CAP,
            "an overwrite must not grow the map"
        );
        assert_eq!(
            account
                .public_folders
                .public_item_shape(&emitted_id("fill-0"), &folder)
                .await,
            crate::ews::EwsItemShape::NonMessage,
            "a resident id's class must be refreshed regardless of the cap"
        );
    }

    #[test]
    fn same_cycle_scan_containing_fresh_neither_destroys_nor_double_adds() {
        // (b) no double-handling: the incremental poll emits `fresh`; the
        // same-cycle scan also contains it. No Destroyed (it is live) and no
        // second Added (the same-cycle `emitted` set suppresses it).
        let pf = cursor(None, None, &["known"]);
        let poll = walk(
            vec![item("known", None, false), item("fresh", None, false)],
            &[],
            true,
        );
        let scan = walk(
            vec![item("known", None, false), item("fresh", None, false)],
            &[],
            true,
        );
        let (changes, _w, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 5_000_000));
        assert_eq!(
            count_object_change(&changes, "fresh", false),
            1,
            "one Added, not two"
        );
        assert_eq!(
            count_object_change(&changes, "fresh", true),
            0,
            "no false Destroyed"
        );
        assert!(cursor1.live_ids.iter().any(|id| id == "fresh"));
    }

    #[test]
    fn fold_crossing_cap_degrades_with_empty_baseline() {
        // (c) bug-1 fix: folding an incremental emission that crosses the
        // hard cap degrades exactly like the scan path - empty baseline,
        // degraded set, one over-cap warning - instead of shipping a
        // cap-plus-one-id checkpoint with degraded == false.
        let full: Vec<String> = (0..PUBLIC_FOLDER_LIVE_IDS_CAP)
            .map(|i| format!("id{i}"))
            .collect();
        let pf = PublicFolderCursor {
            folder_id: "AAMkPF=".to_string(),
            routing: PublicFolderRouting {
                anchor_mailbox: "content@contoso.com".to_string(),
                public_folder_mailbox: Some("pf@contoso.com".to_string()),
            },
            watermark: None,
            last_full_scan_at: Some(2_000_000),
            live_ids: full,
            live_versions: Vec::new(),
            live_flags: Vec::new(),
            boundary_ids: Vec::new(),
            degraded: false,
            warned_classes: Vec::new(),
            continuous: false,
        };
        // No scan this cycle; one fresh untimestamped id pushes to cap + 1.
        let poll = walk(vec![item("fresh", None, false)], &[], true);
        let (changes, warnings, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, None, 2_000_050));
        assert!(cursor1.degraded, "crossing the cap must set degraded");
        assert!(cursor1.live_ids.is_empty(), "degraded baseline is empty");
        assert_eq!(
            warnings.len(),
            1,
            "exactly one over-cap warning on transition"
        );
        assert!(
            matches!(warnings[0].kind, WarningKind::StrategyDowngraded),
            "the over-cap warning is the downgrade warning"
        );
        // The addition still emitted before the fold degraded the folder.
        assert_eq!(count_object_change(&changes, "fresh", false), 1);
    }

    #[test]
    fn scan_crossing_cap_empties_the_version_map_too() {
        // The cap is only a cap if every per-item vector it bounds empties
        // together. The first over-cap scan used to clear `live_ids` off the
        // new `degraded` value while sizing `live_versions` off the old one,
        // persisting a cap-plus-one-entry version map behind a "capped" cursor.
        let pf = PublicFolderCursor {
            folder_id: "AAMkPF=".to_string(),
            routing: PublicFolderRouting {
                anchor_mailbox: "content@contoso.com".to_string(),
                public_folder_mailbox: Some("pf@contoso.com".to_string()),
            },
            watermark: None,
            last_full_scan_at: Some(0),
            live_ids: vec!["id0".to_string()],
            live_versions: vec![("id0".to_string(), "ck-id0".to_string())],
            live_flags: Vec::new(),
            boundary_ids: Vec::new(),
            degraded: false,
            warned_classes: Vec::new(),
            continuous: false,
        };
        let over_cap: Vec<EwsItem> = (0..=PUBLIC_FOLDER_LIVE_IDS_CAP)
            .map(|i| item(&format!("id{i}"), None, false))
            .collect();
        let poll = walk(Vec::new(), &[], true);
        let scan = walk(over_cap, &[], true);
        let (_changes, _warnings, cursor) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 9_000_000));
        assert!(cursor.degraded, "over-cap scan degrades");
        assert!(cursor.live_ids.is_empty(), "degraded baseline is empty");
        assert!(
            cursor.live_versions.is_empty(),
            "a degraded cursor persists no version map either"
        );
    }

    #[test]
    fn degraded_apply_stays_empty_then_recovers_via_scan() {
        // (c) degraded stays empty on a no-scan cycle; a later under-cap scan
        // recovers the baseline and clears degraded.
        let degraded = cursor_degraded();
        let poll = walk(vec![item("newC", None, false)], &[], true);
        let (changes, _w, still_degraded) =
            unbox_apply(reduce_public_folder_poll(degraded, &poll, None, 5_000_000));
        assert!(still_degraded.degraded, "no scan -> stays degraded");
        assert!(
            still_degraded.live_ids.is_empty(),
            "baseline stays empty while degraded"
        );
        assert_eq!(
            count_object_change(&changes, "newC", false),
            1,
            "best-effort Added while degraded"
        );

        // Recovery: a complete under-cap scan re-installs the baseline.
        let recover_from = cursor_degraded();
        let empty_poll = walk(Vec::new(), &[], true);
        let scan = walk(
            vec![item("a", None, false), item("b", None, false)],
            &[],
            true,
        );
        let (recovery_changes, _w2, recovered) = unbox_apply(reduce_public_folder_poll(
            recover_from,
            &empty_poll,
            Some(&scan),
            6_000_000,
        ));
        assert!(!recovered.degraded, "under-cap scan clears degraded");
        assert_eq!(
            recovered.live_ids,
            vec!["a".to_string(), "b".to_string()],
            "the scan set becomes the recovered baseline"
        );
        // Both recovered ids must emit exactly one Added each: additions
        // still flow before the baseline is reassigned (condition c), so a
        // future reorder that reassigns the baseline before emitting would
        // silently absorb them instead of failing loudly here.
        assert_eq!(count_object_change(&recovery_changes, "a", false), 1);
        assert_eq!(count_object_change(&recovery_changes, "b", false), 1);
    }

    #[test]
    fn scan_only_timestamped_arrival_none_watermark_is_emitted() {
        // Bug 2: a None-watermark folder whose incremental poll saw nothing,
        // but whose full scan surfaces a NEW TIMESTAMPED item. It must emit
        // (once) rather than be silently installed into the baseline and
        // then filtered as known next poll.
        let pf = cursor(None, None, &[]);
        let poll = walk(Vec::new(), &[], true);
        let scan = walk(
            vec![item("T", Some("2026-05-01T00:00:00Z"), false)],
            &[],
            true,
        );
        let (changes, _w, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 3_000_000));
        assert_eq!(
            count_object_change(&changes, "T", false),
            1,
            "the scan-only timestamped arrival emits, not absorbed"
        );
        assert!(cursor1.live_ids.iter().any(|id| id == "T"));
        assert!(
            cursor1.watermark.is_none(),
            "the scan does not advance the watermark"
        );
    }

    #[test]
    fn nc2a_posts_admitted_and_rejected_classes_warn_once() {
        let mut post = item("post", None, false);
        post.wire_kind = "PostItem".to_string();
        post.item_class = "IPM.Post.Custom".to_string();
        let mut rejected = item("contact", None, false);
        rejected.wire_kind = "Contact".to_string();
        rejected.item_class = "IPM.Contact".to_string();
        let rows = walk(vec![post, rejected.clone(), rejected], &[], true);
        let admitted = admit_mail(rows.clone());
        assert_eq!(admitted.unhandled_classes, vec!["IPM.Contact"]);
        assert_eq!(admitted.items.len(), 1);
        let (changes, warnings, pf) = unbox_apply(reduce_public_folder_poll(
            cursor(None, None, &[]),
            &rows,
            Some(&rows),
            1,
        ));
        assert_eq!(changes.len(), 2);
        assert_eq!(count_object_change(&changes, "post", false), 1);
        assert_eq!(warnings.len(), 1);
        assert_eq!(pf.warned_classes, vec!["IPM.Contact"]);
        let (_, warnings, _) = unbox_apply(reduce_public_folder_poll(pf, &rows, None, 2));
        assert!(warnings.is_empty());
        assert_eq!(
            crate::ews::EwsItemShape::from_item_class("IPM.Post.Custom"),
            crate::ews::EwsItemShape::NonMessage
        );
    }

    #[test]
    fn nc2a_timestamped_poll_then_scan_emits_nothing() {
        let pf = cursor(Some("2026-01-01T00:00:00Z"), Some(1), &[]);
        let mail = item("arrival", Some("2026-02-01T00:00:00Z"), false);
        let poll = walk(vec![mail.clone()], &[], true);
        let (changes, _, pf) = unbox_apply(reduce_public_folder_poll(pf, &poll, None, 2));
        assert_eq!(changes.len(), 2);
        let scan = walk(vec![mail], &[], true);
        let (changes, _, _) = unbox_apply(reduce_public_folder_poll(
            pf,
            &walk(Vec::new(), &[], true),
            Some(&scan),
            4000,
        ));
        assert!(
            only_observations(&changes),
            "previously delivered mail must not re-emit: {changes:?}"
        );
    }

    #[test]
    fn nc2a_some_watermark_scan_admits_sub_watermark_mail() {
        let pf = cursor(Some("2026-03-05T12:00:00Z"), None, &[]);
        // Empty poll leaves the watermark unchanged (still Some), so
        // `scan_additions` runs with `watermark_none = false`.
        let poll = walk(Vec::new(), &[], true);
        let scan = walk(
            vec![
                item("ts_only", Some("2026-01-01T00:00:00Z"), false),
                item("plain_only", None, false),
            ],
            &[],
            true,
        );
        let (changes, _w, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, Some(&scan), 3_000_000));
        assert_eq!(
            count_object_change(&changes, "ts_only", false),
            1,
            "a sub-watermark mail admission must emit from the full scan"
        );
        assert_eq!(
            count_object_change(&changes, "plain_only", false),
            1,
            "the untimestamped scan-only id is the scan's job and must emit"
        );
        assert_eq!(cursor1.watermark.as_deref(), Some("2026-03-05T12:00:00Z"));
    }

    #[test]
    fn condition_a_boundary_and_timestamp_through_reducer() {
        // (a) full reducer: a watermarked folder emits new timestamped items,
        // skips the prior boundary second, advances the watermark and boundary,
        // and folds timestamped admissions into the baseline.
        let pf = PublicFolderCursor {
            folder_id: "AAMkPF=".to_string(),
            routing: PublicFolderRouting {
                anchor_mailbox: "content@contoso.com".to_string(),
                public_folder_mailbox: Some("pf@contoso.com".to_string()),
            },
            watermark: Some("2026-03-05T12:00:00Z".to_string()),
            last_full_scan_at: Some(2_000_000),
            live_ids: vec!["old".to_string()],
            live_versions: Vec::new(),
            live_flags: Vec::new(),
            boundary_ids: vec!["edge".to_string()],
            degraded: false,
            warned_classes: Vec::new(),
            continuous: false,
        };
        let poll = walk(
            vec![
                item("edge", Some("2026-03-05T12:00:00Z"), false),
                item("new", Some("2026-03-06T00:00:00Z"), false),
            ],
            &[],
            true,
        );
        let (changes, _w, cursor1) =
            unbox_apply(reduce_public_folder_poll(pf, &poll, None, 2_000_050));
        assert_eq!(
            count_object_change(&changes, "new", false),
            1,
            "new timestamped item emits"
        );
        assert_eq!(
            count_object_change(&changes, "edge", false),
            0,
            "prior boundary second is skipped"
        );
        assert_eq!(cursor1.watermark.as_deref(), Some("2026-03-06T00:00:00Z"));
        assert_eq!(cursor1.boundary_ids, vec!["new".to_string()]);
        assert_eq!(
            cursor1.live_ids,
            vec!["old".to_string(), "new".to_string()],
            "timestamped admissions are folded into the capped baseline"
        );
    }

    #[test]
    fn newly_unhandled_suppresses_already_warned() {
        // Only classes not already warned about surface, deduped in order.
        assert_eq!(
            newly_unhandled(
                &[
                    "Task".to_string(),
                    "PostItem".to_string(),
                    "Task".to_string()
                ],
                &["Task".to_string()],
            ),
            vec!["PostItem".to_string()]
        );
        // All already warned -> nothing (no repeat warning across polls).
        assert!(newly_unhandled(&["Task".to_string()], &["Task".to_string()]).is_empty());
        // A class only the full scan saw (absent from the prior set) warns.
        assert_eq!(
            newly_unhandled(&["DistributionList".to_string()], &[]),
            vec!["DistributionList".to_string()]
        );
    }

    #[test]
    fn scan_additions_watermarked_emits_only_new_untimestamped() {
        use std::collections::HashSet;
        // Watermarked folder (`watermark_none = false`): the restricted poll
        // owns timestamped items, so the scan emits only new UNTIMESTAMPED
        // ones. `keep` was already in the baseline; `ts` carries a received
        // time (the poll's job); `alreadyEmitted` was emitted this cycle;
        // `newContact` is a brand-new no-timestamp item -> the only emit.
        let scan = vec![
            item("keep", None, false),
            item("ts", Some("2026-03-01T00:00:00Z"), false),
            item("alreadyEmitted", None, false),
            item("newContact", None, false),
        ];
        let prior_live = vec!["keep".to_string()];
        let emitted: HashSet<String> = ["alreadyEmitted".to_string()].into_iter().collect();
        assert_eq!(
            scan_additions(&scan, &prior_live, &emitted, false),
            vec!["newContact".to_string()]
        );
    }

    #[test]
    fn scan_additions_none_watermark_emits_new_regardless_of_timestamp() {
        use std::collections::HashSet;
        // None-watermark folder (`watermark_none = true`): the scan is a peer
        // entry point, so a new-to-baseline item emits whether or not it
        // carries a timestamp. `ts` is a brand-new TIMESTAMPED item that first
        // appears in the scan - it MUST emit (bug 2), unlike the watermarked
        // case above. `known` is filtered by the baseline; `alreadyEmitted`
        // by the same-cycle set.
        let scan = vec![
            item("known", None, false),
            item("ts", Some("2026-05-01T00:00:00Z"), false),
            item("alreadyEmitted", Some("2026-05-02T00:00:00Z"), false),
            item("newContact", None, false),
        ];
        let prior_live = vec!["known".to_string()];
        let emitted: HashSet<String> = ["alreadyEmitted".to_string()].into_iter().collect();
        assert_eq!(
            scan_additions(&scan, &prior_live, &emitted, true),
            vec!["ts".to_string(), "newContact".to_string()]
        );
    }

    #[test]
    fn scan_additions_empty_when_nothing_new() {
        use std::collections::HashSet;
        let scan = vec![item("a", None, false), item("b", None, false)];
        let prior_live = vec!["a".to_string(), "b".to_string()];
        assert!(
            scan_additions(&scan, &prior_live, &HashSet::new(), false).is_empty(),
            "all scan ids already in the baseline -> no additions"
        );
    }

    #[test]
    fn degraded_folder_still_emits_untimestamped_additions() {
        use std::collections::HashSet;
        // A degraded (over-cap) folder stores an EMPTY baseline. The full
        // scan still runs (the reducer calls this regardless of `degraded`),
        // so with an empty prior baseline every untimestamped item not
        // already emitted this poll surfaces as an addition (condition c) -
        // best-effort additions-only, since there is no baseline to dedupe.
        // (Watermarked case, so timestamped `ts` is the poll's job.)
        let scan = vec![
            item("contactA", None, false),
            item("contactB", None, false),
            item("ts", Some("2026-03-01T00:00:00Z"), false),
        ];
        let degraded_baseline: Vec<String> = Vec::new();
        assert_eq!(
            scan_additions(&scan, &degraded_baseline, &HashSet::new(), false),
            vec!["contactA".to_string(), "contactB".to_string()],
            "empty (degraded) baseline -> all untimestamped items emit"
        );
        // An item already emitted by the incremental poll this cycle is not
        // double-emitted even when degraded.
        let emitted: HashSet<String> = ["contactA".to_string()].into_iter().collect();
        assert_eq!(
            scan_additions(&scan, &degraded_baseline, &emitted, false),
            vec!["contactB".to_string()]
        );
    }

    #[test]
    fn scan_throttled_to_interval() {
        // Has polled (watermark present), never scanned -> due.
        assert!(scan_due(
            &cursor(Some("2026-01-01T00:00:00Z"), None, &["a"]),
            10_000
        ));
        // Scanned 600s ago, interval 3600 -> not due.
        let now = 1_700_000_000;
        assert!(!scan_due(
            &cursor(Some("2026-01-01T00:00:00Z"), Some(now - 600), &["a"]),
            now
        ));
        // Scanned 3700s ago -> due.
        assert!(scan_due(
            &cursor(Some("2026-01-01T00:00:00Z"), Some(now - 3700), &["a"]),
            now
        ));
    }

    fn folder(id: &str, read: bool) -> EwsFolder {
        EwsFolder {
            folder_id: id.to_string(),
            display_name: id.to_string(),
            folder_class: Some("IPF.Note".to_string()),
            total_count: 0,
            unread_count: 0,
            child_folder_count: 0,
            effective_rights: crate::ews::EwsEffectiveRights {
                read,
                ..Default::default()
            },
            replica_list: None,
        }
    }

    /// `HierarchyOnly` emits zero cursor scopes and a one-element `Pinned`
    /// list emits exactly one - but BOTH seed the routing map (and the
    /// projection metadata) for every discovered folder, so
    /// `containers_list` shows the whole readable hierarchy either way. An
    /// organization can carry thousands of public folders; discovering one
    /// must never imply syncing it.
    #[tokio::test]
    async fn scope_policy_gates_cursor_scopes_but_never_the_routing_map() {
        use super::super::{GraphAccount, PushMode};
        use crate::client::GraphClient;

        let routing = PublicFolderRouting {
            anchor_mailbox: "content@contoso.com".to_string(),
            public_folder_mailbox: Some("pf@contoso.com".to_string()),
        };
        let discovered = [folder("AAMkPF1=", true), folder("AAMkPF2=", true)];

        for (policy, expected_scopes) in [
            (PublicFolderScope::hierarchy_only(), Vec::new()),
            (
                PublicFolderScope::pinned([FolderId("AAMkPF2=".to_string())]),
                vec![CursorScope::Folder(public_folder_id("AAMkPF2="))],
            ),
        ] {
            let account =
                GraphAccount::new_for_tests(GraphClient::new("token"), PushMode::EwsStreaming);
            let mut scopes = Vec::new();
            for entry in &discovered {
                if let Some(scope) =
                    seed_and_scope(&account, &policy, entry, None, routing.clone()).await
                {
                    scopes.push(scope);
                }
            }
            assert_eq!(scopes, expected_scopes, "policy {policy:?}");
            // Both folders are routable and projectable under either policy.
            assert_eq!(
                account.public_folders.snapshot().await.routing.len(),
                2,
                "policy {policy:?}"
            );
            assert_eq!(
                account.public_folders.snapshot().await.metadata.len(),
                2,
                "policy {policy:?}"
            );
            assert!(
                account
                    .public_folders
                    .public_folder_routing(&FolderId("AAMkPF1=".to_string()))
                    .await
                    .is_some(),
                "an unpinned folder is still routable so it can project",
            );
        }
    }

    #[test]
    fn discovery_skips_unreadable_public_folder() {
        let folders = vec![folder("readable", true), folder("denied", false)];
        let kept = readable_folders(folders);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].folder_id, "readable");
    }

    #[test]
    fn ews_item_projects_to_inventory_entry_with_owner_tag() {
        let folder = FolderId("AAMkPF=".to_string());
        let entry = item_to_inventory_entry(
            &item("x", Some("2026-03-01T00:00:00Z"), true),
            &folder,
            "content@contoso.com",
        );
        // The entry id is folder-qualified so hydration can route the item
        // onto EWS `GetItem` (Graph REST cannot address an EWS ItemId).
        assert_eq!(entry.id, emitted_id("x"));
        let parsed = super::super::foreign::parse_message_id(&entry.id);
        assert_eq!(parsed.public_folder(), Some("AAMkPF="));
        assert_eq!(parsed.native_id(), "x");
        assert!(
            entry
                .memberships
                .contains(&MembershipScope::Folder(public_folder_id(&folder.0)))
        );
        assert!(
            entry
                .memberships
                .contains(&MembershipScope::Owner(PrincipalId(
                    "content@contoso.com".to_string()
                )))
        );
        assert!(matches!(
            entry.fingerprint.server_version,
            ServerVersion::ETag(_)
        ));
    }
}
