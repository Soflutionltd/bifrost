use bifrost_types::{
    ChangeCursor, CursorScope, OpaqueChangeState, OpaqueProgressBytes, ProtocolKind,
};
#[cfg(test)]
use bifrost_types::{FolderId, ObjectType};
use serde::{Deserialize, Serialize};

use crate::origin::AdmittedUrl;

/// Internal cursor-layer errors. Callers translate these to
/// `AccountError` via `cursor_error_to_account_error` before
/// emitting them at the account boundary.
#[derive(Debug)]
pub(crate) enum CursorError {
    /// Cursor belongs to a different protocol.
    ProtocolMismatch,
    /// Readable payload filed under another cursor scope.
    ScopeMismatch,
    /// Cursor envelope version is ahead of what this build understands.
    EnvelopeUnknown,
    /// Cursor envelope version is older than this build can migrate.
    SchemaIncompatible,
    /// Cursor operation is not supported for this scope.
    Unsupported,
    /// A calendarView cursor's fixed end bound is too near. It must be
    /// reseeded so Graph mints a delta link over a fresh window.
    CalendarWindowExpired,
    /// The outer envelope has no acknowledged inventory page URL, or a
    /// mid-inventory cursor was handed to the changes walk, which
    /// has no delta link. The cursor envelope is understood, so this restarts
    /// the one scope rather than declaring the stored schema incompatible
    /// account-wide.
    InventoryInProgress,
    /// A persisted foreign scope refers to a shared mailbox no longer
    /// configured on this account.
    Configuration(String),
    /// Serializing a cursor this crate built failed - a local invariant.
    Encode(String),
    /// The cursor or page-marker bytes the caller handed back do not decode.
    /// Refused before any request, and the bytes are the caller's durable
    /// state rather than anything Graph sent, so this is never a provider
    /// fault: it maps with the other unreadable-cursor arms to
    /// `SyncState(SchemaIncompatible)`, which clears and re-establishes.
    Decode(String),
}

impl std::fmt::Display for CursorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ScopeMismatch => f.write_str("cursor payload scope mismatch"),
            Self::ProtocolMismatch => f.write_str("cursor protocol mismatch"),
            Self::EnvelopeUnknown => f.write_str("cursor envelope version unknown"),
            Self::SchemaIncompatible => f.write_str("cursor schema incompatible"),
            Self::Unsupported => f.write_str("unsupported cursor scope"),
            Self::CalendarWindowExpired => f.write_str("calendar cursor window expired"),
            Self::InventoryInProgress => {
                f.write_str("cursor is a mid-inventory page position, not a changes cursor")
            }
            Self::Configuration(msg) => write!(f, "cursor configuration mismatch: {msg}"),
            Self::Encode(msg) => write!(f, "cursor encode error: {msg}"),
            Self::Decode(msg) => write!(f, "cursor decode error: {msg}"),
        }
    }
}

/// Project a scope-routing failure onto the cursor vocabulary.
///
/// `client_for_scope` refuses only for configuration reasons - it resolves
/// a map entry and issues no request - so `Configuration` is the arm that
/// matters, and it must reach `ScopeRevoked` so the engine disables just
/// the stale scope. `GraphError` is the crate-wide type, though, so the
/// remaining arms fold into `Encode`: a transport or response error
/// arriving from a purely local lookup would be a contract violation of
/// this function's own precondition, not a syncable condition.
///
/// Shared by both cursor entry points. `initial_delta_url` rejects the
/// scope before the first request; `changes_stream` rejects it before
/// resuming a persisted `@odata.deltaLink`, which is namespace-correct and
/// would otherwise keep succeeding for a mailbox this account no longer
/// configures - leaving a live scope whose every object id fails hydration
/// and mutation terminally, because those paths DO consult the map.
pub(crate) fn routing_error(error: crate::error::GraphError) -> CursorError {
    match error {
        crate::error::GraphError::Configuration { message } => CursorError::Configuration(message),
        other => CursorError::Encode(format!("{other:?}")),
    }
}

/// Graph's inner (protocol-owned) cursor envelope version.
///
/// v2: `ThreadId`s minted from a shared mailbox carry the owner tag
/// (`"{mailbox}\u{1f}{conversationId}"`) the same way message ids already
/// did. That is an OBJECT-ID encoding change, not a payload-shape change,
/// so it is not expressible as an additive `serde(default)` field: a v1
/// account resumes its delta link, never re-runs inventory, and keeps
/// emitting bare thread ids that still parse - as PRIMARY - and therefore
/// route thread hydration and thread-targeted writes at the wrong mailbox.
/// Bumping forces `decode_cursor` to refuse a v1 cursor as
/// `SchemaIncompatible`, which derives `Engine(SchemaIncompatible)`: the
/// engine drops every durable cursor and re-establishes each scope through
/// a full `inventory_stream` pass, which re-mints the ids under the new
/// encoding. Reseeding is the cheapest correct migration here - the ids are
/// server-issued and not reconstructable from the stored bytes.
///
/// v3: calendarView delta links retain their original end bound, so the
/// payload records that horizon and forces a scoped reseed before it expires.
/// v4: an acknowledged initial-inventory page has a next link but no delta
/// link; the payload distinguishes that resumable inventory position from a
/// live changes cursor so bifrost-sync can restart the right stream.
/// v5: public-folder baselines contain admitted mail only. Decode failures
/// recover account-wide, so a payload-specific version cannot isolate recovery.
/// v6: explicit delta, inventory-page and public-folder states replace sentinel
/// fields. Older rows reseed through SchemaIncompatible before deserialization.
pub(crate) const GRAPH_CURSOR_ENVELOPE_VERSION: u32 = 6;
pub(crate) const CHANGE_CURSOR_ENVELOPE_VERSION: u32 =
    bifrost_types::CHANGE_CURSOR_ENVELOPE_VERSION;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub(crate) enum GraphCursorKind {
    Messages {
        folder_id: String,
    },
    Events {
        calendar_id: String,
    },
    Contacts {
        folder_id: String,
    },
    /// Public folder: no delta token. Used for scope projection; persisted
    /// poll state lives in its own payload variant.
    PublicFolder(Box<PublicFolderCursor>),
}

/// The maximum live-id snapshot a public-folder cursor carries. The
/// snapshot rides inside the opaque cursor the consumer re-persists on
/// every checkpoint, so it is bounded. Above the cap the folder degrades to
/// additions-only (no deletion reconcile, no in-place edits, no
/// certificate, and a repair cannot complete) and stores an empty snapshot.
///
/// Sized by the Outlook yardstick: enterprise deployments carry public
/// folders of tens of thousands of posts, and their users expect those to
/// sync deletions and edits and to repair, not to degrade. The snapshot is
/// written as one deflate-compressed record per id (`public_folder_wire`),
/// not as JSON string vectors: EWS item ids and change keys of one folder
/// share long prefixes, so a cursor at this cap is a few megabytes, where
/// the JSON vectors were already several megabytes at a tenth of it. The
/// lasting fix for still larger folders is moving the baseline OUT of the
/// cursor into a durable side table, which needs an engine surface no
/// `Account` has (the checkpoint store is engine-held and exposes only
/// change cursors and backfill checkpoints).
pub(crate) const PUBLIC_FOLDER_LIVE_IDS_CAP: usize = 100_000;

/// How long to wait between full-id deletion reconcile scans, in
/// seconds (ported from ratatoskr `DELETION_SCAN_INTERVAL_SECS`).
pub(crate) const FULL_SCAN_INTERVAL_SECS: u64 = 3600;

/// Public-folder cursor: the entire sync state for a no-delta-token
/// public folder. The watermark drives the incremental timestamp poll;
/// `last_full_scan_at` throttles the deletion reconcile; `live_ids` is
/// the deletion baseline the next scan diffs against. All of it rides
/// in the opaque cursor so a cold resume reconstructs everything with
/// no engine-side side table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "public_folder_wire::PublicFolderCursorWire",
    into = "public_folder_wire::PublicFolderCursorWire"
)]
pub(crate) struct PublicFolderCursor {
    /// Native EWS folder id of the public folder.
    pub(crate) folder_id: String,
    /// Routing context, reconstructable on a cold resume.
    pub(crate) routing: PublicFolderRouting,
    /// High-water `DateTimeReceived` (RFC-3339 UTC). `None` before the
    /// first poll.
    pub(crate) watermark: Option<String>,
    /// Unix seconds of the last full-id deletion scan. `None` if never
    /// scanned.
    pub(crate) last_full_scan_at: Option<u64>,
    /// Authoritative live-id snapshot from the last full scan, the
    /// deletion baseline the next scan diffs against. Empty when the
    /// last scan exceeded `PUBLIC_FOLDER_LIVE_IDS_CAP` - in that
    /// degraded state the folder syncs additions only and reconcile is
    /// skipped. Persisted with `live_versions` and `live_flags` as one
    /// compressed record per id (`public_folder_wire`), so an observation
    /// for an id outside `live_ids` does not survive a round trip.
    pub(crate) live_ids: Vec<String>,
    /// Change keys captured by the last complete scan. This is the
    /// in-place-change baseline for items whose received timestamp does not
    /// move when flags, categories, or read state change.
    pub(crate) live_versions: Vec<(String, String)>,
    /// Per-user flag observations, which can change without a new ChangeKey.
    /// An entry is a COMPLETE observation only (`ews_complete_flags`: a read
    /// bit, a known flag status, readable categories); an id with no entry
    /// is unknown, and its first complete observation reports an update.
    /// Serialized under a new name so a cursor written before this rule,
    /// whose hashes could stand for a missing read bit, reads as all
    /// unknown rather than as evidence: its tracked items are refreshed
    /// once instead of being compared against a hash that hid a change.
    pub(crate) live_flags: Vec<(String, u64)>,
    /// Ids whose `received_at` equals the current `watermark`, captured
    /// on the last incremental poll. The incremental `FindItem`
    /// restriction is `>=` (so items sharing the boundary second are not
    /// missed), which means the boundary item(s) re-appear on every
    /// subsequent poll. Skipping ids in this set prevents a quiet folder
    /// from re-emitting its newest item as `Updated`+`Added` forever,
    /// while still admitting a genuinely new item that lands on the same
    /// boundary second. Additive (`serde(default)`); a v1 cursor without
    /// it just re-emits the boundary once, then converges.
    pub(crate) boundary_ids: Vec<String>,
    /// Whether the folder is in the over-cap additions-only degraded
    /// mode (deletion reconcile disabled). Distinct from "empty
    /// `live_ids`", which is ambiguous (an empty folder also has none).
    /// Tracking it explicitly lets the changes path warn only on the
    /// *transition* into degraded mode instead of re-warning on every
    /// hourly scan. Additive (`serde(default)` -> `false`).
    pub(crate) degraded: bool,
    /// Item-class local-names (`Task`, `PostItem`, ...) already surfaced
    /// in an unhandled-class `Warning` for this folder. Without this the
    /// same class re-warns on every poll (the operator sees identical
    /// noise hourly); recording the already-reported classes lets a poll
    /// warn only on NEWLY-seen classes. Both the incremental poll and the
    /// full scan contribute observed classes. Additive (`serde(default)`
    /// -> empty; a v1 cursor re-warns once, then converges).
    pub(crate) warned_classes: Vec<String>,
    /// Whether the tracked baseline has stood for everything the consumer
    /// was told since a rebaseline repair built it from a complete, fully
    /// settled and keyed keyset listing. Only such a cursor can end a live poll with a
    /// continuation certificate (`SyncEvent::CaughtUp`). Cleared for good,
    /// until the next repair, by anything that lets the baseline drop an id
    /// or a version the consumer holds: degrading over the cap, or a
    /// tracked row whose ChangeKey went unobserved. Additive
    /// (`serde(default)` -> `false`: an older cursor never certifies).
    pub(crate) continuous: bool,
}

/// The persisted shape of `PublicFolderCursor`.
///
/// The baseline (`live_ids` with its change keys and complete flag
/// observations) is written as ONE string in the `live_ids` field: a format
/// tag, then the base64 of a deflate stream of one record per id, in
/// `live_ids` order. Cursors written before it carry the three JSON vectors
/// instead (`live_ids` a list), and are read from them; a compressed
/// baseline beside a non-empty legacy vector is refused. Every decode
/// failure (unknown tag, bad base64, a stream that inflates past its bound,
/// carries data past its end or ends inside a record, a duplicate id, more
/// ids than the cap) is a `Decode` error, which recovers like any
/// undecodable cursor: a baseline is never read back as empty or partial
/// while the watermark and `continuous` would still stand, since that would
/// silently drop the deletions and edits of every id it lost.
mod public_folder_wire {
    use std::collections::{HashMap, HashSet};
    use std::io::{Read, Write};

    use base64::Engine;
    use serde::{Deserialize, Serialize};

    use super::{PUBLIC_FOLDER_LIVE_IDS_CAP, PublicFolderCursor, PublicFolderRouting};

    /// Tag of the one baseline format this build writes.
    const BASELINE_TAG: &str = "z1:";
    /// Ceiling on the inflated baseline. A real record is a few hundred
    /// bytes; this admits the cap with an order of magnitude to spare and
    /// stops a corrupt or hostile stream before it exhausts memory.
    const BASELINE_INFLATED_LIMIT: u64 = 512 * 1024 * 1024;
    const HAS_VERSION: u8 = 1;
    const HAS_FLAGS: u8 = 2;

    #[derive(Serialize, Deserialize)]
    pub(super) struct PublicFolderCursorWire {
        folder_id: String,
        routing: PublicFolderRouting,
        watermark: Option<String>,
        last_full_scan_at: Option<u64>,
        // The compressed baseline is written under the old `live_ids` name,
        // as a string where a build before it expects a list: an older
        // build handed this cursor (a rollback) fails to decode it and
        // reseeds, rather than reading an empty baseline beside a standing
        // watermark and continuity flag and losing every tracked deletion.
        #[serde(default)]
        live_ids: LiveIds,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        live_versions: Vec<(String, String)>,
        // A cursor written before flag observations had to be complete kept
        // them under `live_flags`; that name is not read, so its tracked
        // items read as unknown and are refreshed once.
        #[serde(default, rename = "known_flags", skip_serializing_if = "Vec::is_empty")]
        live_flags: Vec<(String, u64)>,
        #[serde(default)]
        boundary_ids: Vec<String>,
        #[serde(default)]
        degraded: bool,
        #[serde(default)]
        warned_classes: Vec<String>,
        #[serde(default)]
        continuous: bool,
    }

    /// `live_ids` as persisted: the compressed baseline (current), or the
    /// id vector of a cursor written before it.
    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    pub(super) enum LiveIds {
        Baseline(String),
        Vector(Vec<String>),
    }

    impl Default for LiveIds {
        fn default() -> Self {
            Self::Vector(Vec::new())
        }
    }

    impl From<PublicFolderCursor> for PublicFolderCursorWire {
        fn from(pf: PublicFolderCursor) -> Self {
            let live_ids = LiveIds::Baseline(encode_baseline(
                &pf.live_ids,
                &pf.live_versions,
                &pf.live_flags,
            ));
            Self {
                folder_id: pf.folder_id,
                routing: pf.routing,
                watermark: pf.watermark,
                last_full_scan_at: pf.last_full_scan_at,
                live_ids,
                live_versions: Vec::new(),
                live_flags: Vec::new(),
                boundary_ids: pf.boundary_ids,
                degraded: pf.degraded,
                warned_classes: pf.warned_classes,
                continuous: pf.continuous,
            }
        }
    }

    impl TryFrom<PublicFolderCursorWire> for PublicFolderCursor {
        type Error = String;

        fn try_from(wire: PublicFolderCursorWire) -> Result<Self, String> {
            let (live_ids, live_versions, live_flags) = match wire.live_ids {
                LiveIds::Baseline(blob) => {
                    if !wire.live_versions.is_empty() || !wire.live_flags.is_empty() {
                        return Err("public-folder cursor carries two baselines".into());
                    }
                    decode_baseline(&blob)?
                }
                LiveIds::Vector(ids) => (ids, wire.live_versions, wire.live_flags),
            };
            Ok(Self {
                folder_id: wire.folder_id,
                routing: wire.routing,
                watermark: wire.watermark,
                last_full_scan_at: wire.last_full_scan_at,
                live_ids,
                live_versions,
                live_flags,
                boundary_ids: wire.boundary_ids,
                degraded: wire.degraded,
                warned_classes: wire.warned_classes,
                continuous: wire.continuous,
            })
        }
    }

    fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
        // An EWS id or key is far below 4 GiB; saturate rather than panic,
        // and the decoder refuses the mismatch.
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
    }

    /// One record per id, in `live_ids` order: the id, a presence byte, the
    /// change key when known, the complete flag observation when known. An
    /// observation for an id outside `live_ids` is not written (the baseline
    /// never holds one: `capped_baseline` filters both maps to the ids). A
    /// repeated observation of one id keeps the last, as every reader of the
    /// vectors does.
    pub(super) fn encode_baseline(
        ids: &[String],
        versions: &[(String, String)],
        flags: &[(String, u64)],
    ) -> String {
        let versions: HashMap<&str, &str> = versions
            .iter()
            .map(|(id, key)| (id.as_str(), key.as_str()))
            .collect();
        let flags: HashMap<&str, u64> = flags
            .iter()
            .map(|(id, hash)| (id.as_str(), *hash))
            .collect();
        let mut raw = Vec::new();
        for id in ids {
            put_bytes(&mut raw, id.as_bytes());
            let version = versions.get(id.as_str());
            let flag = flags.get(id.as_str());
            let mut presence = 0u8;
            if version.is_some() {
                presence |= HAS_VERSION;
            }
            if flag.is_some() {
                presence |= HAS_FLAGS;
            }
            raw.push(presence);
            if let Some(version) = version {
                put_bytes(&mut raw, version.as_bytes());
            }
            if let Some(flag) = flag {
                raw.extend_from_slice(&flag.to_le_bytes());
            }
        }
        let mut encoder =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        // Writing into a Vec cannot fail.
        let compressed = encoder
            .write_all(&raw)
            .and_then(|()| encoder.finish())
            .unwrap_or_default();
        format!(
            "{BASELINE_TAG}{}",
            base64::engine::general_purpose::STANDARD_NO_PAD.encode(compressed)
        )
    }

    struct Records<'a> {
        raw: &'a [u8],
    }

    impl<'a> Records<'a> {
        fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
            if self.raw.len() < len {
                return Err("public-folder baseline ends inside a record".into());
            }
            let (head, tail) = self.raw.split_at(len);
            self.raw = tail;
            Ok(head)
        }

        fn text(&mut self) -> Result<String, String> {
            let len = self.take(4)?;
            let len = u32::from_le_bytes([len[0], len[1], len[2], len[3]]);
            let len = usize::try_from(len).map_err(|_| "record length overflow".to_string())?;
            String::from_utf8(self.take(len)?.to_vec())
                .map_err(|_| "public-folder baseline holds a non-UTF-8 id".to_string())
        }
    }

    pub(super) type Baseline = (Vec<String>, Vec<(String, String)>, Vec<(String, u64)>);

    pub(super) fn decode_baseline(blob: &str) -> Result<Baseline, String> {
        let body = blob
            .strip_prefix(BASELINE_TAG)
            .ok_or_else(|| "unknown public-folder baseline format".to_string())?;
        let compressed = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(body)
            .map_err(|error| format!("public-folder baseline is not base64: {error}"))?;
        let mut raw = Vec::new();
        let mut decoder = flate2::bufread::DeflateDecoder::new(compressed.as_slice());
        (&mut decoder)
            .take(BASELINE_INFLATED_LIMIT + 1)
            .read_to_end(&mut raw)
            .map_err(|error| format!("public-folder baseline does not inflate: {error}"))?;
        if u64::try_from(raw.len()).unwrap_or(u64::MAX) > BASELINE_INFLATED_LIMIT {
            return Err("public-folder baseline inflates past its bound".into());
        }
        // The deflate stream ends where its final block says; bytes after it
        // (a second stream appended, say) would be records this decoder
        // never reads, and dropping them would lose tracked ids.
        if !decoder.into_inner().is_empty() {
            return Err("public-folder baseline carries data past its stream".into());
        }
        let mut records = Records { raw: &raw };
        let mut ids = Vec::new();
        let mut versions = Vec::new();
        let mut flags = Vec::new();
        let mut seen = HashSet::new();
        while !records.raw.is_empty() {
            let id = records.text()?;
            if !seen.insert(id.clone()) {
                return Err("public-folder baseline repeats an id".into());
            }
            if seen.len() > PUBLIC_FOLDER_LIVE_IDS_CAP {
                return Err("public-folder baseline holds more ids than the cap".into());
            }
            let presence = records.take(1)?[0];
            if presence & !(HAS_VERSION | HAS_FLAGS) != 0 {
                return Err("public-folder baseline record has unknown fields".into());
            }
            if presence & HAS_VERSION != 0 {
                versions.push((id.clone(), records.text()?));
            }
            if presence & HAS_FLAGS != 0 {
                let bytes = records.take(8)?;
                let mut hash = [0u8; 8];
                hash.copy_from_slice(bytes);
                flags.push((id.clone(), u64::from_le_bytes(hash)));
            }
            ids.push(id);
        }
        Ok((ids, versions, flags))
    }
}

/// Public-folder EWS routing context. Carried in the cursor so the
/// hierarchy/content mailbox pair survives a cold resume. Mirrors the
/// `X-AnchorMailbox` / `X-PublicFolderMailbox` routing pair EWS expects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PublicFolderRouting {
    /// `X-AnchorMailbox` value: the content mailbox SMTP for content
    /// ops, the hierarchy mailbox for hierarchy (FindFolder) ops.
    pub(crate) anchor_mailbox: String,
    /// `X-PublicFolderMailbox` value: the content mailbox (content ops)
    /// or the hierarchy server (hierarchy ops). `None` when unset.
    pub(crate) public_folder_mailbox: Option<String>,
}

impl PublicFolderRouting {
    /// Materialize the EWS routing headers for a request against this
    /// public folder. Owned->owned clone of both fields.
    pub(crate) fn headers(&self) -> crate::ews::EwsHeaders {
        crate::ews::EwsHeaders {
            anchor_mailbox: Some(self.anchor_mailbox.clone()),
            public_folder_mailbox: self.public_folder_mailbox.clone(),
        }
    }
}

/// Apply the live-id cap: returns the scan set when at/below `cap`, or
/// `None` (degrade to additions-only, store no snapshot) when above it.
/// Pure so the cap decision is unit-pinnable.
pub(crate) fn cap_live_ids(ids: Vec<String>, cap: usize) -> Option<Vec<String>> {
    if ids.len() > cap { None } else { Some(ids) }
}

// Graph delta cursors need their nextLink plus last id inside the shared opaque progress bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct GraphPageMarker {
    pub(crate) next_link: String,
    /// Projected Graph object id, including the same calendar/contact/shared
    /// mailbox encoding inventory and changes expose. Diagnostic only; resume
    /// follows `next_link` and does not read this field.
    pub(crate) last_seen_id: Option<String>,
}

// Keep persisted collection identity cross-checked against the outer scope:
// deriving it only from the scope would relabel an opaque delta link if a row
// were attached to the wrong collection. Only a calendar collection can carry
// a window bound.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum GraphDeltaCollection {
    Messages {
        folder_id: String,
    },
    Events {
        calendar_id: String,
        window_end: Option<i64>,
    },
    Contacts {
        folder_id: String,
    },
}

// Each persisted state carries only the progress that stream can consume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum GraphCursorPayload {
    Delta {
        collection: GraphDeltaCollection,
        delta_link: String,
        advanced_through: Option<GraphPageMarker>,
    },
    InventoryPage {
        collection: GraphDeltaCollection,
        marker: GraphPageMarker,
    },
    PublicFolder(Box<PublicFolderCursor>),
}

/// Re-admit a persisted resume link (a delta link or a page marker's next
/// link) onto the resuming client's api-base.
///
/// Persisted links are the consumer's durable state: serde reads them back
/// as plain text, because the origin they must match belongs to the client,
/// not to the bytes. Every link this crate persists is an admitted absolute
/// server link, so anything else - an empty link, a path, another origin -
/// is a cursor this crate did not produce, refused before any request as
/// `Decode` (`SyncState(SchemaIncompatible)`, which reseeds the scope).
/// Following it instead would send the account bearer wherever it names.
pub(crate) fn admit_resume_url(
    client: &crate::client::GraphClient,
    link: &str,
) -> Result<AdmittedUrl, CursorError> {
    if reqwest::Url::parse(link).is_err() {
        return Err(CursorError::Decode(
            "persisted resume link is not an absolute URL".to_string(),
        ));
    }
    client
        .admit_target(link)
        .map_err(|refusal| CursorError::Decode(format!("persisted resume link {refusal}")))
}

impl GraphCursorPayload {
    pub(crate) fn new(
        kind: GraphCursorKind,
        delta_link: &AdmittedUrl,
        advanced_through: Option<GraphPageMarker>,
    ) -> Self {
        let collection = match Self::collection_for_kind(kind) {
            Ok(collection) => collection,
            Err(pf) => return Self::PublicFolder(pf),
        };
        Self::Delta {
            collection,
            delta_link: delta_link.as_str().to_string(),
            advanced_through,
        }
    }

    pub(crate) fn with_calendar_window_end_option(mut self, end: Option<i64>) -> Self {
        if let Self::Delta {
            collection: GraphDeltaCollection::Events { window_end, .. },
            ..
        }
        | Self::InventoryPage {
            collection: GraphDeltaCollection::Events { window_end, .. },
            ..
        } = &mut self
        {
            *window_end = end;
        }
        self
    }

    fn collection_for_kind(
        kind: GraphCursorKind,
    ) -> Result<GraphDeltaCollection, Box<PublicFolderCursor>> {
        Ok(match kind {
            GraphCursorKind::Messages { folder_id } => GraphDeltaCollection::Messages { folder_id },
            GraphCursorKind::Events { calendar_id } => GraphDeltaCollection::Events {
                calendar_id,
                window_end: None,
            },
            GraphCursorKind::Contacts { folder_id } => GraphDeltaCollection::Contacts { folder_id },
            GraphCursorKind::PublicFolder(pf) => return Err(pf),
        })
    }

    pub(crate) fn inventory_page(
        kind: GraphCursorKind,
        marker: GraphPageMarker,
        calendar_window_end: Option<i64>,
    ) -> Self {
        let collection = match Self::collection_for_kind(kind) {
            Ok(collection) => collection,
            Err(pf) => return Self::PublicFolder(pf),
        };
        Self::InventoryPage { collection, marker }
            .with_calendar_window_end_option(calendar_window_end)
    }

    pub(crate) fn public_folder(cursor: PublicFolderCursor) -> Self {
        Self::PublicFolder(Box::new(cursor))
    }

    pub(crate) fn kind(&self) -> GraphCursorKind {
        let collection = match self {
            Self::Delta { collection, .. } | Self::InventoryPage { collection, .. } => collection,
            Self::PublicFolder(pf) => return GraphCursorKind::PublicFolder(pf.clone()),
        };
        match collection {
            GraphDeltaCollection::Messages { folder_id } => GraphCursorKind::Messages {
                folder_id: folder_id.clone(),
            },
            GraphDeltaCollection::Events { calendar_id, .. } => GraphCursorKind::Events {
                calendar_id: calendar_id.clone(),
            },
            GraphDeltaCollection::Contacts { folder_id } => GraphCursorKind::Contacts {
                folder_id: folder_id.clone(),
            },
        }
    }

    pub(crate) fn inventory_in_progress(&self) -> bool {
        matches!(self, Self::InventoryPage { .. })
    }

    pub(crate) fn calendar_window_end(&self) -> Option<i64> {
        match self {
            Self::Delta {
                collection: GraphDeltaCollection::Events { window_end, .. },
                ..
            }
            | Self::InventoryPage {
                collection: GraphDeltaCollection::Events { window_end, .. },
                ..
            } => *window_end,
            _ => None,
        }
    }

    pub(crate) fn advanced_through(&self) -> Option<&GraphPageMarker> {
        match self {
            Self::Delta {
                advanced_through, ..
            } => advanced_through.as_ref(),
            Self::InventoryPage { marker, .. } => Some(marker),
            Self::PublicFolder(_) => None,
        }
    }

    pub(crate) fn set_marker(
        &mut self,
        marker: Option<GraphPageMarker>,
    ) -> Result<(), CursorError> {
        match self {
            Self::Delta {
                advanced_through, ..
            } => *advanced_through = marker,
            Self::InventoryPage {
                marker: current, ..
            } => *current = marker.ok_or(CursorError::InventoryInProgress)?,
            Self::PublicFolder(_) => {}
        }
        Ok(())
    }

    pub(crate) fn set_delta_link(&mut self, link: String) {
        if let Self::Delta {
            delta_link,
            advanced_through,
            ..
        } = self
        {
            *delta_link = link;
            *advanced_through = None;
        }
    }

    pub(crate) fn resume_url(&self) -> Option<&str> {
        match self {
            Self::Delta {
                delta_link,
                advanced_through,
                ..
            } => Some(
                advanced_through
                    .as_ref()
                    .map_or(delta_link.as_str(), |marker| marker.next_link.as_str()),
            ),
            Self::InventoryPage { marker, .. } => Some(&marker.next_link),
            Self::PublicFolder(_) => None,
        }
    }
}

#[cfg(test)]
pub(crate) fn kind_for_scope(scope: &CursorScope) -> Result<GraphCursorKind, CursorError> {
    super::scope::GraphScope::parse(scope)?.kind()
}

#[cfg(test)]
pub(crate) fn scope_for_kind(kind: &GraphCursorKind) -> CursorScope {
    match kind {
        GraphCursorKind::Messages { folder_id } => CursorScope::FolderType {
            folder: FolderId(folder_id.clone()),
            ty: ObjectType::Email,
        },
        GraphCursorKind::Events { calendar_id } => CursorScope::FolderType {
            folder: FolderId(calendar_id.clone()),
            ty: ObjectType::CalendarEvent,
        },
        GraphCursorKind::Contacts { folder_id } => CursorScope::FolderType {
            folder: FolderId(folder_id.clone()),
            ty: ObjectType::Contact,
        },
        GraphCursorKind::PublicFolder(pf) => {
            CursorScope::Folder(super::foreign::public_folder_id(&pf.folder_id))
        }
    }
}

pub(crate) fn encode_cursor(
    scope: CursorScope,
    payload: GraphCursorPayload,
) -> Result<ChangeCursor, CursorError> {
    let progress = payload
        .advanced_through()
        .map(encode_page_marker)
        .transpose()?;
    let bytes =
        serde_json::to_vec(&payload).map_err(|error| CursorError::Encode(error.to_string()))?;
    Ok(ChangeCursor {
        scope,
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Graph,
            envelope_version: bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
            bytes,
        },
        advanced_through: progress,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(CHANGE_CURSOR_ENVELOPE_VERSION),
    })
}

pub(crate) fn decode_cursor(cursor: &ChangeCursor) -> Result<GraphCursorPayload, CursorError> {
    let bytes = cursor
        .server_state
        .open(
            ProtocolKind::Graph,
            bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
        )
        .map_err(|fault| match fault {
            bifrost_types::CursorDecodeFault::ProtocolMismatch => CursorError::ProtocolMismatch,
            bifrost_types::CursorDecodeFault::FutureVersion => CursorError::EnvelopeUnknown,
            _ => CursorError::SchemaIncompatible,
        })?;

    let mut payload: GraphCursorPayload =
        serde_json::from_slice(bytes).map_err(|error| CursorError::Decode(error.to_string()))?;
    // The outer `ChangeCursor::advanced_through` is the single source of
    // truth for page progress, in BOTH directions: the engine persists it
    // separately from the opaque payload bytes and may have acked a later
    // page than the bytes recorded, so it overrides; and it may equally have
    // acked no page at all, so its absence must clear the payload's copy
    // rather than let a marker the engine never acknowledged pick the resume
    // URL. Overriding on presence but deferring on absence made one field
    // have two sources with a silent precedence rule; `encode_cursor` writes
    // both from the same value, so honoring the outer unconditionally loses
    // nothing.
    payload.set_marker(
        cursor
            .advanced_through
            .as_ref()
            .map(decode_page_marker)
            .transpose()?,
    )?;
    Ok(payload)
}

pub(crate) fn encode_page_marker(
    marker: &GraphPageMarker,
) -> Result<OpaqueProgressBytes, CursorError> {
    serde_json::to_vec(marker)
        .map(OpaqueProgressBytes)
        .map_err(|error| CursorError::Encode(error.to_string()))
}

pub(crate) fn decode_page_marker(
    progress: &OpaqueProgressBytes,
) -> Result<GraphPageMarker, CursorError> {
    serde_json::from_slice(&progress.0).map_err(|error| CursorError::Decode(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_v5_cursor_requires_reseed() {
        let mut cursor = encode_cursor(
            CursorScope::Folder(FolderId("pf".to_string())),
            GraphCursorPayload::public_folder(public_folder_cursor()),
        )
        .expect("encode");
        cursor.server_state.envelope_version = bifrost_types::PayloadVersion::new(5);
        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::SchemaIncompatible)
        ));
    }

    #[test]
    fn graph_cursor_round_trips() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let marker = GraphPageMarker {
            next_link: "https://graph.microsoft.com/v1.0/next".to_string(),
            last_seen_id: Some("m1".to_string()),
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            Some(marker.clone()),
        );

        let cursor = encode_cursor(scope.clone(), payload).expect("cursor should encode");
        assert_eq!(cursor.scope, scope);
        assert_eq!(cursor.server_state.protocol, ProtocolKind::Graph);
        assert_eq!(
            cursor.server_state.envelope_version.get(),
            GRAPH_CURSOR_ENVELOPE_VERSION
        );

        let decoded = decode_cursor(&cursor).expect("cursor should decode");
        assert_eq!(decoded.advanced_through(), Some(&marker));
        assert_eq!(
            decoded.resume_url(),
            Some("https://graph.microsoft.com/v1.0/next")
        );
    }

    #[test]
    fn rejects_other_protocol_cursor() {
        let cursor = ChangeCursor {
            scope: CursorScope::Account,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Gmail,
                envelope_version: bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
                bytes: Vec::new(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::ProtocolMismatch)
        ));
    }

    #[test]
    fn rejects_future_envelope_version() {
        let cursor = ChangeCursor {
            scope: CursorScope::Account,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Graph,
                envelope_version: bifrost_types::PayloadVersion::new(
                    GRAPH_CURSOR_ENVELOPE_VERSION + 1,
                ),
                bytes: b"{}".to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::EnvelopeUnknown)
        ));
    }

    #[test]
    fn rejects_past_envelope_version_as_schema_incompatible() {
        let cursor = ChangeCursor {
            scope: CursorScope::Account,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Graph,
                envelope_version: bifrost_types::PayloadVersion::new(0),
                bytes: b"{}".to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::SchemaIncompatible)
        ));
    }

    #[test]
    fn rejects_truncated_payload_bytes() {
        let cursor = ChangeCursor {
            scope: CursorScope::Account,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Graph,
                envelope_version: bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
                bytes: b"{not-json".to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::Decode(_))
        ));
    }

    #[test]
    fn rejects_truncated_progress_bytes() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        let cursor = ChangeCursor {
            scope: scope.clone(),
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Graph,
                envelope_version: bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
                bytes: serde_json::to_vec(&payload).expect("serialize"),
            },
            advanced_through: Some(OpaqueProgressBytes(b"{nope".to_vec())),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        assert!(matches!(
            decode_cursor(&cursor),
            Err(CursorError::Decode(_))
        ));
    }

    #[test]
    fn kind_for_scope_rejects_unsupported_object_type() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Mailbox,
        };
        assert!(matches!(
            kind_for_scope(&scope),
            Err(CursorError::Unsupported)
        ));
    }

    #[test]
    fn kind_for_scope_rejects_non_folder_type_scope() {
        assert!(matches!(
            kind_for_scope(&CursorScope::Account),
            Err(CursorError::Unsupported)
        ));
    }

    fn public_folder_cursor() -> PublicFolderCursor {
        PublicFolderCursor {
            folder_id: "AAMkPF=".to_string(),
            routing: PublicFolderRouting {
                anchor_mailbox: "content@contoso.com".to_string(),
                public_folder_mailbox: Some("pf@contoso.com".to_string()),
            },
            watermark: Some("2026-03-01T10:00:00Z".to_string()),
            last_full_scan_at: Some(1_700_000_000),
            live_ids: vec!["a".to_string(), "b".to_string()],
            live_versions: Vec::new(),
            live_flags: Vec::new(),
            boundary_ids: vec!["b".to_string()],
            degraded: false,
            warned_classes: vec!["Task".to_string()],
            continuous: false,
        }
    }

    /// A cursor written as JSON vectors, before the compressed baseline,
    /// still reads: its `known_flags` as complete observations. One written
    /// before flag observations had to be complete carries them under
    /// `live_flags`; those hashes could stand for a missing read bit, so
    /// they are not read back as evidence.
    #[test]
    fn legacy_public_folder_vectors_still_read() {
        let mut json = serde_json::to_value(public_folder_cursor()).expect("serialize");
        let object = json.as_object_mut().expect("object");
        object.insert("live_ids".into(), serde_json::json!(["a", "b"]));
        object.insert("live_versions".into(), serde_json::json!([["a", "ck-a"]]));
        object.insert("known_flags".into(), serde_json::json!([["a", 7]]));
        let vectors: PublicFolderCursor = serde_json::from_value(json.clone()).expect("decode");
        assert_eq!(vectors.live_ids, ["a", "b"]);
        assert_eq!(
            vectors.live_versions,
            [("a".to_string(), "ck-a".to_string())]
        );
        assert_eq!(vectors.live_flags, [("a".to_string(), 7)]);

        let object = json.as_object_mut().expect("object");
        let flags = object.remove("known_flags").expect("field");
        object.insert("live_flags".to_string(), flags);
        let legacy: PublicFolderCursor = serde_json::from_value(json).expect("decode legacy");
        assert!(legacy.live_flags.is_empty());
        assert_eq!(legacy.live_ids, ["a", "b"]);
    }

    /// The baseline is written as one compressed record per id, never as
    /// the JSON vectors, and reads back exactly: ids in order, change keys
    /// and complete flag observations where known, unknown where not.
    #[test]
    fn the_public_folder_baseline_round_trips_compressed() {
        let mut pf = public_folder_cursor();
        pf.live_ids = vec!["a".into(), "b".into(), "c".into()];
        pf.live_versions = vec![("a".into(), "ck-a".into()), ("c".into(), "ck-c".into())];
        pf.live_flags = vec![("b".into(), u64::MAX), ("c".into(), 7)];
        let json = serde_json::to_value(&pf).expect("serialize");
        assert!(json.get("live_versions").is_none(), "{json}");
        assert!(json.get("known_flags").is_none(), "{json}");
        // A string where an older build expects a list, so a rollback
        // refuses the cursor instead of reading an empty baseline.
        assert!(json["live_ids"].as_str().expect("blob").starts_with("z1:"));
        let round: PublicFolderCursor = serde_json::from_value(json.clone()).expect("decode");
        assert_eq!(round, pf);

        #[derive(serde::Deserialize)]
        #[allow(dead_code)]
        struct OlderBuild {
            #[serde(default)]
            live_ids: Vec<String>,
        }
        assert!(serde_json::from_value::<OlderBuild>(json).is_err());
    }

    /// At scale the compressed baseline is a fraction of the JSON vectors:
    /// EWS ids of one folder share long prefixes. A folder of a hundred
    /// thousand posts fits the cap, and its cursor stays a few megabytes.
    #[test]
    fn a_baseline_at_the_cap_compresses_well_below_the_json_vectors() {
        let prefix = "AAMkADk0ZWI4YjI1LTEzYjMtNDcyOC1hNWU1LTkzYjlkNzA5MmFiMgBGAAAAAAC";
        let ids: Vec<String> = (0..PUBLIC_FOLDER_LIVE_IDS_CAP)
            .map(|n| format!("{prefix}{n:012}AAA="))
            .collect();
        let versions: Vec<(String, String)> = ids
            .iter()
            .enumerate()
            .map(|(n, id)| (id.clone(), format!("CQAAABYAAAB{n:010}AAA")))
            .collect();
        let flags: Vec<(String, u64)> = ids.iter().map(|id| (id.clone(), 0x5eed)).collect();
        let blob = public_folder_wire::encode_baseline(&ids, &versions, &flags);
        let vectors = serde_json::to_vec(&(&ids, &versions, &flags)).expect("json");
        assert!(
            blob.len() * 4 < vectors.len(),
            "compressed {} vs json {}",
            blob.len(),
            vectors.len()
        );
        let (round_ids, round_versions, round_flags) =
            public_folder_wire::decode_baseline(&blob).expect("decode");
        assert_eq!(round_ids, ids);
        assert_eq!(round_versions, versions);
        assert_eq!(round_flags, flags);
    }

    /// A baseline that does not decode fails closed as `Decode` (the scope
    /// reseeds) rather than reading back empty or partial while the
    /// watermark and continuity stand: an unknown tag, bad base64, a stream
    /// cut inside a record, a repeated id, and a cursor naming both forms.
    #[test]
    fn a_damaged_public_folder_baseline_fails_closed() {
        let good = public_folder_wire::encode_baseline(
            &["a".to_string(), "b".to_string()],
            &[("a".to_string(), "ck-a".to_string())],
            &[],
        );
        let repeated =
            public_folder_wire::encode_baseline(&["a".to_string(), "a".to_string()], &[], &[]);
        let truncated = {
            use base64::Engine;
            use std::io::Write;
            let raw = [1u8, 0, 0, 0, b'a', 0, 9, 0];
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(&raw).unwrap();
            format!(
                "z1:{}",
                base64::engine::general_purpose::STANDARD_NO_PAD.encode(encoder.finish().unwrap())
            )
        };
        let trailing = {
            use base64::Engine;
            use std::io::Write;
            let stream = |raw: &[u8]| {
                let mut encoder =
                    flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(raw).unwrap();
                encoder.finish().unwrap()
            };
            let mut both = stream(&[1, 0, 0, 0, b'a', 0]);
            both.extend(stream(&[1, 0, 0, 0, b'b', 0]));
            format!(
                "z1:{}",
                base64::engine::general_purpose::STANDARD_NO_PAD.encode(both)
            )
        };
        let template = serde_json::to_value(public_folder_cursor()).expect("serialize");
        for (label, blob) in [
            ("tag", good.replacen("z1:", "z9:", 1)),
            ("base64", "z1:!!!".to_string()),
            ("truncated", truncated),
            ("repeated", repeated),
            ("trailing", trailing),
            // No stream at all: not even the end marker an empty baseline
            // is written with.
            ("empty", "z1:".to_string()),
            ("cut", good[..good.len() - 4].to_string()),
        ] {
            let mut json = template.clone();
            json["live_ids"] = serde_json::json!(blob);
            assert!(
                serde_json::from_value::<PublicFolderCursor>(json.clone()).is_err(),
                "{label}"
            );
            let cursor = ChangeCursor {
                scope: CursorScope::Folder(FolderId("x".into())),
                server_state: OpaqueChangeState {
                    protocol: ProtocolKind::Graph,
                    envelope_version: bifrost_types::PayloadVersion::new(
                        GRAPH_CURSOR_ENVELOPE_VERSION,
                    ),
                    bytes: serde_json::to_vec(&serde_json::json!({ "PublicFolder": json }))
                        .unwrap(),
                },
                advanced_through: None,
                envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                    CHANGE_CURSOR_ENVELOPE_VERSION,
                ),
            };
            assert!(
                matches!(decode_cursor(&cursor), Err(CursorError::Decode(_))),
                "{label}"
            );
        }
        let mut both = template;
        both["live_ids"] = serde_json::json!(good);
        both["live_versions"] = serde_json::json!([["a", "ck-a"]]);
        assert!(serde_json::from_value::<PublicFolderCursor>(both).is_err());
    }

    #[test]
    fn public_folder_cursor_round_trips() {
        let pf = public_folder_cursor();
        let scope = CursorScope::Folder(super::super::foreign::public_folder_id(&pf.folder_id));
        let payload = GraphCursorPayload::public_folder(pf.clone());

        let cursor = encode_cursor(scope.clone(), payload).expect("encode");
        assert_eq!(cursor.scope, scope);
        assert_eq!(cursor.server_state.protocol, ProtocolKind::Graph);
        assert_eq!(
            cursor.server_state.envelope_version.get(),
            GRAPH_CURSOR_ENVELOPE_VERSION
        );

        let decoded = decode_cursor(&cursor).expect("decode");
        match decoded.kind() {
            GraphCursorKind::PublicFolder(got) => assert_eq!(*got, pf),
            other => panic!("expected PublicFolder kind, got {other:?}"),
        }
        // `scope_for_kind` round-trips the tagged folder scope.
        let kind = GraphCursorKind::PublicFolder(Box::new(pf.clone()));
        assert_eq!(scope_for_kind(&kind), scope);
    }

    #[test]
    fn old_message_cursor_still_decodes_after_public_folder_variant() {
        // A `Messages` cursor encoded with the same envelope version
        // still decodes unchanged - proof the additive `PublicFolder`
        // variant did not break the existing kinds (no version bump).
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        let cursor = encode_cursor(scope, payload).expect("encode");
        let decoded = decode_cursor(&cursor).expect("decode");
        assert!(matches!(decoded.kind(), GraphCursorKind::Messages { .. }));
    }

    #[test]
    fn progress_bytes_win_over_the_page_marker_serialized_in_the_payload() {
        // The engine persists `ChangeCursor::advanced_through` separately
        // from the opaque payload bytes and may ack a later page than the
        // bytes recorded. `decode_cursor` therefore lets the outer progress
        // override the inner marker, so a resume follows the checkpoint the
        // engine actually acknowledged.
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let stale = GraphPageMarker {
            next_link: "https://graph.microsoft.com/v1.0/page-1".to_string(),
            last_seen_id: Some("m1".to_string()),
        };
        let acked = GraphPageMarker {
            next_link: "https://graph.microsoft.com/v1.0/page-9".to_string(),
            last_seen_id: Some("m9".to_string()),
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            Some(stale),
        );
        let mut cursor = encode_cursor(scope, payload).expect("encode");
        cursor.advanced_through = Some(encode_page_marker(&acked).expect("encode marker"));

        let decoded = decode_cursor(&cursor).expect("decode");
        assert_eq!(decoded.advanced_through(), Some(&acked));
        assert_eq!(
            decoded.resume_url(),
            Some("https://graph.microsoft.com/v1.0/page-9")
        );
    }

    /// The other half of the same rule: the outer progress is authoritative
    /// when ABSENT too. A payload marker the engine never acknowledged must
    /// not survive to pick the resume URL, or the field has two sources with
    /// a silent precedence between them.
    #[test]
    fn an_absent_outer_progress_clears_the_payload_marker() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let unacked = GraphPageMarker {
            next_link: "https://graph.microsoft.com/v1.0/page-1".to_string(),
            last_seen_id: Some("m1".to_string()),
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            Some(unacked),
        );
        let mut cursor = encode_cursor(scope, payload).expect("encode");
        cursor.advanced_through = None;

        let decoded = decode_cursor(&cursor).expect("decode");
        assert_eq!(decoded.advanced_through(), None);
        assert_eq!(
            decoded.resume_url(),
            Some("https://graph.microsoft.com/v1.0/delta")
        );
    }

    #[test]
    fn resume_url_falls_back_to_the_delta_link_without_a_marker() {
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        assert_eq!(
            payload.resume_url(),
            Some("https://graph.microsoft.com/v1.0/delta")
        );
    }

    #[test]
    fn encode_does_not_cross_check_the_scope_against_the_payload_kind() {
        // The scope/kind agreement guard lives in
        // `GraphScope::matches_payload`, asserted by the changes door,
        // NOT in the codec. Pin the split so a future reader does not
        // assume `decode_cursor` alone is enough to trust a stored cursor:
        // a persisted cursor whose bytes name a different collection than
        // its scope decodes cleanly here and is rejected one layer up.
        let email_scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let contact_scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Contact,
        };
        let payload = GraphCursorPayload::new(
            kind_for_scope(&contact_scope).expect("contact scope maps"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        let cursor = encode_cursor(email_scope.clone(), payload).expect("encode");
        assert_eq!(cursor.scope, email_scope);

        let decoded = decode_cursor(&cursor).expect("codec accepts the mismatch");
        assert!(matches!(decoded.kind(), GraphCursorKind::Contacts { .. }));
        assert_ne!(scope_for_kind(&decoded.kind()), email_scope);
    }

    #[test]
    fn an_empty_delta_link_survives_the_round_trip() {
        // Nothing in the codec rejects a delta-less delta cursor. It is
        // reachable only from a corrupted or hand-written cursor, and the
        // resume refuses it before any request (`admit_resume_url`), so this
        // pins only that the codec itself stays permissive, not that empty
        // is meaningful.
        let scope = CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        };
        let mut payload = GraphCursorPayload::new(
            kind_for_scope(&scope).expect("scope should map"),
            &AdmittedUrl::for_tests("https://graph.microsoft.com/v1.0/delta"),
            None,
        );
        payload.set_delta_link(String::new());
        let cursor = encode_cursor(scope, payload).expect("encode");
        let decoded = decode_cursor(&cursor).expect("decode");
        assert_eq!(decoded.resume_url(), Some(""));
    }

    #[test]
    fn public_folder_state_has_no_delta_fields() {
        // The payload IS the sync state for a public folder; the
        // delta-specific fields must stay empty so no code path mistakes it
        // for a server-issued cursor.
        let payload = GraphCursorPayload::public_folder(public_folder_cursor());
        assert!(matches!(payload, GraphCursorPayload::PublicFolder(_)));
        assert!(payload.advanced_through().is_none());
        assert_eq!(payload.resume_url(), None);
    }

    #[test]
    fn a_public_folder_state_without_additive_fields_decodes() {
        // `boundary_ids` / `degraded` / `warned_classes` / `live_ids` are
        // all `serde(default)` additions within the current envelope.
        let bytes = serde_json::to_vec(&serde_json::json!({
            "PublicFolder": {
                    "folder_id": "AAMkPF=",
                    "routing": {
                        "anchor_mailbox": "content@contoso.com",
                        "public_folder_mailbox": null
                    },
                    "watermark": "2026-03-01T10:00:00Z",
                    "last_full_scan_at": null
            }
        }))
        .expect("serialize legacy payload");
        let cursor = ChangeCursor {
            scope: CursorScope::Folder(FolderId("AAMkPF=".to_string())),
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Graph,
                envelope_version: bifrost_types::PayloadVersion::new(GRAPH_CURSOR_ENVELOPE_VERSION),
                bytes,
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                CHANGE_CURSOR_ENVELOPE_VERSION,
            ),
        };

        let decoded = decode_cursor(&cursor).expect("legacy public-folder cursor decodes");
        match decoded.kind() {
            GraphCursorKind::PublicFolder(pf) => {
                assert!(pf.live_ids.is_empty());
                assert!(pf.boundary_ids.is_empty());
                assert!(pf.warned_classes.is_empty());
                assert!(!pf.degraded);
                assert_eq!(pf.routing.public_folder_mailbox, None);
            }
            other => panic!("expected PublicFolder, got {other:?}"),
        }
    }

    #[test]
    fn live_ids_capped_degrades_to_additions_only() {
        let under: Vec<String> = (0..3).map(|i| i.to_string()).collect();
        assert_eq!(cap_live_ids(under.clone(), 3), Some(under));

        let over: Vec<String> = (0..5).map(|i| i.to_string()).collect();
        assert_eq!(cap_live_ids(over, 3), None);
    }
}
