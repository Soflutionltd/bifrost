#[cfg(test)]
use bifrost_types::AccountErrorKind;
use bifrost_types::{
    AccountError, AccountOperation, ChangeCursor, CursorScope, ObjectId, OpaqueChangeState,
    ProtocolKind, ThreadId,
};

pub(super) use super::error::malformed;
use super::error::schema_incompatible;

use crate::types::MailboxName;

use super::UidSet;

pub(crate) const ENVELOPE_VERSION: u32 = 1;
const MAGIC: &[u8; 8] = b"IMAPCUR1";

// protocol-specific: this is the IMAP payload carried inside OpaqueChangeState.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FolderCursor {
    QResync {
        uidvalidity: crate::types::UidValidity,
        modseq: crate::types::ModSeq,
        baseline: UidBaseline,
    },
    Condstore {
        uidvalidity: crate::types::UidValidity,
        modseq: crate::types::ModSeq,
        known_uids: UidSet,
    },
    Basic {
        uidvalidity: crate::types::UidValidity,
        uidnext: Option<crate::types::Uid>,
        known_uids: UidSet,
    },
    /// Basic repair keeps a membership baseline and owes one full flag
    /// invalidation, even if the process restarts before its first live poll.
    BasicRebase {
        uidvalidity: crate::types::UidValidity,
        known_uids: UidSet,
    },
    /// A baseline minted inside a retained selection of a folder whose UIDs
    /// are not sticky (`retained.rs`). Valid only while that selection lives:
    /// `generation` names it, and a changes poll redeems it there or asks for
    /// a restart. `flags` holds the canonical flag set last delivered for
    /// each UID (a known UID without one has had no FLAGS observed yet).
    /// `undelivered` holds the known UIDs whose membership was never
    /// delivered: the walk saw them but could not represent them (their
    /// FETCH row lacked FLAGS, or was missing), so the first poll that sees
    /// their FLAGS owes the consumer an `Added`, not an `Updated`.
    Held {
        generation: HeldGeneration,
        uidvalidity: crate::types::UidValidity,
        known_uids: UidSet,
        flags: std::collections::BTreeMap<u32, Vec<String>>,
        undelivered: UidSet,
    },
}

/// The client-minted generation of one retained selection: 128 random bits,
/// never zero, never reused by construction (an account reopen or a process
/// restart draws again). It is carried in every id and cursor the selection
/// publishes, and it alone decides which selection may redeem them; the wire
/// UIDVALIDITY is checked separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct HeldGeneration(std::num::NonZeroU128);

impl HeldGeneration {
    pub(crate) fn random() -> Self {
        loop {
            let mut bytes = [0u8; 16];
            getrandom::fill(&mut bytes).expect("operating system randomness");
            if let Some(value) = std::num::NonZeroU128::new(u128::from_le_bytes(bytes)) {
                return Self(value);
            }
        }
    }

    pub(crate) fn new(value: u128) -> Option<Self> {
        std::num::NonZeroU128::new(value).map(Self)
    }

    pub(crate) fn get(self) -> u128 {
        self.0.get()
    }
}

impl std::fmt::Display for HeldGeneration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:032x}", self.0.get())
    }
}

/// The message view a wire-epoch id, cursor or snapshot handle was minted in:
/// the pool's pinned `Utf8View` (`pool.rs`), recorded so that state minted in
/// one view is never redeemed in another.
///
/// RFC 6855 Section 7 (kept by RFC 9755) lets a server show a session that has
/// not enabled `UTF8=ACCEPT` a different message set (hidden messages,
/// downgraded surrogates, legacy-only notifications with UIDs of their own)
/// and asks a client that changes view to discard its message cache even
/// under an unchanged UIDVALIDITY. A view is therefore part of the identity
/// generation (`selection_identity`): a folder reopened in another view
/// relists under a new generation, the engine retires every edge of the old
/// one, and a cursor of the old view restarts its folder instead of reading
/// the other view's absences as removals. An enterprise user whose account
/// changes view sees each folder refresh once, never mail that silently
/// vanished or a stale surrogate kept forever.
///
/// The three views stay distinct: the pool already refuses to mix them, and
/// nothing guarantees that an IMAP4rev2 session without `UTF8=ACCEPT` sees the
/// same messages and representations as one with it (RFC 9755 Section 8 names
/// a BODYSTRUCTURE difference). State written before views were recorded
/// (`imap1`, `imap2`, `imapthread1`, `imapthread2`, unwrapped cursor bodies)
/// is of unknown view: it still classifies under its old four-byte
/// generation, so the engine can retire it, but no door redeems it.
///
/// Published as `ImapMessageView` for the polling surface, whose refs, scans
/// and observations carry it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WireView {
    /// Modified UTF-7 mailbox names, `UTF8=ACCEPT` not enabled.
    Legacy,
    /// IMAP4rev2 active without `UTF8=ACCEPT`.
    Rev2,
    /// `UTF8=ACCEPT` enabled.
    Accept,
}

impl WireView {
    /// The persisted code: one digit in ids, one byte in cursors and
    /// generations. Never reuse a code.
    pub(crate) fn code(self) -> u8 {
        match self {
            Self::Legacy => 1,
            Self::Rev2 => 2,
            Self::Accept => 3,
        }
    }

    pub(crate) fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Legacy),
            2 => Some(Self::Rev2),
            3 => Some(Self::Accept),
            _ => None,
        }
    }

    fn from_digit(digit: &str) -> Option<Self> {
        match digit {
            "1" => Some(Self::Legacy),
            "2" => Some(Self::Rev2),
            "3" => Some(Self::Accept),
            _ => None,
        }
    }
}

/// The canonical flag set a Held baseline compares: ASCII-lowercased (flags
/// and keywords are case-insensitive, RFC 9051 Section 2.3.2), sorted,
/// deduplicated, without `\Recent` (a session property that a read-write
/// selection clears, not a message change).
pub(crate) fn canonical_flags(flags: &[crate::types::Flag]) -> Vec<String> {
    let mut out: Vec<String> = flags
        .iter()
        .map(crate::types::Flag::as_imap_str)
        .filter(|flag| !flag.eq_ignore_ascii_case("\\Recent"))
        .map(str::to_ascii_lowercase)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Completeness is retained with the cached set, including legacy partial
/// sets for lossless cursor round-trips. Only Complete can enter QRESYNC.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum UidBaseline {
    Complete(UidSet),
    Legacy(UidSet),
}

impl UidBaseline {
    fn uids(&self) -> &UidSet {
        match self {
            Self::Complete(uids) | Self::Legacy(uids) => uids,
        }
    }
}

impl FolderCursor {
    pub(crate) fn uidvalidity(&self) -> crate::types::UidValidity {
        match self {
            Self::QResync { uidvalidity, .. }
            | Self::Condstore { uidvalidity, .. }
            | Self::Basic { uidvalidity, .. }
            | Self::BasicRebase { uidvalidity, .. }
            | Self::Held { uidvalidity, .. } => *uidvalidity,
        }
    }

    pub(crate) fn known_uids(&self) -> &UidSet {
        match self {
            Self::QResync { baseline, .. } => baseline.uids(),
            Self::Condstore { known_uids, .. }
            | Self::Basic { known_uids, .. }
            | Self::BasicRebase { known_uids, .. }
            | Self::Held { known_uids, .. } => known_uids,
        }
    }

    /// The retained selection a Held baseline belongs to; `None` for the
    /// wire-epoch cursors every sticky folder uses.
    pub(crate) fn held_generation(&self) -> Option<HeldGeneration> {
        match self {
            Self::Held { generation, .. } => Some(*generation),
            _ => None,
        }
    }
}

/// A cursor in the Legacy view scripted tests negotiate.
#[cfg(test)]
pub(crate) fn encode_cursor(scope: CursorScope, cursor: &FolderCursor) -> ChangeCursor {
    encode_cursor_in(scope, Some(WireView::Legacy), cursor)
}

/// Encode a folder cursor minted in `view`. A wire-epoch cursor is written
/// view-wrapped (`VIEW_TAG`); a Held cursor needs no view, since its
/// generation is drawn per open and dies with it, so `view` is ignored for
/// it. `None` writes the historical unwrapped form, which only tests build.
pub(crate) fn encode_cursor_in(
    scope: CursorScope,
    view: Option<WireView>,
    cursor: &FolderCursor,
) -> ChangeCursor {
    ChangeCursor {
        scope,
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(ENVELOPE_VERSION),
            bytes: encode_viewed_cursor(view, cursor),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(
            bifrost_types::CHANGE_CURSOR_ENVELOPE_VERSION,
        ),
    }
}

pub(crate) fn decode_cursor(cursor: &ChangeCursor) -> Result<FolderCursor, AccountError> {
    decode_viewed_cursor(cursor).map(|(_, folder)| folder)
}

/// A decoded change cursor and the view it was minted in: `None` for a Held
/// cursor (no view needed) and for a wire-epoch cursor written before views
/// were recorded (unknown view, never redeemed; see [`WireView`]).
pub(crate) fn decode_viewed_cursor(
    cursor: &ChangeCursor,
) -> Result<(Option<WireView>, FolderCursor), AccountError> {
    let bytes = cursor
        .server_state
        .open(
            ProtocolKind::Imap,
            bifrost_types::PayloadVersion::new(ENVELOPE_VERSION),
        )
        .map_err(|fault| super::error::cursor_decode_fault(fault, &cursor.scope))?;
    // A mid-inventory position is no change cursor: only resume reads it.
    // Handed anywhere else, the folder alone is relisted.
    if bytes.starts_with(MAGIC) && bytes.get(MAGIC.len()) == Some(&PROGRESS_TAG) {
        return Err(super::error::inventory_restart_error(
            AccountOperation::SyncChanges,
            &cursor.scope,
            "an IMAP inventory position is not a change cursor; relist the folder",
        ));
    }
    decode_viewed_folder_cursor(bytes)
        .map_err(|error| super::error::cursor_scope_error(error, &cursor.scope))
}

/// The tag of an [`InventoryProgress`] payload.
const PROGRESS_TAG: u8 = 5;

/// The tag that wraps a wire-epoch cursor body with the view it was minted
/// in: `MAGIC, VIEW_TAG, view code`, then the inner tag and its fields.
/// Unwrapped bodies are the historical form of unknown view.
const VIEW_TAG: u8 = 7;

fn encode_viewed_cursor(view: Option<WireView>, cursor: &FolderCursor) -> Vec<u8> {
    let body = encode_folder_cursor(cursor);
    match view {
        Some(view) if cursor.held_generation().is_none() => {
            let mut out = Vec::with_capacity(body.len() + 2);
            out.extend_from_slice(MAGIC);
            out.push(VIEW_TAG);
            out.push(view.code());
            out.extend_from_slice(&body[MAGIC.len()..]);
            out
        }
        _ => body,
    }
}

fn decode_viewed_folder_cursor(
    bytes: &[u8],
) -> Result<(Option<WireView>, FolderCursor), AccountError> {
    if bytes.starts_with(MAGIC) && bytes.get(MAGIC.len()) == Some(&VIEW_TAG) {
        let view = bytes
            .get(MAGIC.len() + 1)
            .copied()
            .and_then(WireView::from_code)
            .ok_or_else(|| schema_incompatible("unknown IMAP cursor view"))?;
        let mut inner = MAGIC.to_vec();
        inner.extend_from_slice(&bytes[MAGIC.len() + 2..]);
        let cursor = decode_folder_cursor(&inner)?;
        if cursor.held_generation().is_some() {
            return Err(schema_incompatible(
                "IMAP held cursor must not carry a view",
            ));
        }
        return Ok((Some(view), cursor));
    }
    decode_folder_cursor(bytes).map(|cursor| (None, cursor))
}

/// A full inventory walk of a sticky folder, acknowledged up to a UID band:
/// the cursor its terminal checkpoint will publish, as far as it is known,
/// and where the walk continues.
///
/// `base` is built from the walk's ORIGINAL selection and keeps it across
/// every resume: its MODSEQ (QResync or Condstore only; a Basic folder has no
/// way to report the walked prefix's flag changes, so it is never resumable)
/// is what the first changes pass after the walk reads from, which reports
/// every flag change and expunge in the prefix since then. Its known UIDs are
/// those walked so far. UIDs of a sticky folder never change and new mail
/// takes UIDs above the original UIDNEXT, so the prefix the resume skips
/// holds nothing the walk has not seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InventoryProgress {
    /// The view the walk was minted in; `None` for a position written before
    /// views were recorded, which no account resumes.
    pub(crate) view: Option<WireView>,
    pub(crate) base: FolderCursor,
    /// The highest UID still to walk; the walk continues downward from it.
    pub(crate) next_ceiling: u32,
}

pub(crate) fn encode_inventory_progress(
    scope: CursorScope,
    progress: &InventoryProgress,
) -> ChangeCursor {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.push(PROGRESS_TAG);
    push_u32(&mut bytes, progress.next_ceiling);
    bytes.extend_from_slice(&encode_viewed_cursor(progress.view, &progress.base)[MAGIC.len()..]);
    ChangeCursor {
        scope,
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(ENVELOPE_VERSION),
            bytes,
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(
            bifrost_types::CHANGE_CURSOR_ENVELOPE_VERSION,
        ),
    }
}

/// The inventory position `cursor` holds, or `None` when it holds none this
/// build can resume (another payload, a Basic or Held base, a malformed one).
/// Pure: classification and resume both read it.
pub(crate) fn decode_inventory_progress(cursor: &ChangeCursor) -> Option<InventoryProgress> {
    let bytes = cursor
        .server_state
        .open(
            ProtocolKind::Imap,
            bifrost_types::PayloadVersion::new(ENVELOPE_VERSION),
        )
        .ok()?;
    let mut input = CursorBytes::new(bytes);
    input.expect_magic().ok()?;
    if input.take_u8().ok()? != PROGRESS_TAG {
        return None;
    }
    let next_ceiling = input.take_u32().ok()?;
    let mut base_bytes = MAGIC.to_vec();
    base_bytes.extend_from_slice(input.take(input.remaining()).ok()?);
    let (view, base) = decode_viewed_folder_cursor(&base_bytes).ok()?;
    match &base {
        FolderCursor::QResync {
            baseline: UidBaseline::Complete(_),
            ..
        }
        | FolderCursor::Condstore { .. } => Some(InventoryProgress {
            view,
            base,
            next_ceiling,
        }),
        _ => None,
    }
}

fn encode_folder_cursor(cursor: &FolderCursor) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    match cursor {
        FolderCursor::QResync {
            uidvalidity,
            modseq,
            baseline,
        } => {
            out.push(1);
            push_u32(&mut out, uidvalidity.get());
            push_u64(&mut out, modseq.get());
            encode_uid_set(&mut out, baseline.uids());
            out.push(u8::from(matches!(baseline, UidBaseline::Complete(_))));
        }
        FolderCursor::Condstore {
            uidvalidity,
            modseq,
            known_uids,
        } => {
            out.push(2);
            push_u32(&mut out, uidvalidity.get());
            push_u64(&mut out, modseq.get());
            encode_uid_set(&mut out, known_uids);
        }
        FolderCursor::Basic {
            uidvalidity,
            uidnext,
            known_uids,
        } => {
            out.push(3);
            push_u32(&mut out, uidvalidity.get());
            push_u32(&mut out, uidnext.map(crate::types::Uid::get).unwrap_or(0));
            encode_uid_set(&mut out, known_uids);
        }
        FolderCursor::BasicRebase {
            uidvalidity,
            known_uids,
        } => {
            out.push(6);
            push_u32(&mut out, uidvalidity.get());
            encode_uid_set(&mut out, known_uids);
        }
        FolderCursor::Held {
            generation,
            uidvalidity,
            known_uids,
            flags,
            undelivered,
        } => {
            out.push(4);
            out.extend_from_slice(&generation.get().to_le_bytes());
            push_u32(&mut out, uidvalidity.get());
            encode_uid_set(&mut out, known_uids);
            // Flag sets repeat heavily across a mailbox, so each distinct set
            // is written once and every UID names it by index.
            let mut table: Vec<&Vec<String>> = Vec::new();
            let mut index: std::collections::HashMap<&Vec<String>, u32> =
                std::collections::HashMap::new();
            let mut rows = Vec::with_capacity(flags.len());
            for (uid, set) in flags {
                let slot = *index.entry(set).or_insert_with(|| {
                    table.push(set);
                    u32::try_from(table.len() - 1).unwrap_or(u32::MAX)
                });
                rows.push((*uid, slot));
            }
            push_u32(&mut out, u32::try_from(table.len()).unwrap_or(u32::MAX));
            for set in table {
                push_u32(&mut out, u32::try_from(set.len()).unwrap_or(u32::MAX));
                for flag in set {
                    push_u32(&mut out, u32::try_from(flag.len()).unwrap_or(u32::MAX));
                    out.extend_from_slice(flag.as_bytes());
                }
            }
            push_u32(&mut out, u32::try_from(rows.len()).unwrap_or(u32::MAX));
            for (uid, slot) in rows {
                push_u32(&mut out, uid);
                push_u32(&mut out, slot);
            }
            encode_uid_set(&mut out, undelivered);
        }
    }
    out
}

fn decode_held_cursor(input: &mut CursorBytes<'_>) -> Result<FolderCursor, AccountError> {
    let generation_bytes: [u8; 16] = input
        .take(16)?
        .try_into()
        .map_err(|_| schema_incompatible("IMAP held cursor generation malformed"))?;
    let generation = HeldGeneration::new(u128::from_le_bytes(generation_bytes))
        .ok_or_else(|| schema_incompatible("IMAP held cursor generation is zero"))?;
    let uidvalidity = input.take_uidvalidity()?;
    let known_uids = input.take_uid_set()?;
    let table_len = input.take_u32()? as usize;
    let mut table = Vec::with_capacity(table_len.min(input.remaining() / 4));
    for _ in 0..table_len {
        let count = input.take_u32()? as usize;
        let mut set = Vec::with_capacity(count.min(input.remaining() / 4));
        for _ in 0..count {
            let len = input.take_u32()? as usize;
            let flag = std::str::from_utf8(input.take(len)?)
                .map_err(|_| schema_incompatible("IMAP held cursor flag is not UTF-8"))?;
            set.push(flag.to_owned());
        }
        table.push(set);
    }
    let rows = input.take_u32()? as usize;
    let mut flags = std::collections::BTreeMap::new();
    for _ in 0..rows {
        let uid = input.take_u32()?;
        let slot = input.take_u32()? as usize;
        if !known_uids.contains(uid) {
            return Err(schema_incompatible(
                "IMAP held cursor flags name a UID outside its baseline",
            ));
        }
        let set = table
            .get(slot)
            .ok_or_else(|| schema_incompatible("IMAP held cursor flag index out of range"))?;
        flags.insert(uid, set.clone());
    }
    let undelivered = input.take_uid_set()?;
    if undelivered.iter().any(|uid| !known_uids.contains(uid)) {
        return Err(schema_incompatible(
            "IMAP held cursor names an undelivered UID outside its baseline",
        ));
    }
    if input.remaining() != 0 {
        return Err(schema_incompatible("IMAP held cursor has trailing bytes"));
    }
    Ok(FolderCursor::Held {
        generation,
        uidvalidity,
        known_uids,
        flags,
        undelivered,
    })
}

fn decode_folder_cursor(bytes: &[u8]) -> Result<FolderCursor, AccountError> {
    let mut input = CursorBytes::new(bytes);
    input.expect_magic()?;
    let tag = input.take_u8()?;
    match tag {
        1 => {
            let uidvalidity = input.take_uidvalidity()?;
            let modseq = input.take_modseq()?;
            // Three on-disk shapes are accepted:
            //   * pre-baseline v1: no bytes after modseq -> empty set,
            //     incomplete (legacy cursors written before known_uids
            //     was tracked at all)
            //   * mid-PR shape: uid set bytes only, no completeness
            //     byte -> assume complete (the only writer that emits
            //     this shape hardcodes `complete: true`)
            //   * current shape: uid set bytes followed by a u8 flag
            let (known_uids, known_uids_complete) = if input.remaining() == 0 {
                (UidSet::default(), false)
            } else {
                let set = input.take_uid_set()?;
                let complete = if input.remaining() == 0 {
                    true
                } else {
                    input.take_u8()? != 0
                };
                (set, complete)
            };
            Ok(FolderCursor::QResync {
                uidvalidity,
                modseq,
                baseline: if known_uids_complete {
                    UidBaseline::Complete(known_uids)
                } else {
                    UidBaseline::Legacy(known_uids)
                },
            })
        }
        2 => Ok(FolderCursor::Condstore {
            uidvalidity: input.take_uidvalidity()?,
            modseq: input.take_modseq()?,
            known_uids: input.take_uid_set()?,
        }),
        3 => Ok(FolderCursor::Basic {
            uidvalidity: input.take_uidvalidity()?,
            uidnext: crate::types::Uid::new(input.take_u32()?),
            known_uids: input.take_uid_set()?,
        }),
        4 => decode_held_cursor(&mut input),
        6 => Ok(FolderCursor::BasicRebase {
            uidvalidity: input.take_uidvalidity()?,
            known_uids: input.take_uid_set()?,
        }),
        _ => Err(schema_incompatible("unknown IMAP cursor tag")),
    }
}

fn encode_uid_set(out: &mut Vec<u8>, set: &UidSet) {
    push_u32(out, u32::try_from(set.range_count()).unwrap_or(u32::MAX));
    for range in set.typed_ranges() {
        let start = range.start().get();
        let end = range.end().get();
        push_u32(out, start);
        push_u32(out, if start == end { 0 } else { end });
    }
}

fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

struct CursorBytes<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> CursorBytes<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn expect_magic(&mut self) -> Result<(), AccountError> {
        let magic = self.take(MAGIC.len())?;
        if magic == MAGIC {
            Ok(())
        } else {
            Err(schema_incompatible("IMAP cursor magic bytes did not match"))
        }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], AccountError> {
        let end = self
            .offset
            .checked_add(count)
            .ok_or_else(|| schema_incompatible("IMAP cursor byte offset overflow"))?;
        let out = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| schema_incompatible("IMAP cursor data truncated"))?;
        self.offset = end;
        Ok(out)
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn take_u8(&mut self) -> Result<u8, AccountError> {
        self.take(1).map(|b| b[0])
    }

    fn take_u32(&mut self) -> Result<u32, AccountError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| schema_incompatible("IMAP cursor u32 field malformed"))?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn take_uidvalidity(&mut self) -> Result<crate::types::UidValidity, AccountError> {
        crate::types::UidValidity::new(self.take_u32()?)
            .ok_or_else(|| schema_incompatible("invalid persisted IMAP UIDVALIDITY"))
    }

    // Saved state must obey the same bound as live command operands. An
    // enterprise user expects invalid durable state rebuilt before sync runs.
    fn take_modseq(&mut self) -> Result<crate::types::ModSeq, AccountError> {
        crate::types::ModSeq::new(self.take_u64()?)
            .ok_or_else(|| schema_incompatible("invalid persisted IMAP MODSEQ"))
    }

    fn take_u64(&mut self) -> Result<u64, AccountError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| schema_incompatible("IMAP cursor u64 field malformed"))?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn take_uid_set(&mut self) -> Result<UidSet, AccountError> {
        let count = self.take_u32()? as usize;
        // A range consumes two u32 fields. Do not reserve from the
        // untrusted declared count when the payload cannot contain that
        // many ranges.
        let mut ranges = Vec::with_capacity(count.min(self.remaining() / 8));
        for _ in 0..count {
            let start = self.take_u32()?;
            let end = self.take_u32()?;
            // `end == 0` is the single-UID sentinel (UIDs are nz-number,
            // so 0 can never be a real range end). Any other `end < start`
            // is a genuinely malformed range that would otherwise build a
            // backwards `UidRange`; reject it rather than silently decode
            // a corrupt cursor into a nonsensical set.
            let range = if end == 0 {
                crate::types::UidRange::try_single(start)
            } else if end < start {
                return Err(schema_incompatible(
                    "IMAP cursor UID range has end before start",
                ));
            } else {
                crate::types::UidRange::try_range(start, end)
            }
            .ok_or_else(|| schema_incompatible("IMAP cursor UID range contains a zero UID"))?;
            ranges.push(range);
        }
        Ok(UidSet::from_ranges(ranges))
    }
}

/// Canonical account identity shared by decoded targets and the public poller.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MessageRef {
    pub(crate) folder: MailboxName,
    pub(crate) uidvalidity: crate::types::UidValidity,
    pub(crate) uid: crate::types::Uid,
    /// The retained selection that minted this id (`imap3`), or `None` for a
    /// wire-epoch id (`imap1` / `imap2`). A held id is redeemable only inside
    /// that selection; a wire-epoch id never inside one.
    pub(crate) held: Option<HeldGeneration>,
    /// The view a wire-epoch id was minted in (`imap4`), or `None` for a
    /// held id and for a historical `imap1` / `imap2` id of unknown view,
    /// which no selection redeems (see [`WireView`]).
    pub(crate) view: Option<WireView>,
}

impl MessageRef {
    /// The canonical id for this reference: `imap3` when it names a retained
    /// selection, `imap4` for a wire-epoch one of a known view, and the
    /// historical `imap2` spelling for one of unknown view, which is never
    /// promoted to a tagged id.
    pub(crate) fn object_id(&self) -> ObjectId {
        match (self.held, self.view) {
            (None, None) => historical_object_id(&self.folder, self.uidvalidity, self.uid),
            (held, view) => mint_object_id(
                &self.folder,
                held,
                view.unwrap_or(WireView::Legacy),
                self.uidvalidity,
                self.uid,
            ),
        }
    }
}

impl std::ops::Deref for DecodedObjectId {
    type Target = MessageRef;
    fn deref(&self) -> &MessageRef {
        &self.message
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedObjectId {
    pub(crate) message: MessageRef,
    /// The exact string this target answers to: the id as submitted when it
    /// was decoded, the canonical encoding when it was synthesized (a thread
    /// expansion). Every outcome, error scope and hydrated id echoes this
    /// rather than re-encoding the triple, because consumers correlate by
    /// exact string equality and the decoder accepts spellings the encoder
    /// never mints: legacy `imap1` ids, and non-canonical `imap2` numerals
    /// such as `imap2:05:INBOX:007:009`. Re-encoding would key the outcome
    /// under a string the caller never sent.
    pub(crate) id: ObjectId,
}

impl DecodedObjectId {
    /// A target with no submitted spelling, answering to the canonical id.
    /// A wire-epoch target in the Legacy view scripted tests negotiate.
    #[cfg(test)]
    pub(crate) fn canonical(
        folder: MailboxName,
        uidvalidity: crate::types::UidValidity,
        uid: crate::types::Uid,
    ) -> Self {
        Self::canonical_in(folder, None, WireView::Legacy, uidvalidity, uid)
    }

    /// A target minted by the selection `held` names (`None`: a wire-epoch
    /// selection in `view`), answering to its canonical id.
    pub(crate) fn canonical_in(
        folder: MailboxName,
        held: Option<HeldGeneration>,
        view: WireView,
        uidvalidity: crate::types::UidValidity,
        uid: crate::types::Uid,
    ) -> Self {
        let message = MessageRef {
            folder,
            uidvalidity,
            uid,
            held,
            view: held.is_none().then_some(view),
        };
        Self {
            id: message.object_id(),
            message,
        }
    }
}

/// Mint the id of `uid` in a selection: `imap3` inside a retained selection
/// (`held`; its generation already names one open, so `view` is not written),
/// `imap4` carrying `view` in a wire-epoch one.
pub(crate) fn mint_object_id(
    folder: &MailboxName,
    held: Option<HeldGeneration>,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    match held {
        None => wire_object_id(folder, view, uidvalidity, uid),
        Some(generation) => held_object_id(folder, generation, uidvalidity, uid),
    }
}

/// The id of `uid` in the retained selection `generation` names (`imap3`).
pub(crate) fn held_object_id(
    folder: &MailboxName,
    generation: HeldGeneration,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    ObjectId(format!(
        "imap3:{}:{}:{generation}:{uidvalidity}:{uid}",
        folder.account_id().len(),
        folder.account_id(),
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedThreadId {
    pub(crate) folder: MailboxName,
    pub(crate) uidvalidity: crate::types::UidValidity,
    pub(crate) uids: UidSet,
    /// The retained selection a snapshot handle was minted in (`imapthread3`).
    pub(crate) held: Option<HeldGeneration>,
    /// The view a wire-epoch snapshot was minted in (`imapthread4`); `None`
    /// for a held one and for a historical one of unknown view, whose UID set
    /// no selection redeems.
    pub(crate) view: Option<WireView>,
}

/// The wire-epoch id of `uid` in the Legacy view, the view every scripted
/// test account negotiates.
#[cfg(test)]
pub(crate) fn encode_object_id(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    wire_object_id(folder, WireView::Legacy, uidvalidity, uid)
}

/// The wire-epoch id of `uid`, minted in `view`:
/// `imap4:<len>:<folder identity>:<view code>:<uidvalidity>:<uid>`.
pub(crate) fn wire_object_id(
    folder: &MailboxName,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    ObjectId(format!(
        "imap4:{}:{}:{}:{}:{}",
        folder.account_id().len(),
        folder.account_id(),
        view.code(),
        uidvalidity,
        uid
    ))
}

/// The historical `imap2` spelling of a wire-epoch id of unknown view. Only
/// used to echo such an id back canonically; nothing mints it.
fn historical_object_id(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    ObjectId(format!(
        "imap2:{}:{}:{}:{}",
        folder.account_id().len(),
        folder.account_id(),
        uidvalidity,
        uid
    ))
}

/// A historical `imap2` id, as the build before views were recorded minted
/// it: for tests that pin how such state is classified and refused.
#[cfg(test)]
pub(crate) fn historical_object_id_for_test(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    uid: crate::types::Uid,
) -> ObjectId {
    historical_object_id(folder, uidvalidity, uid)
}

/// The identity generation of a wire-epoch folder selection of unknown view:
/// its UIDVALIDITY, as four big-endian bytes. Only historical ids, cursors
/// and snapshot handles classify to it.
pub(crate) fn identity_generation(
    uidvalidity: crate::types::UidValidity,
) -> bifrost_types::IdentityGeneration {
    bifrost_types::IdentityGeneration(uidvalidity.get().to_be_bytes().to_vec())
}

/// The identity generation of a wire-epoch selection in a known view: a 0xFE
/// marker byte, the view code, then the UIDVALIDITY big-endian. Six bytes, so
/// it never equals the four-byte historical form or the seventeen-byte held
/// form, and two views of one UIDVALIDITY never share a generation.
pub(crate) fn viewed_identity_generation(
    view: WireView,
    uidvalidity: crate::types::UidValidity,
) -> bifrost_types::IdentityGeneration {
    let mut bytes = Vec::with_capacity(6);
    bytes.push(0xfe);
    bytes.push(view.code());
    bytes.extend_from_slice(&uidvalidity.get().to_be_bytes());
    bifrost_types::IdentityGeneration(bytes)
}

/// The identity generation of a retained selection: a 0xFF marker byte then
/// its 128-bit generation, big-endian. Seventeen bytes, so it can never equal
/// the four-byte UIDVALIDITY form of a wire-epoch selection.
pub(crate) fn held_identity_generation(
    generation: HeldGeneration,
) -> bifrost_types::IdentityGeneration {
    let mut bytes = Vec::with_capacity(17);
    bytes.push(0xff);
    bytes.extend_from_slice(&generation.get().to_be_bytes());
    bifrost_types::IdentityGeneration(bytes)
}

/// The identity generation of whichever selection a reference or cursor
/// names: a retained selection's, a wire-epoch selection's in its view, or
/// the historical form when the view is unknown.
pub(crate) fn selection_identity(
    held: Option<HeldGeneration>,
    view: Option<WireView>,
    uidvalidity: crate::types::UidValidity,
) -> bifrost_types::IdentityGeneration {
    match (held, view) {
        (Some(generation), _) => held_identity_generation(generation),
        (None, Some(view)) => viewed_identity_generation(view, uidvalidity),
        (None, None) => identity_generation(uidvalidity),
    }
}

/// The folder membership and generation an object id was minted under, from
/// any spelling `decode_object_id` accepts (legacy `imap1` and non-canonical
/// `imap2` numerals included), so rows a consumer stored long ago classify
/// without migration.
pub(crate) fn object_identity(
    id: &ObjectId,
) -> Option<(
    bifrost_types::MembershipScope,
    bifrost_types::IdentityGeneration,
)> {
    let decoded = decode_object_id(id, AccountOperation::Hydrate).ok()?;
    Some((
        super::membership_scope(&decoded.folder),
        selection_identity(decoded.held, decoded.view, decoded.uidvalidity),
    ))
}

/// The generation an IMAP folder cursor was established under.
pub(crate) fn cursor_identity(cursor: &ChangeCursor) -> Option<bifrost_types::IdentityGeneration> {
    // An inventory position names the generation of the walk it belongs to,
    // so the engine can check a resumed walk against its stored position.
    if let Some(progress) = decode_inventory_progress(cursor) {
        return Some(selection_identity(
            None,
            progress.view,
            progress.base.uidvalidity(),
        ));
    }
    decode_viewed_cursor(cursor).ok().map(|(view, folder)| {
        selection_identity(folder.held_generation(), view, folder.uidvalidity())
    })
}

pub(crate) fn decode_object_id(
    id: &ObjectId,
    op: AccountOperation,
) -> Result<DecodedObjectId, AccountError> {
    if let Some(rest) = id.0.strip_prefix("imap3:") {
        return decode_held_object_id(id, rest, op);
    }
    if let Some(rest) = id.0.strip_prefix("imap4:") {
        return decode_viewed_object_id(id, rest, op);
    }
    let (folder, rest) = decode_len_prefixed("imap1", "imap2", &id.0, op)?;
    let mut parts = rest.split(':');
    let uidvalidity = crate::types::UidValidity::new(parse_nonzero_u32(
        parts.next(),
        "IMAP object id uidvalidity",
        op,
    )?)
    .expect("validated epoch");
    let uid = crate::types::Uid::new(parse_nonzero_u32(parts.next(), "IMAP object id uid", op)?)
        .expect("validated UID");
    if parts.next().is_some() {
        return Err(malformed("invalid IMAP object id", op));
    }
    Ok(DecodedObjectId {
        message: MessageRef {
            folder,
            uidvalidity,
            uid,
            held: None,
            view: None,
        },
        id: id.clone(),
    })
}

/// `imap4:<len>:<folder identity>:<view code>:<uidvalidity>:<uid>`, the
/// spelling a wire-epoch selection mints. Numerals may carry leading zeros,
/// as `imap2` ones may; the outcome still answers under the submitted string.
fn decode_viewed_object_id(
    id: &ObjectId,
    rest: &str,
    op: AccountOperation,
) -> Result<DecodedObjectId, AccountError> {
    let (folder, after) = length_prefixed(rest, "invalid IMAP id folder length", op)?;
    let after = after.ok_or_else(|| malformed("invalid IMAP id separator", op))?;
    let folder = decode_folder_identity(folder, true, op)?;
    let mut parts = after.split(':');
    let view = parts
        .next()
        .and_then(WireView::from_digit)
        .ok_or_else(|| malformed("invalid IMAP object id view", op))?;
    let uidvalidity = crate::types::UidValidity::new(parse_nonzero_u32(
        parts.next(),
        "IMAP object id uidvalidity",
        op,
    )?)
    .expect("validated epoch");
    let uid = crate::types::Uid::new(parse_nonzero_u32(parts.next(), "IMAP object id uid", op)?)
        .expect("validated UID");
    if parts.next().is_some() {
        return Err(malformed("invalid IMAP object id", op));
    }
    Ok(DecodedObjectId {
        message: MessageRef {
            folder,
            uidvalidity,
            uid,
            held: None,
            view: Some(view),
        },
        id: id.clone(),
    })
}

/// `imap3:<len>:<folder identity>:<generation hex>:<uidvalidity>:<uid>`, the
/// spelling a retained selection mints. Only the canonical form is accepted:
/// the encoder is the one writer, and every field is checked so a malformed
/// id never reaches a lease lookup.
fn decode_held_object_id(
    id: &ObjectId,
    rest: &str,
    op: AccountOperation,
) -> Result<DecodedObjectId, AccountError> {
    let (folder, after) = length_prefixed(rest, "invalid IMAP id folder length", op)?;
    let after = after.ok_or_else(|| malformed("invalid IMAP id separator", op))?;
    let folder = decode_folder_identity(folder, true, op)?;
    let mut parts = after.split(':');
    let generation = parts
        .next()
        .filter(|hex| {
            hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
        .and_then(|hex| u128::from_str_radix(hex, 16).ok())
        .and_then(HeldGeneration::new)
        .ok_or_else(|| malformed("invalid IMAP object id generation", op))?;
    let uidvalidity = crate::types::UidValidity::new(parse_nonzero_u32(
        parts.next(),
        "IMAP object id uidvalidity",
        op,
    )?)
    .expect("validated epoch");
    let uid = crate::types::Uid::new(parse_nonzero_u32(parts.next(), "IMAP object id uid", op)?)
        .expect("validated UID");
    if parts.next().is_some() {
        return Err(malformed("invalid IMAP object id", op));
    }
    Ok(DecodedObjectId {
        message: MessageRef {
            folder,
            uidvalidity,
            uid,
            held: Some(generation),
            view: None,
        },
        id: id.clone(),
    })
}

/// Which server-native grouping key a native thread handle carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NativeThreadKind {
    /// RFC 8474 THREADID (OBJECTID).
    ObjectId,
    /// Gmail X-GM-THRID (X-GM-EXT-1).
    Gmail,
}

/// A decoded account-scoped native thread handle: the key kind and the UID
/// SEARCH criteria that find its current members in any one folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NativeThread {
    pub(crate) kind: NativeThreadKind,
    pub(crate) criteria: String,
}

// Ruling (wave 2): a server grouping key names ONE conversation across the
// whole account, so the handle is account-scoped - kind plus server key, no
// folder and no UIDVALIDITY. An enterprise Outlook user sees one
// conversation spanning Inbox, Sent and All Mail, and expects the same
// thread id on every message of it and a thread action that covers all of
// it. Members are resolved at redemption time by UID SEARCH in each folder
// that can hold them, so replies that arrived since hydration are included.
// Snapshot handles (`imapthread1` / `imapthread2`) remain the fallback when
// the server exposes neither key.
pub(crate) fn encode_server_thread_id(
    objectid: Option<&str>,
    gmail: Option<crate::types::GmailThreadId>,
) -> Option<ThreadId> {
    if let Some(id) = objectid {
        return Some(ThreadId(format!("imapnative2:objectid:{id}")));
    }
    Some(ThreadId(format!("imapnative2:gmail:{}", gmail?)))
}

pub(crate) fn decode_server_thread_id(
    id: &ThreadId,
    op: AccountOperation,
) -> Result<Option<NativeThread>, AccountError> {
    let Some(rest) = id.0.strip_prefix("imapnative2:") else {
        return Ok(None);
    };
    let (kind, key) = rest.split_once(':').unwrap_or((rest, ""));
    match kind {
        // RFC 8474 objectid = 1*255(ALPHA / DIGIT / "_" / "-"); anything else
        // could inject SEARCH criteria, so it is refused before any I/O.
        "objectid" => {
            let key = crate::types::validated::ObjectId::new(key)
                .map_err(|_| malformed("invalid IMAP server thread id", op))?;
            Ok(Some(NativeThread {
                kind: NativeThreadKind::ObjectId,
                criteria: format!("THREADID {key}"),
            }))
        }
        "gmail" => {
            let value = key
                .parse::<u64>()
                .ok()
                .filter(|value| *value != 0)
                .map(crate::types::GmailThreadId::new)
                .ok_or_else(|| malformed("invalid Gmail thread id", op))?;
            Ok(Some(NativeThread {
                kind: NativeThreadKind::Gmail,
                criteria: format!("X-GM-THRID {value}"),
            }))
        }
        _ => Err(malformed("invalid IMAP server thread id", op)),
    }
}

/// A wire-epoch snapshot handle in the Legacy view scripted tests negotiate.
#[cfg(test)]
pub(crate) fn encode_thread_id(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    uids: &UidSet,
) -> ThreadId {
    encode_thread_id_in(folder, None, WireView::Legacy, uidvalidity, uids)
}

/// A historical `imapthread2` snapshot handle of unknown view, for tests that
/// pin its refusal.
#[cfg(test)]
pub(crate) fn historical_thread_id_for_test(
    folder: &MailboxName,
    uidvalidity: crate::types::UidValidity,
    uids: &UidSet,
) -> ThreadId {
    let uid_list = uids
        .identifiers()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>()
        .join(",");
    ThreadId(format!(
        "imapthread2:{}:{}:{}:{}",
        folder.account_id().len(),
        folder.account_id(),
        uidvalidity,
        uid_list
    ))
}

/// A snapshot thread handle minted by a selection: `imapthread3` carrying the
/// retained selection's generation when `held` names one, else `imapthread4`
/// carrying the view. A snapshot is a stored UID set, so it is bound to the
/// view whose UIDs it lists, like an object id.
pub(crate) fn encode_thread_id_in(
    folder: &MailboxName,
    held: Option<HeldGeneration>,
    view: WireView,
    uidvalidity: crate::types::UidValidity,
    uids: &UidSet,
) -> ThreadId {
    let uid_list = uids
        .identifiers()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>()
        .join(",");
    match held {
        None => ThreadId(format!(
            "imapthread4:{}:{}:{}:{}:{}",
            folder.account_id().len(),
            folder.account_id(),
            view.code(),
            uidvalidity,
            uid_list
        )),
        Some(generation) => ThreadId(format!(
            "imapthread3:{}:{}:{generation}:{uidvalidity}:{uid_list}",
            folder.account_id().len(),
            folder.account_id(),
        )),
    }
}

pub(crate) fn decode_thread_id(
    id: &ThreadId,
    op: AccountOperation,
) -> Result<DecodedThreadId, AccountError> {
    let (folder, rest, held, view) = if let Some(rest) = id.0.strip_prefix("imapthread4:") {
        let (folder, after) = length_prefixed(rest, "invalid IMAP id folder length", op)?;
        let after = after.ok_or_else(|| malformed("invalid IMAP id separator", op))?;
        let folder = decode_folder_identity(folder, true, op)?;
        let (view, rest) = after
            .split_once(':')
            .ok_or_else(|| malformed("invalid IMAP thread id view", op))?;
        let view = WireView::from_digit(view)
            .ok_or_else(|| malformed("invalid IMAP thread id view", op))?;
        (folder, rest.to_owned(), None, Some(view))
    } else if let Some(rest) = id.0.strip_prefix("imapthread3:") {
        let (folder, after) = length_prefixed(rest, "invalid IMAP id folder length", op)?;
        let after = after.ok_or_else(|| malformed("invalid IMAP id separator", op))?;
        let folder = decode_folder_identity(folder, true, op)?;
        let (generation, rest) = after
            .split_once(':')
            .ok_or_else(|| malformed("invalid IMAP thread id generation", op))?;
        let generation = Some(generation)
            .filter(|hex| {
                hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
            .and_then(|hex| u128::from_str_radix(hex, 16).ok())
            .and_then(HeldGeneration::new)
            .ok_or_else(|| malformed("invalid IMAP thread id generation", op))?;
        (folder, rest.to_owned(), Some(generation), None)
    } else {
        let (folder, rest) = decode_len_prefixed("imapthread1", "imapthread2", &id.0, op)?;
        (folder, rest, None, None)
    };
    let mut parts = rest.splitn(2, ':');
    let uidvalidity = crate::types::UidValidity::new(parse_nonzero_u32(
        parts.next(),
        "IMAP thread id uidvalidity",
        op,
    )?)
    .expect("validated epoch");
    let uid_part = parts
        .next()
        .ok_or_else(|| malformed("missing IMAP thread uid set", op))?;
    let mut uids = Vec::new();
    for uid in uid_part.split(',').filter(|part| !part.is_empty()) {
        let uid = uid
            .parse::<u32>()
            .map_err(|_| malformed("invalid IMAP thread uid", op))?;
        if uid == 0 {
            return Err(malformed("invalid IMAP thread uid", op));
        }
        uids.push(uid);
    }
    if uids.is_empty() {
        return Err(malformed("empty IMAP thread uid set", op));
    }
    Ok(DecodedThreadId {
        folder,
        uidvalidity,
        uids: UidSet::from_numbers(uids),
        held,
        view,
    })
}

fn decode_len_prefixed(
    legacy_prefix: &str,
    wire_prefix: &str,
    value: &str,
    op: AccountOperation,
) -> Result<(MailboxName, String), AccountError> {
    let wire_identity = value.starts_with(&format!("{wire_prefix}:"));
    let prefix = if wire_identity {
        wire_prefix
    } else {
        legacy_prefix
    };
    let value = value
        .strip_prefix(prefix)
        .and_then(|v| v.strip_prefix(':'))
        .ok_or_else(|| malformed("invalid IMAP id prefix", op))?;
    let (folder, after) = length_prefixed(value, "invalid IMAP id folder length", op)?;
    let after = after.ok_or_else(|| malformed("invalid IMAP id separator", op))?;
    let folder = decode_folder_identity(folder, wire_identity, op)?;
    Ok((folder, after.to_owned()))
}

// All legacy handles carry literal folder text; current handles carry the
// account's wire-preserving identity. Keep this choice shared across codecs.
pub(super) fn decode_folder_identity(
    folder: &str,
    wire_identity: bool,
    op: AccountOperation,
) -> Result<MailboxName, AccountError> {
    if wire_identity {
        MailboxName::from_account_id(folder)
    } else {
        MailboxName::new(folder)
    }
    .map_err(|err| malformed(&err.to_string(), op))
}

/// Read a byte-counted field without splitting a UTF-8 code point.
pub(super) fn length_prefixed<'a>(
    rest: &'a str,
    detail: &str,
    op: AccountOperation,
) -> Result<(&'a str, Option<&'a str>), AccountError> {
    let (len, rest) = rest.split_once(':').ok_or_else(|| malformed(detail, op))?;
    let len = len.parse::<usize>().map_err(|_| malformed(detail, op))?;
    let value = rest.get(..len).ok_or_else(|| malformed(detail, op))?;
    let tail = rest.get(len..).ok_or_else(|| malformed(detail, op))?;
    if tail.is_empty() {
        Ok((value, None))
    } else {
        let tail = tail
            .strip_prefix(':')
            .ok_or_else(|| malformed(detail, op))?;
        Ok((value, Some(tail)))
    }
}

fn parse_u32(value: Option<&str>, op: AccountOperation) -> Result<u32, AccountError> {
    value
        .ok_or_else(|| malformed("missing IMAP id field", op))?
        .parse::<u32>()
        .map_err(|_| malformed("invalid IMAP id integer", op))
}

/// UIDs and UIDVALIDITY are RFC 9051 `nz-number`s: this crate never mints
/// a 0, so a 0 on input is a corrupted or foreign id. Rejecting it here
/// closes every downstream hole at once: a wire operand cannot carry 0, so
/// an accepted 0 otherwise fabricates a `Succeeded(Applied)` outcome for a
/// uid the STORE/MOVE never targeted and, for an all-zero group, skips the
/// group so its ids get no outcome at all. The operand layer refuses a 0
/// independently (`UidOperand` reports it as excluded, and the callers turn
/// that into a failure), so neither boundary depends on the other.
pub(super) fn parse_nonzero_u32(
    value: Option<&str>,
    what: &str,
    op: AccountOperation,
) -> Result<u32, AccountError> {
    let parsed = parse_u32(value, op)?;
    if parsed == 0 {
        return Err(malformed(&format!("{what} must be nonzero"), op));
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    /// A retained selection's id, snapshot thread handle and cursor carry its
    /// generation through a round trip, classify to that generation and never
    /// to the wire epoch they share a UIDVALIDITY with.
    #[test]
    fn held_ids_threads_and_cursors_round_trip_under_their_generation() {
        use super::*;

        let folder = MailboxName::new("INBOX").unwrap();
        let generation = HeldGeneration::new(0x0123_4567_89ab_cdef_0011_2233_4455_6677).unwrap();
        let epoch = crate::types::UidValidity::new(7).unwrap();
        let uid = crate::types::Uid::new(9).unwrap();
        let id = mint_object_id(&folder, Some(generation), WireView::Accept, epoch, uid);
        assert_eq!(id.0, "imap3:5:INBOX:0123456789abcdef0011223344556677:7:9");
        let decoded = decode_object_id(&id, AccountOperation::Hydrate).unwrap();
        assert_eq!(decoded.held, Some(generation));
        assert_eq!(decoded.message.object_id(), id);
        let (_, held_identity) = object_identity(&id).unwrap();
        let (_, wire_identity) = object_identity(&encode_object_id(&folder, epoch, uid)).unwrap();
        assert_eq!(held_identity, held_identity_generation(generation));
        assert_ne!(held_identity, wire_identity);
        for malformed in [
            "imap3:5:INBOX:0123:7:9",
            "imap3:5:INBOX:00000000000000000000000000000000:7:9",
            "imap3:5:INBOX:0123456789ABCDEF0011223344556677:7:9",
            "imap3:5:INBOX:0123456789abcdef0011223344556677:7",
        ] {
            assert!(
                decode_object_id(&ObjectId(malformed.into()), AccountOperation::Hydrate).is_err(),
                "{malformed}"
            );
        }

        let thread = encode_thread_id_in(
            &folder,
            Some(generation),
            WireView::Accept,
            epoch,
            &UidSet::from_numbers([3, 9]),
        );
        let decoded = decode_thread_id(&thread, AccountOperation::HydrateThread).unwrap();
        assert_eq!(decoded.held, Some(generation));
        assert_eq!(decoded.uids, UidSet::from_numbers([3, 9]));

        let cursor = FolderCursor::Held {
            generation,
            uidvalidity: epoch,
            known_uids: UidSet::from_numbers([1, 2, 3, 4]),
            flags: [
                (1, vec!["\\Seen".to_owned()]),
                (3, vec!["\\Seen".to_owned()]),
                (2, Vec::new()),
            ]
            .into_iter()
            .collect(),
            undelivered: UidSet::from_numbers([4]),
        };
        let encoded = encode_cursor(
            CursorScope::Folder(bifrost_types::FolderId("INBOX".into())),
            &cursor,
        );
        assert_eq!(decode_cursor(&encoded).unwrap(), cursor);
        assert_eq!(
            cursor_identity(&encoded),
            Some(held_identity_generation(generation))
        );
    }

    #[test]
    fn persisted_modseq_obeys_live_operand_bounds() {
        use super::*;

        let scope = CursorScope::Folder(bifrost_types::FolderId("INBOX".into()));
        for modseq in [
            0,
            1,
            crate::types::ModSeq::MAX,
            crate::types::ModSeq::MAX + 1,
            u64::MAX,
        ] {
            for cursor in [
                FolderCursor::QResync {
                    uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                    modseq: crate::types::ModSeq::new(1).unwrap(),
                    baseline: UidBaseline::Complete(UidSet::default()),
                },
                FolderCursor::Condstore {
                    uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                    modseq: crate::types::ModSeq::new(1).unwrap(),
                    known_uids: UidSet::default(),
                },
            ] {
                let mut cursor = cursor;
                // The historical unwrapped layout: magic, tag, UIDVALIDITY,
                // then MODSEQ at bytes 13..21. The view wrapper does not
                // change how the inner fields are read.
                let mut encoded = encode_cursor_in(scope.clone(), None, &cursor);
                encoded.server_state.bytes[13..21].copy_from_slice(&modseq.to_le_bytes());
                if let Some(value) = crate::types::ModSeq::new(modseq) {
                    match &mut cursor {
                        FolderCursor::QResync { modseq, .. }
                        | FolderCursor::Condstore { modseq, .. } => *modseq = value,
                        _ => unreachable!(),
                    }
                }
                let result = decode_cursor(&encoded);
                if crate::types::ModSeq::new(modseq).is_some() {
                    assert_eq!(result.unwrap(), cursor);
                } else {
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.kind(),
                        &AccountErrorKind::SyncState(
                            bifrost_types::SyncStateErrorKind::SchemaIncompatible,
                        ),
                    );
                    assert_eq!(
                        error.scope(),
                        Some(&bifrost_types::ErrorScope::Cursor(scope.clone())),
                    );
                }
            }
        }
    }

    #[test]
    fn decoded_ids_keep_the_submitted_spelling() {
        for submitted in [
            "imap1:5:INBOX:7:9",
            "imap2:05:INBOX:007:009",
            "imap2:5:INBOX:7:9",
            "imap4:05:INBOX:1:007:009",
        ] {
            let id = ObjectId(submitted.to_owned());
            let decoded = decode_object_id(&id, AccountOperation::Hydrate).unwrap();
            assert_eq!(decoded.id, id);
            assert_eq!((decoded.uidvalidity.get(), decoded.uid.get()), (7, 9));
        }
        let synthesized = DecodedObjectId::canonical(
            MailboxName::new("INBOX").unwrap(),
            crate::types::UidValidity::new(7).expect("nonzero epoch"),
            crate::types::Uid::new(9).expect("valid protocol test value"),
        );
        assert_eq!(synthesized.id.0, "imap4:5:INBOX:1:7:9");
    }

    #[test]
    fn legacy_reserved_prefix_folders_remain_literal() {
        let encoded = MailboxName::from_wire("a".into(), b"&AGE-", false).account_id();
        for literal in [encoded.as_str(), "~imap-wire:invalid!"] {
            let folder = MailboxName::new(literal).unwrap();
            let object = ObjectId(format!("imap1:{}:{literal}:7:9", literal.len()));
            let thread = ThreadId(format!("imapthread1:{}:{literal}:7:9", literal.len()));
            assert_eq!(
                decode_object_id(&object, AccountOperation::SyncChanges)
                    .unwrap()
                    .folder,
                folder
            );
            assert_eq!(
                decode_thread_id(&thread, AccountOperation::SyncChanges)
                    .unwrap()
                    .folder,
                folder
            );
            let object = encode_object_id(
                &folder,
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                crate::types::Uid::new(9).expect("valid protocol test value"),
            );
            let thread = encode_thread_id(
                &folder,
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                &UidSet::from_numbers([9]),
            );
            assert!(object.0.starts_with("imap4:"));
            assert!(thread.0.starts_with("imapthread4:"));
            assert_eq!(
                decode_object_id(&object, AccountOperation::SyncChanges)
                    .unwrap()
                    .folder,
                folder
            );
            assert_eq!(
                decode_thread_id(&thread, AccountOperation::SyncChanges)
                    .unwrap()
                    .folder,
                folder
            );
        }
    }

    #[test]
    fn hierarchy_edits_keep_noncanonical_parent_octets() {
        let parent = MailboxName::from_wire("a".into(), b"&AGE-", false);
        let child = parent.child('/', "b").unwrap();
        assert_eq!(child.wire_bytes(false), Some(b"&AGE-/b".as_slice()));
        let recovered = child.parent('/').unwrap().unwrap();
        assert_eq!(recovered, parent);
        assert_eq!(recovered.wire_bytes(false), parent.wire_bytes(false));
        assert!(parent.child('é', "b").is_err());
    }

    #[test]
    fn object_ids_roundtrip_noncanonical_wire_addresses_without_collision() {
        let a = MailboxName::from_wire("a".into(), b"&AGE-", false);
        let b = MailboxName::new("a").unwrap();
        let op = AccountOperation::SyncChanges;
        let a_id = encode_object_id(
            &a,
            crate::types::UidValidity::new(7).expect("nonzero epoch"),
            crate::types::Uid::new(9).expect("valid protocol test value"),
        );
        assert_ne!(
            a_id,
            encode_object_id(
                &b,
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                crate::types::Uid::new(9).expect("valid protocol test value")
            )
        );
        let decoded = decode_object_id(&a_id, op).unwrap();
        assert_eq!(decoded.folder.clone(), a);
        assert_eq!(decoded.folder.wire_bytes(false), Some(b"&AGE-".as_slice()));
        let controls = MailboxName::from_wire("line\r\nbreak".into(), b"line\r\nbreak", true);
        let restored = MailboxName::from_account_id(&controls.account_id()).unwrap();
        assert_eq!(restored.as_str(), controls.as_str());
        assert_eq!(restored.account_id(), controls.account_id());
        assert!(restored.can_reencode());
        let reserved = MailboxName::new("~imap-wire:literal").unwrap();
        assert_eq!(
            MailboxName::from_account_id(&reserved.account_id()).unwrap(),
            reserved
        );
    }

    use super::*;

    #[test]
    fn cursor_envelope_roundtrips_all_tiers() {
        let cursors = [
            FolderCursor::QResync {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                modseq: crate::types::ModSeq::new(99).expect("valid protocol test value"),
                baseline: crate::account::envelope::UidBaseline::Complete(UidSet::from_numbers([
                    1, 2,
                ])),
            },
            FolderCursor::Condstore {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                modseq: crate::types::ModSeq::new(99).expect("valid protocol test value"),
                known_uids: UidSet::from_numbers([1, 3, 4]),
            },
            FolderCursor::Basic {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                uidnext: crate::types::Uid::new(20),
                known_uids: UidSet::from_numbers([1, 2, 10]),
            },
        ];

        for cursor in cursors {
            let change = encode_cursor(CursorScope::Account, &cursor);
            assert_eq!(decode_cursor(&change).expect("decode"), cursor);
        }
    }

    /// An inventory position round-trips for a MODSEQ base, names its walk's
    /// generation, and is refused by the change decoder as a restart of that
    /// folder alone, never the account-wide schema reset an unknown tag is.
    /// A Basic base has no way to report the walked prefix's flag changes,
    /// so it is never offered for resume.
    #[test]
    fn an_inventory_position_resumes_only_through_resume() {
        let scope = CursorScope::Folder(bifrost_types::FolderId("INBOX".into()));
        let uidvalidity = crate::types::UidValidity::new(7).expect("nonzero epoch");
        let progress = InventoryProgress {
            view: Some(WireView::Accept),
            base: FolderCursor::Condstore {
                uidvalidity,
                modseq: crate::types::ModSeq::new(99).expect("valid modseq"),
                known_uids: UidSet::from_numbers([70_000, 70_001]),
            },
            next_ceiling: 4_463,
        };
        let cursor = encode_inventory_progress(scope.clone(), &progress);
        assert_eq!(decode_inventory_progress(&cursor), Some(progress.clone()));
        assert_eq!(
            cursor_identity(&cursor),
            Some(viewed_identity_generation(WireView::Accept, uidvalidity))
        );
        // A position written before views were recorded still decodes as a
        // position (so it keeps its inventory route), of unknown view, and
        // classifies to the historical generation.
        let historical = InventoryProgress {
            view: None,
            ..progress
        };
        let historical_cursor = encode_inventory_progress(scope.clone(), &historical);
        assert_eq!(
            decode_inventory_progress(&historical_cursor),
            Some(historical)
        );
        assert_eq!(
            cursor_identity(&historical_cursor),
            Some(identity_generation(uidvalidity))
        );
        let refused = decode_cursor(&cursor).expect_err("not a change cursor");
        assert!(
            matches!(
                refused.recovery(),
                bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
                    restarted
                )) if *restarted == scope
            ),
            "{refused:?}"
        );

        let basic = encode_inventory_progress(
            scope,
            &InventoryProgress {
                view: Some(WireView::Legacy),
                base: FolderCursor::Basic {
                    uidvalidity,
                    uidnext: crate::types::Uid::new(20),
                    known_uids: UidSet::from_numbers([19]),
                },
                next_ceiling: 18,
            },
        );
        assert_eq!(decode_inventory_progress(&basic), None);
    }

    /// A wire-epoch id, snapshot handle and cursor carry the view they were
    /// minted in. Each view classifies to its own generation, none of them
    /// to the historical four-byte one or the held one, and a historical
    /// spelling decodes with no view and is never promoted to a tagged id.
    #[test]
    fn wire_state_carries_its_view_into_the_generation() {
        let folder = MailboxName::new("INBOX").unwrap();
        let epoch = crate::types::UidValidity::new(7).unwrap();
        let uid = crate::types::Uid::new(9).unwrap();
        let views = [WireView::Legacy, WireView::Rev2, WireView::Accept];
        let mut generations = vec![identity_generation(epoch)];
        for view in views {
            let id = wire_object_id(&folder, view, epoch, uid);
            assert_eq!(id.0, format!("imap4:5:INBOX:{}:7:9", view.code()));
            let decoded = decode_object_id(&id, AccountOperation::Hydrate).unwrap();
            assert_eq!(decoded.view, Some(view));
            assert_eq!(decoded.held, None);
            assert_eq!(decoded.message.object_id(), id);
            let (_, generation) = object_identity(&id).unwrap();
            assert_eq!(generation, viewed_identity_generation(view, epoch));
            generations.push(generation);

            let thread =
                encode_thread_id_in(&folder, None, view, epoch, &UidSet::from_numbers([3]));
            let decoded = decode_thread_id(&thread, AccountOperation::HydrateThread).unwrap();
            assert_eq!(decoded.view, Some(view));

            let cursor = FolderCursor::QResync {
                uidvalidity: epoch,
                modseq: crate::types::ModSeq::new(5).unwrap(),
                baseline: UidBaseline::Complete(UidSet::from_numbers([1, 9])),
            };
            let encoded = encode_cursor_in(CursorScope::Account, Some(view), &cursor);
            assert_eq!(
                decode_viewed_cursor(&encoded).unwrap(),
                (Some(view), cursor)
            );
            assert_eq!(
                cursor_identity(&encoded),
                Some(viewed_identity_generation(view, epoch))
            );
        }
        let held = HeldGeneration::new(1).unwrap();
        generations.push(held_identity_generation(held));
        for (index, generation) in generations.iter().enumerate() {
            assert!(
                generations[index + 1..]
                    .iter()
                    .all(|other| other != generation),
                "{generation:?}"
            );
        }

        let historical = historical_object_id_for_test(&folder, epoch, uid);
        let decoded = decode_object_id(&historical, AccountOperation::Hydrate).unwrap();
        assert_eq!(decoded.view, None);
        assert_eq!(decoded.message.object_id(), historical);
        let thread = historical_thread_id_for_test(&folder, epoch, &UidSet::from_numbers([3]));
        assert_eq!(
            decode_thread_id(&thread, AccountOperation::HydrateThread)
                .unwrap()
                .view,
            None
        );
        for malformed in [
            "imap4:5:INBOX:0:7:9",
            "imap4:5:INBOX:4:7:9",
            "imap4:5:INBOX:7:9",
        ] {
            assert!(
                decode_object_id(&ObjectId(malformed.into()), AccountOperation::Hydrate).is_err(),
                "{malformed}"
            );
        }

        // A held cursor is written unwrapped whatever view is passed, and a
        // wrapper around one is refused as corrupt.
        let held_cursor = FolderCursor::Held {
            generation: held,
            uidvalidity: epoch,
            known_uids: UidSet::default(),
            flags: std::collections::BTreeMap::new(),
            undelivered: UidSet::default(),
        };
        let encoded = encode_cursor_in(CursorScope::Account, Some(WireView::Accept), &held_cursor);
        assert_eq!(decode_viewed_cursor(&encoded).unwrap(), (None, held_cursor));
        let mut wrapped = MAGIC.to_vec();
        wrapped.extend_from_slice(&[VIEW_TAG, WireView::Accept.code()]);
        wrapped.extend_from_slice(&encoded.server_state.bytes[MAGIC.len()..]);
        assert!(decode_viewed_folder_cursor(&wrapped).is_err());
    }

    /// Every spelling the decoder accepts classifies to its folder and
    /// UIDVALIDITY, so consumer rows stored under legacy or non-canonical ids
    /// need no migration; a cursor of the same UIDVALIDITY classifies to the
    /// same generation, and a different UIDVALIDITY to a different one.
    #[test]
    fn ids_and_cursors_classify_to_their_folder_generation() {
        let inbox = bifrost_types::MembershipScope::Folder(bifrost_types::FolderId("INBOX".into()));
        let seven = identity_generation(crate::types::UidValidity::new(7).expect("nonzero"));
        for spelling in [
            "imap1:5:INBOX:7:9",
            "imap2:05:INBOX:007:009",
            "imap2:5:INBOX:7:9",
        ] {
            assert_eq!(
                object_identity(&ObjectId(spelling.into())),
                Some((inbox.clone(), seven.clone())),
                "{spelling}"
            );
        }
        let eight = object_identity(&ObjectId("imap2:5:INBOX:8:9".into()))
            .expect("classifies")
            .1;
        assert_ne!(eight, seven);
        for foreign in ["imap1:INBOX:1:2", "jmap:abc", "imap2:5:INBOX:0:9"] {
            assert_eq!(
                object_identity(&ObjectId(foreign.into())),
                None,
                "{foreign}"
            );
        }

        // A cursor written before views were recorded classifies with the ids
        // of its time.
        let cursor = encode_cursor_in(
            CursorScope::Folder(bifrost_types::FolderId("INBOX".into())),
            None,
            &FolderCursor::Basic {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                uidnext: None,
                known_uids: UidSet::from_numbers([9]),
            },
        );
        assert_eq!(cursor_identity(&cursor), Some(seven));
        let mut foreign = cursor;
        foreign.server_state.protocol = ProtocolKind::Jmap;
        assert_eq!(cursor_identity(&foreign), None);
    }

    #[test]
    fn cursor_envelope_rejects_version_drift() {
        let mut change = encode_cursor(
            CursorScope::Account,
            &FolderCursor::QResync {
                uidvalidity: crate::types::UidValidity::new(1).expect("nonzero epoch"),
                modseq: crate::types::ModSeq::new(2).expect("valid protocol test value"),
                baseline: crate::account::envelope::UidBaseline::Complete(UidSet::default()),
            },
        );
        change.server_state.envelope_version =
            bifrost_types::PayloadVersion::new(ENVELOPE_VERSION + 1);
        let err = decode_cursor(&change).expect_err("should fail on version mismatch");
        assert!(
            matches!(
                err.kind(),
                AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::SchemaIncompatible)
            ),
            "unexpected kind: {:?}",
            err.kind()
        );
    }

    #[test]
    fn qresync_cursor_decodes_legacy_payload_without_known_uids() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.push(1);
        push_u32(&mut bytes, 7);
        push_u64(&mut bytes, 99);

        let cursor = decode_folder_cursor(&bytes).expect("decode legacy qresync");
        assert_eq!(
            cursor,
            FolderCursor::QResync {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                modseq: crate::types::ModSeq::new(99).expect("valid protocol test value"),
                baseline: crate::account::envelope::UidBaseline::Legacy(UidSet::default()),
            }
        );
    }

    #[test]
    fn qresync_cursor_decodes_mid_pr_payload_without_complete_flag() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.push(1);
        push_u32(&mut bytes, 7);
        push_u64(&mut bytes, 99);
        encode_uid_set(&mut bytes, &UidSet::from_numbers([1, 2]));

        let cursor = decode_folder_cursor(&bytes).expect("decode mid-pr qresync");
        assert_eq!(
            cursor,
            FolderCursor::QResync {
                uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
                modseq: crate::types::ModSeq::new(99).expect("valid protocol test value"),
                baseline: crate::account::envelope::UidBaseline::Complete(UidSet::from_numbers([
                    1, 2
                ])),
            }
        );
    }

    #[test]
    fn qresync_cursor_roundtrips_incomplete_baseline() {
        let cursor = FolderCursor::QResync {
            uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
            modseq: crate::types::ModSeq::new(99).expect("valid protocol test value"),
            baseline: crate::account::envelope::UidBaseline::Legacy(UidSet::default()),
        };
        let change = encode_cursor(CursorScope::Account, &cursor);
        assert_eq!(decode_cursor(&change).expect("decode"), cursor);
    }

    #[test]
    fn cursor_uid_set_rejects_backwards_range() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.push(3); // Basic
        push_u32(&mut bytes, 7); // uidvalidity
        push_u32(&mut bytes, 20); // uidnext
        push_u32(&mut bytes, 1); // one range
        push_u32(&mut bytes, 10); // start
        push_u32(&mut bytes, 5); // end < start, end != 0 -> malformed
        let err = decode_folder_cursor(&bytes).expect_err("backwards range must be rejected");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::SchemaIncompatible)
        ));
    }

    #[test]
    fn cursor_uid_set_rejects_zero_without_panicking() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.push(3); // Basic
        push_u32(&mut bytes, 7); // uidvalidity
        push_u32(&mut bytes, 20); // uidnext
        push_u32(&mut bytes, 1); // one range
        push_u32(&mut bytes, 0); // invalid zero start
        push_u32(&mut bytes, 0); // single-UID sentinel
        let err = decode_folder_cursor(&bytes).expect_err("zero UID must be rejected");
        assert!(is_schema_incompatible(&err));
    }

    #[test]
    fn cursor_uid_set_does_not_reserve_from_an_untrusted_count() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.push(3); // Basic
        push_u32(&mut bytes, 7); // uidvalidity
        push_u32(&mut bytes, 20); // uidnext
        push_u32(&mut bytes, u32::MAX); // impossible declared range count
        let err = decode_folder_cursor(&bytes).expect_err("truncated uid set");
        assert!(is_schema_incompatible(&err));
    }

    #[test]
    fn object_ids_tolerate_colons_in_folder_names() {
        let folder = MailboxName::new("Work:Clients").expect("valid folder");
        let id = encode_object_id(
            &folder,
            crate::types::UidValidity::new(10).expect("nonzero epoch"),
            crate::types::Uid::new(42).expect("valid protocol test value"),
        );
        let decoded = decode_object_id(&id, AccountOperation::Hydrate).expect("object id");
        assert_eq!(decoded.folder.clone(), folder);
        assert_eq!(
            decoded.uidvalidity,
            crate::types::UidValidity::new(10).expect("valid protocol test value")
        );
        assert_eq!(
            decoded.uid,
            crate::types::Uid::new(42).expect("valid protocol test value")
        );
    }

    #[test]
    fn server_thread_handles_are_account_scoped_and_reject_criteria_injection() {
        let folder = MailboxName::new("Team: replies").unwrap();
        let thread =
            encode_server_thread_id(Some("T-key"), Some(crate::types::GmailThreadId::new(99)))
                .unwrap();
        assert_eq!(thread.0, "imapnative2:objectid:T-key");
        let native = decode_server_thread_id(&thread, AccountOperation::HydrateThread)
            .unwrap()
            .unwrap();
        assert_eq!(native.kind, NativeThreadKind::ObjectId);
        assert_eq!(native.criteria, "THREADID T-key");
        let gmail =
            encode_server_thread_id(None, Some(crate::types::GmailThreadId::new(99))).unwrap();
        let native = decode_server_thread_id(&gmail, AccountOperation::HydrateThread)
            .unwrap()
            .unwrap();
        assert_eq!(native.kind, NativeThreadKind::Gmail);
        assert_eq!(native.criteria, "X-GM-THRID 99");
        assert!(encode_server_thread_id(None, None).is_none());
        for key in ["", "T-key ALL", "T-key\r\nNOOP"] {
            let thread = encode_server_thread_id(Some(key), None).unwrap();
            assert!(decode_server_thread_id(&thread, AccountOperation::HydrateThread).is_err());
        }
        let snapshot = encode_thread_id(
            &folder,
            crate::types::UidValidity::new(7).expect("nonzero epoch"),
            &crate::types::set::UidSet::from_numbers([1, 9]),
        );
        assert!(
            decode_server_thread_id(&snapshot, AccountOperation::HydrateThread)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            decode_thread_id(&snapshot, AccountOperation::HydrateThread)
                .unwrap()
                .uids,
            crate::types::set::UidSet::from_numbers([1, 9])
        );
    }

    #[test]
    fn thread_id_tolerates_colons_in_folder_names() {
        let folder = MailboxName::new("Work:Clients").expect("valid folder");
        let id = encode_thread_id(
            &folder,
            crate::types::UidValidity::new(10).expect("nonzero epoch"),
            &crate::types::set::UidSet::from_numbers([3, 1, 3]),
        );
        let decoded = decode_thread_id(&id, AccountOperation::HydrateThread).expect("thread id");
        assert_eq!(decoded.folder.clone(), folder);
        assert_eq!(
            decoded.uidvalidity,
            crate::types::UidValidity::new(10).expect("valid protocol test value")
        );
        assert_eq!(decoded.uids.to_uids(), vec![1, 3]);
    }

    /// UID 0 is not an RFC 9051 `nz-number` and this crate never mints it.
    /// Accepting it at decode used to open a family of downstream holes:
    /// a wire operand cannot carry 0, so a mixed
    /// mutation batch reported a fabricated `Succeeded(Applied)` for the
    /// uid-0 id, an all-zero group produced NO outcome for its ids, and
    /// `open_raw_rfc822` turned a uid-0 id into a successful empty stream.
    /// Rejecting at the decode boundary closes them all at once.
    #[test]
    fn object_and_thread_ids_reject_uid_zero_and_uidvalidity_zero() {
        let err = decode_object_id(
            &ObjectId("imap1:5:INBOX:7:0".into()),
            AccountOperation::Hydrate,
        )
        .expect_err("uid 0 must be rejected");
        assert!(is_malformed(&err), "kind: {:?}", err.kind());
        let err = decode_object_id(
            &ObjectId("imap1:5:INBOX:0:7".into()),
            AccountOperation::Hydrate,
        )
        .expect_err("uidvalidity 0 must be rejected");
        assert!(is_malformed(&err), "kind: {:?}", err.kind());
        let err = decode_thread_id(
            &ThreadId("imapthread1:5:INBOX:7:1,0,3".into()),
            AccountOperation::HydrateThread,
        )
        .expect_err("thread uid 0 must be rejected");
        assert!(is_malformed(&err), "kind: {:?}", err.kind());
        let err = decode_thread_id(
            &ThreadId("imapthread1:5:INBOX:0:1,3".into()),
            AccountOperation::HydrateThread,
        )
        .expect_err("thread uidvalidity 0 must be rejected");
        assert!(is_malformed(&err), "kind: {:?}", err.kind());
    }

    fn is_schema_incompatible(err: &AccountError) -> bool {
        matches!(
            err.kind(),
            AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::SchemaIncompatible)
        )
    }

    fn is_malformed(err: &AccountError) -> bool {
        matches!(
            err.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        )
    }

    // A cursor minted by another protocol must never be decoded as IMAP
    // bytes: the protocol tag is checked before the payload is touched.
    #[test]
    fn cursor_envelope_rejects_a_foreign_protocol_tag() {
        let mut change = encode_cursor(
            CursorScope::Account,
            &FolderCursor::Basic {
                uidvalidity: crate::types::UidValidity::new(1).expect("nonzero epoch"),
                uidnext: crate::types::Uid::new(2),
                known_uids: UidSet::default(),
            },
        );
        change.server_state.protocol = ProtocolKind::Jmap;
        let err = decode_cursor(&change).expect_err("foreign protocol must be rejected");
        assert!(is_schema_incompatible(&err), "kind: {:?}", err.kind());
    }

    #[test]
    fn cursor_payload_rejects_bad_magic_and_unknown_tag() {
        let mut wrong_magic = b"NOTMAGIC".to_vec();
        wrong_magic.push(1);
        let err = decode_folder_cursor(&wrong_magic).expect_err("magic mismatch");
        assert!(is_schema_incompatible(&err));

        let mut unknown_tag = MAGIC.to_vec();
        unknown_tag.push(9);
        let err = decode_folder_cursor(&unknown_tag).expect_err("unknown tag");
        assert!(is_schema_incompatible(&err));

        // Magic present but nothing after it: the tag read itself is short.
        let err = decode_folder_cursor(&MAGIC[..]).expect_err("missing tag");
        assert!(is_schema_incompatible(&err));
    }

    #[test]
    fn cursor_payload_rejects_truncated_fields() {
        // Condstore declares a u64 modseq that is not there.
        let mut bytes = MAGIC.to_vec();
        bytes.push(2);
        push_u32(&mut bytes, 7);
        bytes.extend_from_slice(&[0u8; 3]);
        let err = decode_folder_cursor(&bytes).expect_err("truncated modseq");
        assert!(is_schema_incompatible(&err));

        // Basic declares two UID ranges but supplies bytes for one.
        let mut bytes = MAGIC.to_vec();
        bytes.push(3);
        push_u32(&mut bytes, 7);
        push_u32(&mut bytes, 20);
        push_u32(&mut bytes, 2);
        push_u32(&mut bytes, 1);
        push_u32(&mut bytes, 5);
        let err = decode_folder_cursor(&bytes).expect_err("truncated uid set");
        assert!(is_schema_incompatible(&err));
    }

    #[test]
    fn object_id_decode_rejects_malformed_shapes() {
        for bad in [
            "not-an-imap-id",
            "imap1",
            "imap1:INBOX:1:2",
            "imap1:x:INBOX:1:2",
            "imap1:99:INBOX:1:2",
            "imap1:5:INBOXX1:2",
            "imap1:5:INBOX:1:2:3",
            "imap1:5:INBOX:notanumber:2",
            "imap1:5:INBOX:1",
        ] {
            let err = decode_object_id(&ObjectId(bad.to_owned()), AccountOperation::Hydrate)
                .err()
                .unwrap_or_else(|| panic!("{bad} must not decode"));
            assert!(is_malformed(&err), "{bad}: kind {:?}", err.kind());
        }
    }

    #[test]
    fn object_id_roundtrips_a_multibyte_folder_name() {
        // The length prefix is a BYTE count, so a folder whose name is not
        // pure ASCII must still slice back out on a char boundary.
        let folder = MailboxName::new("Ünread/Läst").expect("valid folder");
        let id = encode_object_id(
            &folder,
            crate::types::UidValidity::new(3).expect("nonzero epoch"),
            crate::types::Uid::new(9).expect("valid protocol test value"),
        );
        let decoded =
            decode_object_id(&id, AccountOperation::Hydrate).expect("multibyte folder decodes");
        assert_eq!(decoded.folder.clone(), folder);
        assert_eq!(
            decoded.uidvalidity,
            crate::types::UidValidity::new(3).expect("valid protocol test value")
        );
        assert_eq!(
            decoded.uid,
            crate::types::Uid::new(9).expect("valid protocol test value")
        );
    }

    #[test]
    fn thread_id_decode_rejects_empty_and_non_numeric_uid_sets() {
        let err = decode_thread_id(
            &ThreadId("imapthread1:5:INBOX:10:".to_owned()),
            AccountOperation::HydrateThread,
        )
        .expect_err("empty uid set");
        assert!(is_malformed(&err));

        let err = decode_thread_id(
            &ThreadId("imapthread1:5:INBOX:10:1,x".to_owned()),
            AccountOperation::HydrateThread,
        )
        .expect_err("non-numeric uid");
        assert!(is_malformed(&err));

        let err = decode_thread_id(
            &ThreadId("imapthread1:5:INBOX".to_owned()),
            AccountOperation::HydrateThread,
        )
        .expect_err("missing uid field");
        assert!(is_malformed(&err));
    }
}
