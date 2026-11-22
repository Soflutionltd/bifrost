use bifrost_types::FlagSet;
use std::collections::{HashMap, HashSet};

use bifrost_types::FlagOp;

use crate::types::GmailLabel;

pub(crate) const LABEL_UNREAD: &str = "UNREAD";
pub(crate) const LABEL_STARRED: &str = "STARRED";
pub(crate) const LABEL_DRAFT: &str = "DRAFT";
pub(crate) const LABEL_SENT: &str = "SENT";
pub(crate) const LABEL_IMPORTANT: &str = "IMPORTANT";

/// Gmail's mutually exclusive display containers.
///
/// Gmail shows a message in whichever of these it carries, whatever
/// else is also attached: a spam message filed into a user label is
/// still rendered under Spam. So a relocation has to strip every one
/// of them the message is *not* moving into; adding the destination
/// alone is a no-op from the user's point of view.
pub(crate) const LABEL_INBOX: &str = "INBOX";
pub(crate) const LABEL_SPAM: &str = "SPAM";
pub(crate) const LABEL_TRASH: &str = "TRASH";
const EXCLUSIVE_CONTAINERS: [&str; 3] = [LABEL_INBOX, LABEL_SPAM, LABEL_TRASH];

/// Synthetic bifrost container id for Gmail archive.
///
/// Gmail models archive as the *absence* of every exclusive container
/// rather than as a label, so `containers_list` synthesises this id
/// purely to give the role table an `Archive` entry. It is not a real
/// Gmail label id and must never reach `addLabelIds` - Gmail rejects
/// the modify if it does.
pub(crate) const ARCHIVE_ID: &str = "archive";

pub(crate) fn is_archive_id(id: &str) -> bool {
    id.eq_ignore_ascii_case(ARCHIVE_ID)
}

/// Known provider system labels; parsing is ASCII-case-insensitive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemLabel {
    Inbox,
    Sent,
    Draft,
    Trash,
    Spam,
    Unread,
    Starred,
    Important,
    Chat,
}

/// Parse known system ids once; opaque user ids retain their exact spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GmailLabelId<'a> {
    System(SystemLabel),
    Category(&'a str),
    User(&'a str),
}

impl<'a> GmailLabelId<'a> {
    pub(crate) fn parse(id: &'a str) -> Self {
        for (name, system) in [
            (LABEL_INBOX, SystemLabel::Inbox),
            (LABEL_SENT, SystemLabel::Sent),
            (LABEL_DRAFT, SystemLabel::Draft),
            (LABEL_TRASH, SystemLabel::Trash),
            (LABEL_SPAM, SystemLabel::Spam),
            (LABEL_UNREAD, SystemLabel::Unread),
            (LABEL_STARRED, SystemLabel::Starred),
            (LABEL_IMPORTANT, SystemLabel::Important),
            ("CHAT", SystemLabel::Chat),
        ] {
            if id.eq_ignore_ascii_case(name) {
                return Self::System(system);
            }
        }
        if id
            .get(.."CATEGORY_".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CATEGORY_"))
        {
            Self::Category(id)
        } else {
            Self::User(id)
        }
    }

    pub(crate) fn role(self) -> Option<bifrost_types::FolderRole> {
        use bifrost_types::FolderRole;
        match self {
            Self::System(SystemLabel::Inbox) => Some(FolderRole::Inbox),
            Self::System(SystemLabel::Sent) => Some(FolderRole::Sent),
            Self::System(SystemLabel::Draft) => Some(FolderRole::Drafts),
            Self::System(SystemLabel::Trash) => Some(FolderRole::Trash),
            Self::System(SystemLabel::Spam) => Some(FolderRole::Spam),
            _ => None,
        }
    }

    fn is_writable(self) -> bool {
        !matches!(self, Self::System(SystemLabel::Draft | SystemLabel::Sent))
    }

    fn flag(self) -> Option<GmailFlag<'a>> {
        match self {
            Self::System(SystemLabel::Starred) => Some(GmailFlag::Flagged),
            Self::System(SystemLabel::Draft) => Some(GmailFlag::Draft),
            Self::System(SystemLabel::Important) => Some(GmailFlag::Important),
            Self::System(_) => None,
            Self::Category(id) | Self::User(id) => Some(GmailFlag::Label {
                id,
                advisory_name: id,
            }),
        }
    }
}

pub(crate) fn container_search_operator(id: &str) -> Option<&'static str> {
    if is_archive_id(id) {
        return Some("-in:inbox -in:sent -in:drafts -in:trash -in:spam");
    }
    match GmailLabelId::parse(id) {
        GmailLabelId::System(SystemLabel::Inbox) => Some("in:inbox"),
        GmailLabelId::System(SystemLabel::Sent) => Some("in:sent"),
        GmailLabelId::System(SystemLabel::Draft) => Some("in:drafts"),
        GmailLabelId::System(SystemLabel::Trash) => Some("in:trash"),
        GmailLabelId::System(SystemLabel::Spam) => Some("in:spam"),
        _ => None,
    }
}

/// Missing or unknown native types are not proof of user ownership. Outlook
/// users expect system labels to survive exact flag replacement, and unknown
/// labels must receive the same conservative treatment. Category flags remain
/// explicitly writable through Add/Remove without becoming user-owned labels.
pub(crate) fn label_is_user(label: &GmailLabel) -> bool {
    label.label_type == Some(crate::types::GmailLabelType::User)
}

/// The single Gmail relocation rule, shared by the bulk driver and the
/// single-object builders so a consumer cannot get different wire
/// semantics depending on which entry point it reached.
///
/// "Move into `destination`" lowers to: add `destination` (unless it is
/// the synthetic archive, which has no label to add), and remove every
/// exclusive display container that is not the destination itself.
///
/// - `INBOX` -> add INBOX, drop SPAM + TRASH (un-spam / un-trash).
/// - `archive` -> add nothing, drop INBOX + SPAM + TRASH.
/// - a user label -> add it, drop INBOX + SPAM + TRASH, so filing a
///   spammed or trashed message actually takes it out of Spam / Trash.
/// - `SPAM` / `TRASH` -> add it, drop the other two.
pub(crate) fn move_placement_patch(destination: &str, source: Option<&str>) -> LabelPatch {
    let canonical_destination = EXCLUSIVE_CONTAINERS
        .iter()
        .find(|container| destination.eq_ignore_ascii_case(container))
        .copied()
        .unwrap_or(destination);
    let add_label_ids = if is_archive_id(canonical_destination) {
        Vec::new()
    } else {
        vec![canonical_destination.to_string()]
    };
    let mut remove_label_ids: Vec<String> = EXCLUSIVE_CONTAINERS
        .iter()
        .filter(|container| !destination.eq_ignore_ascii_case(container))
        .map(|container| (*container).to_string())
        .collect();
    if let Some(source) = source {
        let redundant = is_archive_id(source)
            // Opaque user ids are exact: Outlook users moving between labels
            // that differ only in case still expect the source label removed.
            || GmailLabelId::parse(source) == GmailLabelId::parse(destination)
            || remove_label_ids
                .iter()
                .any(|id| GmailLabelId::parse(id) == GmailLabelId::parse(source));
        if !redundant {
            remove_label_ids.push(source.to_string());
        }
    }
    LabelPatch {
        add_label_ids,
        remove_label_ids,
        unsupported_flags: Vec::new(),
        unsupported_operation: false,
    }
}

const FLAG_SEEN: &str = "\\Seen";
const FLAG_FLAGGED: &str = "\\Flagged";
const FLAG_DRAFT: &str = "\\Draft";
const FLAG_IMPORTANT: &str = "$Important";
const USER_LABEL_FLAG_PREFIX: &str = "$gmail-label:";

/// One syntax owner for writes, observations and vocabulary refresh. Empty ids
/// are malformed; names are advisory and may be empty or contain colons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GmailFlag<'a> {
    Seen,
    Flagged,
    Draft,
    Important,
    Label { id: &'a str, advisory_name: &'a str },
    Unknown(&'a str),
}

impl<'a> GmailFlag<'a> {
    pub(crate) fn parse(value: &'a str) -> Self {
        for (token, flag) in [
            (FLAG_SEEN, Self::Seen),
            (FLAG_FLAGGED, Self::Flagged),
            (FLAG_DRAFT, Self::Draft),
            (FLAG_IMPORTANT, Self::Important),
        ] {
            if value.eq_ignore_ascii_case(token) {
                return flag;
            }
        }
        if let Some((id, advisory_name)) = value
            .strip_prefix(USER_LABEL_FLAG_PREFIX)
            .and_then(|rest| rest.split_once(':'))
            .filter(|(id, _)| !id.is_empty())
        {
            Self::Label { id, advisory_name }
        } else {
            Self::Unknown(value)
        }
    }
}

impl std::fmt::Display for GmailFlag<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Seen => f.write_str(FLAG_SEEN),
            Self::Flagged => f.write_str(FLAG_FLAGGED),
            Self::Draft => f.write_str(FLAG_DRAFT),
            Self::Important => f.write_str(FLAG_IMPORTANT),
            Self::Label { id, advisory_name } => {
                write!(f, "{USER_LABEL_FLAG_PREFIX}{id}:{advisory_name}")
            }
            Self::Unknown(value) => f.write_str(value),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LabelPatch {
    pub(crate) add_label_ids: Vec<String>,
    pub(crate) remove_label_ids: Vec<String>,
    pub(crate) unsupported_flags: Vec<String>,
    pub(crate) unsupported_operation: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CanonicalFlags {
    pub(crate) flags: Vec<String>,
    pub(crate) hash: u64,
}

pub(crate) type LabelNameIndex = HashMap<String, String>;

pub(crate) fn label_name_index(labels: &[GmailLabel]) -> LabelNameIndex {
    labels
        .iter()
        .map(|label| (label.id.clone(), label.name.clone()))
        .collect()
}

pub(crate) fn canonical_flags(label_ids: &[String], labels: &[GmailLabel]) -> CanonicalFlags {
    let names_by_id = label_name_index(labels);
    canonical_flags_indexed(label_ids, &names_by_id)
}

pub(crate) fn canonical_flags_indexed(
    label_ids: &[String],
    names_by_id: &LabelNameIndex,
) -> CanonicalFlags {
    let mut flags = Vec::new();

    if !label_ids
        .iter()
        .any(|label| label.eq_ignore_ascii_case(LABEL_UNREAD))
    {
        flags.push(FLAG_SEEN.to_string());
    }

    for label_id in label_ids {
        if let Some(mut flag) = GmailLabelId::parse(label_id).flag() {
            if let GmailFlag::Label { id, .. } = flag {
                let advisory_name = names_by_id.get(label_id).map(String::as_str).unwrap_or(id);
                flag = GmailFlag::Label { id, advisory_name };
            }
            flags.push(flag.to_string());
        }
    }

    flags.sort();
    flags.dedup();
    let hash = bifrost_types::canonical_flags_hash(flags.iter().cloned().map(shared_flag));
    CanonicalFlags { flags, hash }
}

// Provider label ids and advisory names are opaque. A user expects a
// case-only label difference to survive hydration and a later flag edit.
fn shared_flag(value: String) -> bifrost_types::Flag {
    if matches!(GmailFlag::parse(&value), GmailFlag::Label { .. }) {
        bifrost_types::Flag::literal(value)
    } else {
        value.into()
    }
}

pub(crate) fn flag_set_indexed(label_ids: &[String], names_by_id: &LabelNameIndex) -> FlagSet {
    canonical_flags_indexed(label_ids, names_by_id)
        .flags
        .into_iter()
        .map(shared_flag)
        .collect()
}

pub(crate) fn flag_set(label_ids: &[String], labels: &[GmailLabel]) -> FlagSet {
    canonical_flags(label_ids, labels)
        .flags
        .into_iter()
        .map(shared_flag)
        .collect()
}

pub(crate) fn translate_flag_op(op: &FlagOp, labels: &[GmailLabel]) -> LabelPatch {
    match op {
        FlagOp::Add(flags) => patch_from_sets(flags, &FlagSet::new(), labels),
        FlagOp::Remove(flags) => patch_from_sets(&FlagSet::new(), flags, labels),
        FlagOp::Patch { add, remove } => patch_from_sets(add, remove, labels),
        FlagOp::Set(flags) => patch_for_set(flags, labels),
        _ => LabelPatch {
            // Future operations are refusals, never consumer-visible flag tokens.
            unsupported_operation: true,
            ..LabelPatch::default()
        },
    }
}

fn patch_for_set(flags: &FlagSet, labels: &[GmailLabel]) -> LabelPatch {
    let mut add = FlagSet::new();
    let mut remove = FlagSet::new();

    if contains_flag(flags, FLAG_SEEN) {
        add.insert(FLAG_SEEN.to_string());
    } else {
        remove.insert(FLAG_SEEN.to_string());
    }

    for flag in [FLAG_FLAGGED, FLAG_IMPORTANT] {
        if contains_flag(flags, flag) {
            add.insert(flag.to_string());
        } else {
            remove.insert(flag.to_string());
        }
    }

    // `Set` means "the flag set is exactly this", so an omitted user label
    // has to be removed, not just left alone. We cannot know which labels
    // the message currently carries from here, so the patch names every
    // user label in the vocabulary - `batchModify` ignores removals for
    // labels a message does not have. Consequence to keep in mind:
    // `remove_label_ids` scales with the account's user label count, not
    // with the size of the incoming flag set. Gmail documents a cap of 100
    // label ids per update, and an account's label vocabulary is allowed to
    // be much larger than that, so the submitter splits the list across
    // several `batchModify` bodies rather than letting a label-heavy
    // account 400 on every exact-set - see `mutation::batch_modify_bodies`.
    //
    // Read-back-then-diff was weighed as the replacement and rejected on
    // correctness, not on effort. One `LabelPatch` is computed ONCE per
    // mutation and applied to up to 1000 ids in a single `batchModify`,
    // which is only sound because this patch is state-independent: it
    // asserts the same absolute set for every target regardless of what
    // any of them currently carries, so it is idempotent and immune to a
    // concurrent label change landing between the decision and the write.
    // A diffed patch is per-message by construction, so it would (a) need
    // a `messages.get` per target, at the quota cost declared in client.rs,
    // to learn current state, against a request body of a few KB, (b) shatter one
    // `batchModify` into one call per distinct diff, and (c) open a
    // lost-update window this shape does not have: a label added by
    // another client after the read is absent from the diff's
    // `removeLabelIds` and survives an exact-set that was supposed to
    // clear it. The engine's read-back guard does not close that window
    // either, since it verifies AFTER the write rather than supplying
    // pre-state. Trading a few KB of body for N reads, N writes and a
    // race is not a trade; the body size stays.
    //
    // The `user` filter is the point of this loop and is NOT the same
    // mistake as type-filtering `user_label_id_from_flag`. Gmail's
    // classifier owns the `CATEGORY_*` system labels; stripping them on
    // every `Set` would fight it. Those flags therefore round-trip as
    // no-ops here: resolvable (so they never poison `unsupported_flags`),
    // but never added or removed by an exact-set operation.
    for label in labels.iter().filter(|label| label_is_user(label)) {
        let flag = GmailFlag::Label {
            id: &label.id,
            advisory_name: &label.name,
        }
        .to_string();
        if flags.iter().any(|candidate| {
            user_label_id_from_flag(candidate, labels).as_deref() == Some(label.id.as_str())
        }) {
            add.insert(shared_flag(flag));
        } else {
            remove.insert(shared_flag(flag));
        }
    }

    for flag in flags {
        // Unknown flags land in `add` so the reverse translation reports
        // them as unsupported. So do flags that ASSERT a read-only Gmail
        // projection (`\Draft`, a crafted `$gmail-label:SENT:...`): Gmail
        // refuses DRAFT and SENT in either label list, so an exact-set
        // demanding them cannot be honoured and must say so rather than
        // report a state it never reached.
        //
        // Their OMISSION from an exact set is deliberately not reported.
        // Draft-ness and sent-ness are structural in Gmail, not toggles;
        // an exact set that omits them is the ordinary case for every
        // ordinary message, and reporting each one as partially applied
        // would make `Applied` unreachable for `FlagOp::Set` forever
        // while saying nothing a consumer could act on. The residual gap
        // - a Set that omits `\Draft` against a message that really is a
        // draft - needs a read-back the translation layer does not have,
        // which makes it a `bifrost-sync` question rather than a Gmail
        // translation one. Accepted, not open.
        if !is_known_flag(flag, labels) || asserts_read_only_state(flag, labels) {
            add.insert(flag.clone());
        }
    }

    patch_from_sets(&add, &remove, labels)
}

fn patch_from_sets(
    add_flags: &FlagSet,
    remove_flags: &FlagSet,
    labels: &[GmailLabel],
) -> LabelPatch {
    let mut patch = LabelPatch::default();
    for flag in add_flags {
        match flag_to_add_label(flag, labels) {
            FlagTranslation::Add(label) => push_unique(&mut patch.add_label_ids, label),
            FlagTranslation::Remove(label) => push_unique(&mut patch.remove_label_ids, label),
            FlagTranslation::Unsupported(flag) => push_unique(&mut patch.unsupported_flags, flag),
        }
    }
    for flag in remove_flags {
        match flag_to_remove_label(flag, labels) {
            FlagTranslation::Add(label) => push_unique(&mut patch.add_label_ids, label),
            FlagTranslation::Remove(label) => push_unique(&mut patch.remove_label_ids, label),
            FlagTranslation::Unsupported(flag) => push_unique(&mut patch.unsupported_flags, flag),
        }
    }
    patch.add_label_ids.sort();
    patch.remove_label_ids.sort();
    patch.unsupported_flags.sort();
    patch
}

enum FlagTranslation {
    Add(String),
    Remove(String),
    Unsupported(String),
}

fn flag_to_add_label(flag: &str, labels: &[GmailLabel]) -> FlagTranslation {
    if eq_flag(flag, FLAG_SEEN) {
        FlagTranslation::Remove(LABEL_UNREAD.to_string())
    } else if eq_flag(flag, FLAG_FLAGGED) {
        FlagTranslation::Add(LABEL_STARRED.to_string())
    } else if eq_flag(flag, FLAG_DRAFT) {
        FlagTranslation::Unsupported(flag.to_string())
    } else if eq_flag(flag, FLAG_IMPORTANT) {
        FlagTranslation::Add(LABEL_IMPORTANT.to_string())
    } else if let Some(label_id) = user_label_id_from_flag(flag, labels) {
        if is_read_only_label(&label_id) {
            FlagTranslation::Unsupported(flag.to_string())
        } else {
            FlagTranslation::Add(label_id)
        }
    } else {
        FlagTranslation::Unsupported(flag.to_string())
    }
}

fn flag_to_remove_label(flag: &str, labels: &[GmailLabel]) -> FlagTranslation {
    if eq_flag(flag, FLAG_SEEN) {
        FlagTranslation::Add(LABEL_UNREAD.to_string())
    } else if eq_flag(flag, FLAG_FLAGGED) {
        FlagTranslation::Remove(LABEL_STARRED.to_string())
    } else if eq_flag(flag, FLAG_DRAFT) {
        FlagTranslation::Unsupported(flag.to_string())
    } else if eq_flag(flag, FLAG_IMPORTANT) {
        FlagTranslation::Remove(LABEL_IMPORTANT.to_string())
    } else if let Some(label_id) = user_label_id_from_flag(flag, labels) {
        if is_read_only_label(&label_id) {
            FlagTranslation::Unsupported(flag.to_string())
        } else {
            FlagTranslation::Remove(label_id)
        }
    } else {
        FlagTranslation::Unsupported(flag.to_string())
    }
}

/// Gmail's `DRAFT` and `SENT` are read-only projections of a message's
/// structure, not labels a client may attach or detach: `batchModify`
/// answers 400 for either id in `addLabelIds` or in `removeLabelIds`.
///
/// They therefore never reach the wire. That is only half the answer -
/// a flag we cannot send is a flag we did not apply, so the translation
/// routes them into `unsupported_flags` rather than dropping them, and
/// the mutation driver reports the incomplete result instead of a
/// success it never achieved.
fn is_read_only_label(label: &str) -> bool {
    !GmailLabelId::parse(label).is_writable()
}

/// True when `flag` asserts that a read-only Gmail projection is present.
fn asserts_read_only_state(flag: &str, labels: &[GmailLabel]) -> bool {
    eq_flag(flag, FLAG_DRAFT)
        || user_label_id_from_flag(flag, labels).is_some_and(|id| is_read_only_label(&id))
}

/// Resolve a `$gmail-label:<id>:<name>` flag back to a writable Gmail label.
///
/// The id is the stable key and the embedded display name is advisory, so
/// a label renamed on the server between the read that minted the flag and
/// the write that replays it still resolves. Splitting on the *first* `:`
/// after the prefix is deliberate: ids never contain a colon, names may.
///
/// Only user labels and Gmail's `CATEGORY_*` system labels resolve through
/// this generic flag spelling. `canonical_flags` emits it for both groups,
/// so filtering to user labels alone would break category round-trips. The
/// other system labels already have dedicated meanings (or are structural),
/// and accepting a caller-forged spelling such as `$gmail-label:TRASH:TRASH`
/// would bypass `move_placement_patch` or contradict `\\Seen` translation.
fn user_label_id_from_flag(flag: &str, labels: &[GmailLabel]) -> Option<String> {
    let GmailFlag::Label { id, .. } = GmailFlag::parse(flag) else {
        return None;
    };
    labels
        .iter()
        .find(|label| label.id == id && (label_is_user(label) || is_category_label_id(&label.id)))
        .map(|label| label.id.clone())
}

fn is_category_label_id(id: &str) -> bool {
    matches!(GmailLabelId::parse(id), GmailLabelId::Category(_))
}

fn contains_flag(flags: &FlagSet, needle: &str) -> bool {
    flags.iter().any(|flag| eq_flag(flag, needle))
}

fn is_known_flag(flag: &str, labels: &[GmailLabel]) -> bool {
    eq_flag(flag, FLAG_SEEN)
        || eq_flag(flag, FLAG_FLAGGED)
        || eq_flag(flag, FLAG_DRAFT)
        || eq_flag(flag, FLAG_IMPORTANT)
        || user_label_id_from_flag(flag, labels).is_some()
}

// System flag spelling is case-insensitive, but opaque label ids and names
// retain exact case, matching the write lookup. Users must not edit another
// label merely because its id differs only in case. Renames are handled by
// user_label_id_from_flag, which deliberately ignores the advisory name.
fn eq_flag(left: &str, right: &str) -> bool {
    GmailFlag::parse(left) == GmailFlag::parse(right)
}

fn push_unique(items: &mut Vec<String>, item: String) {
    if !items.contains(&item) {
        items.push(item);
    }
}

/// The Gmail flag judge behind `GoogleAccount::flag_target`.
///
/// Judges through the same `translate_flag_op` the write uses, against the
/// label snapshot: the observed flag set is mapped back to label ids (`\Seen`
/// is the absence of `UNREAD`; `$gmail-label:<id>:<name>` compares by id, the
/// name being advisory) and the target is satisfied iff every label the patch
/// adds is present and none it removes is. An observed label outside the
/// snapshot is never in the remove list, exactly as the write leaves it alone.
/// An invalid op, a missing vocabulary, a named `\Draft` and any flag the
/// translation cannot express are `Indeterminate`.
pub(crate) fn gmail_flag_target(
    snapshot: &super::scopes::ScopeSnapshot,
    observed: &FlagSet,
    op: &FlagOp,
) -> bifrost_types::FlagTargetState {
    use bifrost_types::FlagTargetState;
    // A contradictory patch would otherwise translate to overlapping add and
    // remove lists and read Unsatisfied forever.
    if op.validate().is_err() || snapshot.fetched_at.is_none() {
        return FlagTargetState::Indeterminate;
    }
    let draft = |s: &FlagSet| s.iter().any(|f| eq_flag(f, FLAG_DRAFT));
    let names_draft = match op {
        FlagOp::Add(s) | FlagOp::Remove(s) | FlagOp::Set(s) => draft(s),
        FlagOp::Patch { add, remove } => draft(add) || draft(remove),
        _ => return FlagTargetState::Indeterminate,
    };
    if names_draft {
        return FlagTargetState::Indeterminate;
    }
    let patch = translate_flag_op(op, &snapshot.labels);
    if !patch.unsupported_flags.is_empty() {
        return FlagTargetState::Indeterminate;
    }
    let mut labels = HashSet::new();
    if !contains_flag(observed, FLAG_SEEN) {
        labels.insert(LABEL_UNREAD.to_string());
    }
    for flag in observed {
        if eq_flag(flag, FLAG_FLAGGED) {
            labels.insert(LABEL_STARRED.to_string());
        } else if eq_flag(flag, FLAG_IMPORTANT) {
            labels.insert(LABEL_IMPORTANT.to_string());
        } else if eq_flag(flag, FLAG_DRAFT) {
            labels.insert(LABEL_DRAFT.to_string());
        } else if let GmailFlag::Label { id, .. } = GmailFlag::parse(flag) {
            labels.insert(id.to_string());
        }
    }
    if patch.add_label_ids.iter().all(|id| labels.contains(id))
        && patch.remove_label_ids.iter().all(|id| !labels.contains(id))
    {
        FlagTargetState::Satisfied
    } else {
        FlagTargetState::Unsatisfied
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(items: &[&str]) -> FlagSet {
        items
            .iter()
            .map(|item| shared_flag((*item).to_string()))
            .collect()
    }

    #[test]
    fn flag_equality_preserves_label_case_and_system_aliases() {
        assert!(eq_flag("\\Seen", "\\sEeN"));
        assert!(eq_flag(
            "$gmail-label:Label_1:Work",
            "$gmail-label:Label_1:Work"
        ));
        assert!(!eq_flag(
            "$gmail-label:Label_1:Work",
            "$gmail-label:label_1:Work"
        ));
        assert!(!eq_flag(
            "$gmail-label:Label_1:Work",
            "$gmail-label:Label_1:work"
        ));
    }

    #[test]
    fn shared_flag_sets_preserve_distinct_opaque_labels_through_hydration_and_set() {
        let labels: Vec<_> = ["Label_1", "label_1"]
            .into_iter()
            .map(|id| GmailLabel {
                id: id.into(),
                name: "Work".into(),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            })
            .collect();
        let ids: Vec<_> = labels.iter().map(|label| label.id.clone()).collect();
        let flags = flag_set(&ids, &labels);
        // Seen is also present because UNREAD is absent.
        assert_eq!(flags.len(), 3);
        assert!(flags.contains(bifrost_types::Flag::literal("$gmail-label:Label_1:Work")));
        assert!(flags.contains(bifrost_types::Flag::literal("$gmail-label:label_1:Work")));
        assert_eq!(
            bifrost_types::canonical_flags_hash(&flags),
            canonical_flags(&ids, &labels).hash
        );
        let clear = translate_flag_op(&FlagOp::Set(FlagSet::new()), &labels);
        assert!(ids.iter().all(|id| clear.remove_label_ids.contains(id)));
        let replay = translate_flag_op(&FlagOp::Set(flags), &labels);
        assert!(ids.iter().all(|id| replay.add_label_ids.contains(id)));
        assert!(ids.iter().all(|id| !replay.remove_label_ids.contains(id)));
    }

    fn target_snapshot() -> super::super::scopes::ScopeSnapshot {
        super::super::scopes::ScopeSnapshot {
            fetched_at: Some(std::time::Instant::now()),
            labels: vec![GmailLabel {
                id: "Label_1".into(),
                name: "Old".into(),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            }],
        }
    }
    #[test]
    fn gmail_flag_target_compares_labels_by_id_not_name() {
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&["$gmail-label:Label_1:Renamed"]),
                &FlagOp::Add(set(&["$gmail-label:Label_1:Old"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
    }
    #[test]
    fn gmail_flag_target_set_ignores_categories_and_omitted_draft() {
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&["\\Seen", "\\Draft", "$gmail-label:CATEGORY_SOCIAL:Social"]),
                &FlagOp::Set(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
    }
    #[test]
    fn gmail_flag_target_refuses_named_draft_and_unsupported_flags() {
        for token in ["\\Draft", "unknown"] {
            assert_eq!(
                gmail_flag_target(&target_snapshot(), &set(&[]), &FlagOp::Add(set(&[token]))),
                bifrost_types::FlagTargetState::Indeterminate
            );
        }
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&[]),
                &FlagOp::Patch {
                    add: set(&["\\Seen"]),
                    remove: set(&["\\seen"])
                }
            ),
            bifrost_types::FlagTargetState::Indeterminate
        );
    }
    #[test]
    fn gmail_flag_target_without_a_label_snapshot_is_indeterminate() {
        assert_eq!(
            gmail_flag_target(
                &super::super::scopes::ScopeSnapshot::empty(),
                &set(&[]),
                &FlagOp::Add(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Indeterminate
        );
    }
    #[test]
    fn gmail_flag_target_leaves_an_unknown_observed_label_alone() {
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&["\\Seen", "$gmail-label:Label_9:x"]),
                &FlagOp::Set(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
        // The contrast: a snapshot user label the Set omits is one the write
        // removes, so its presence leaves the target unsatisfied.
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&["\\Seen", "$gmail-label:Label_1:Old"]),
                &FlagOp::Set(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Unsatisfied
        );
    }
    #[test]
    fn gmail_flag_target_reads_seen_as_unread_polarity() {
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&["\\Seen"]),
                &FlagOp::Add(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&[]),
                &FlagOp::Remove(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Satisfied
        );
        assert_eq!(
            gmail_flag_target(
                &target_snapshot(),
                &set(&[]),
                &FlagOp::Add(set(&["\\Seen"]))
            ),
            bifrost_types::FlagTargetState::Unsatisfied
        );
    }

    #[test]
    fn canonicalizes_gmail_labels_to_engine_flags() {
        let labels = vec![GmailLabel {
            id: "Label_1".to_string(),
            name: "Project".to_string(),
            label_type: Some(crate::types::GmailLabelType::User),
            color: None,
        }];
        let canonical = canonical_flags(
            &[
                "INBOX".to_string(),
                LABEL_STARRED.to_string(),
                LABEL_IMPORTANT.to_string(),
                "Label_1".to_string(),
            ],
            &labels,
        );
        assert_eq!(
            canonical.flags,
            vec![
                "$Important".to_string(),
                "$gmail-label:Label_1:Project".to_string(),
                "\\Flagged".to_string(),
                "\\Seen".to_string(),
            ]
        );
        let again = canonical_flags(
            &[
                "INBOX".to_string(),
                LABEL_STARRED.to_string(),
                LABEL_IMPORTANT.to_string(),
                "Label_1".to_string(),
            ],
            &labels,
        );
        assert_eq!(canonical.hash, again.hash);
    }

    #[test]
    fn unread_label_removes_seen_flag() {
        let canonical = canonical_flags(&[LABEL_UNREAD.to_string()], &[]);
        assert!(!canonical.flags.iter().any(|f| f == FLAG_SEEN));
    }

    #[test]
    fn translates_seen_polarity_back_to_gmail_unread() {
        let patch = translate_flag_op(&FlagOp::Add(set(&[FLAG_SEEN, FLAG_FLAGGED])), &[]);
        assert_eq!(patch.add_label_ids, vec![LABEL_STARRED.to_string()]);
        assert_eq!(patch.remove_label_ids, vec![LABEL_UNREAD.to_string()]);
        assert!(patch.unsupported_flags.is_empty());
    }

    #[test]
    fn remove_seen_adds_unread() {
        let patch = translate_flag_op(&FlagOp::Remove(set(&[FLAG_SEEN])), &[]);
        assert_eq!(patch.add_label_ids, vec![LABEL_UNREAD.to_string()]);
        assert!(patch.remove_label_ids.is_empty());
    }

    #[test]
    fn set_seen_removes_unread() {
        let patch = translate_flag_op(&FlagOp::Set(set(&[FLAG_SEEN])), &[]);
        assert!(patch.add_label_ids.is_empty());
        assert_eq!(
            patch.remove_label_ids,
            vec![
                LABEL_IMPORTANT.to_string(),
                LABEL_STARRED.to_string(),
                LABEL_UNREAD.to_string()
            ]
        );
    }

    #[test]
    fn move_to_inbox_drops_the_other_exclusive_containers() {
        let patch = move_placement_patch(LABEL_INBOX, None);
        assert_eq!(patch.add_label_ids, vec![LABEL_INBOX.to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec![LABEL_SPAM.to_string(), LABEL_TRASH.to_string()]
        );
    }

    #[test]
    fn move_to_user_label_drops_spam_and_trash_too() {
        let patch = move_placement_patch("Label_42", None);
        assert_eq!(patch.add_label_ids, vec!["Label_42".to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec![
                LABEL_INBOX.to_string(),
                LABEL_SPAM.to_string(),
                LABEL_TRASH.to_string()
            ],
            "filing a spammed or trashed message must take it out of Spam / Trash"
        );
    }

    #[test]
    fn move_to_archive_adds_no_label() {
        let patch = move_placement_patch(ARCHIVE_ID, None);
        assert!(
            patch.add_label_ids.is_empty(),
            "`archive` is synthetic and is not a Gmail label id"
        );
        assert_eq!(
            patch.remove_label_ids,
            vec![
                LABEL_INBOX.to_string(),
                LABEL_SPAM.to_string(),
                LABEL_TRASH.to_string()
            ]
        );
    }

    #[test]
    fn move_to_spam_keeps_spam_and_drops_the_rest() {
        let patch = move_placement_patch(LABEL_SPAM, None);
        assert_eq!(patch.add_label_ids, vec![LABEL_SPAM.to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec![LABEL_INBOX.to_string(), LABEL_TRASH.to_string()]
        );
    }

    #[test]
    fn exclusive_container_match_is_case_insensitive() {
        let patch = move_placement_patch("inbox", None);
        assert_eq!(patch.add_label_ids, vec![LABEL_INBOX.to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec![LABEL_SPAM.to_string(), LABEL_TRASH.to_string()],
            "a lowercased INBOX must not ask Gmail to remove the container it is moving into"
        );
    }

    #[test]
    fn move_source_label_identity_preserves_user_id_case() {
        let patch = move_placement_patch("Label_42", Some("label_42"));
        assert_eq!(patch.add_label_ids, vec!["Label_42".to_string()]);
        assert_eq!(
            patch.remove_label_ids,
            vec!["INBOX", "SPAM", "TRASH", "label_42"]
        );
        let same = move_placement_patch("Label_42", Some("Label_42"));
        assert_eq!(same.remove_label_ids, vec!["INBOX", "SPAM", "TRASH"]);
    }

    #[test]
    fn move_source_system_label_identity_ignores_case() {
        let same = move_placement_patch("inbox", Some("INBOX"));
        assert_eq!(same.add_label_ids, vec!["INBOX"]);
        assert_eq!(same.remove_label_ids, vec!["SPAM", "TRASH"]);
        let implied = move_placement_patch("Label_42", Some("inbox"));
        assert_eq!(implied.remove_label_ids, vec!["INBOX", "SPAM", "TRASH"]);
    }

    #[test]
    fn set_without_seen_adds_unread() {
        let patch = translate_flag_op(&FlagOp::Set(set(&[FLAG_FLAGGED])), &[]);
        assert_eq!(
            patch.add_label_ids,
            vec![LABEL_STARRED.to_string(), LABEL_UNREAD.to_string()]
        );
        assert_eq!(patch.remove_label_ids, vec![LABEL_IMPORTANT.to_string()]);
    }

    fn work_label() -> Vec<GmailLabel> {
        vec![GmailLabel {
            id: "Label_1".to_string(),
            name: "Work".to_string(),
            label_type: Some(crate::types::GmailLabelType::User),
            color: None,
        }]
    }

    /// A user-label flag whose spelling matches `<id>:<name>` in the
    /// known vocabulary translates to the bare Gmail label id.
    #[test]
    fn user_label_flags_translate_to_their_gmail_label_id() {
        let patch = translate_flag_op(
            &FlagOp::Add(set(&["$gmail-label:Label_1:Work"])),
            &work_label(),
        );
        assert_eq!(patch.add_label_ids, vec!["Label_1".to_string()]);
        assert!(patch.unsupported_flags.is_empty());

        let patch = translate_flag_op(
            &FlagOp::Remove(set(&["$gmail-label:Label_1:Work"])),
            &work_label(),
        );
        assert_eq!(patch.remove_label_ids, vec!["Label_1".to_string()]);
    }

    #[test]
    fn a_user_label_flag_with_a_stale_name_resolves_by_id() {
        let patch = translate_flag_op(
            &FlagOp::Add(set(&["$gmail-label:Label_1:OldName"])),
            &work_label(),
        );
        assert_eq!(patch.add_label_ids, vec!["Label_1".to_string()]);
        assert!(patch.unsupported_flags.is_empty());
    }

    /// Same shape, reached the other way: an empty label vocabulary
    /// (the state a freshly opened account's scope cache is in) cannot
    /// resolve any user label at all.
    #[test]
    fn an_empty_label_vocabulary_makes_every_user_label_unsupported() {
        let patch = translate_flag_op(&FlagOp::Add(set(&["$gmail-label:Label_1:Work"])), &[]);
        assert!(patch.add_label_ids.is_empty());
        assert_eq!(patch.unsupported_flags.len(), 1);
    }

    #[test]
    fn set_removes_user_labels_the_new_set_omits() {
        let patch = translate_flag_op(&FlagOp::Set(set(&[FLAG_SEEN])), &work_label());
        assert!(
            patch.remove_label_ids.iter().any(|l| l == "Label_1"),
            "an exact-set operation removes omitted known user labels",
        );
        assert_eq!(
            patch.remove_label_ids,
            vec![
                LABEL_IMPORTANT.to_string(),
                "Label_1".to_string(),
                LABEL_STARRED.to_string(),
                LABEL_UNREAD.to_string()
            ]
        );
    }

    /// Regression guard. `canonical_flags` has no canonical spelling for
    /// Gmail's system category labels, so it renders them through the
    /// `$gmail-label:` fallback exactly like a user label. If
    /// `user_label_id_from_flag` ever grows a `label_type == "user"`
    /// filter again, this round trip breaks and every affected batch
    /// fails as malformed instead of applying the resolvable label.
    #[test]
    fn a_system_category_label_flag_round_trips_through_translation() {
        let labels = vec![GmailLabel {
            id: "CATEGORY_PROMOTIONS".to_string(),
            name: "CATEGORY_PROMOTIONS".to_string(),
            label_type: Some(crate::types::GmailLabelType::System),
            color: None,
        }];
        let canonical = canonical_flags(&["CATEGORY_PROMOTIONS".to_string()], &labels);
        assert!(
            canonical
                .flags
                .iter()
                .any(|f| f == "$gmail-label:CATEGORY_PROMOTIONS:CATEGORY_PROMOTIONS")
        );

        let patch = translate_flag_op(&FlagOp::Add(canonical.flags.into_iter().collect()), &labels);
        assert_eq!(patch.add_label_ids, vec!["CATEGORY_PROMOTIONS".to_string()]);
        assert!(
            patch.unsupported_flags.is_empty(),
            "a flag this crate itself minted must translate back"
        );
    }

    #[test]
    fn forged_container_and_unread_label_flags_never_reach_batch_modify() {
        let labels = ["INBOX", "TRASH", "UNREAD"]
            .into_iter()
            .map(|id| GmailLabel {
                id: id.to_string(),
                name: id.to_string(),
                label_type: Some(crate::types::GmailLabelType::System),
                color: None,
            })
            .collect::<Vec<_>>();
        let patch = translate_flag_op(
            &FlagOp::Add(set(&[
                "$gmail-label:INBOX:INBOX",
                "$gmail-label:TRASH:TRASH",
                "$gmail-label:UNREAD:UNREAD",
            ])),
            &labels,
        );

        assert!(patch.add_label_ids.is_empty());
        assert!(patch.remove_label_ids.is_empty());
        assert_eq!(
            patch.unsupported_flags,
            vec![
                "$gmail-label:INBOX:INBOX".to_string(),
                "$gmail-label:TRASH:TRASH".to_string(),
                "$gmail-label:UNREAD:UNREAD".to_string(),
            ]
        );

        let contradictory = translate_flag_op(
            &FlagOp::Add(set(&["\\Seen", "$gmail-label:UNREAD:UNREAD"])),
            &labels,
        );
        assert_eq!(contradictory.remove_label_ids, vec!["UNREAD".to_string()]);
        assert!(contradictory.add_label_ids.is_empty());
        assert_eq!(
            contradictory.unsupported_flags,
            vec!["$gmail-label:UNREAD:UNREAD".to_string()]
        );
    }

    /// The other half of the category-label contract: resolvable, but
    /// left alone by an exact set in both directions, because Gmail's
    /// classifier owns those labels.
    #[test]
    fn set_neither_adds_nor_removes_system_category_labels() {
        let labels = vec![GmailLabel {
            id: "CATEGORY_SOCIAL".to_string(),
            name: "CATEGORY_SOCIAL".to_string(),
            label_type: Some(crate::types::GmailLabelType::System),
            color: None,
        }];
        let omitted = translate_flag_op(&FlagOp::Set(set(&[FLAG_SEEN])), &labels);
        assert!(
            !omitted
                .remove_label_ids
                .iter()
                .any(|l| l == "CATEGORY_SOCIAL")
        );
        assert!(omitted.unsupported_flags.is_empty());

        let named = translate_flag_op(
            &FlagOp::Set(set(&[
                FLAG_SEEN,
                "$gmail-label:CATEGORY_SOCIAL:CATEGORY_SOCIAL",
            ])),
            &labels,
        );
        assert!(!named.add_label_ids.iter().any(|l| l == "CATEGORY_SOCIAL"));
        assert!(named.unsupported_flags.is_empty());
    }

    /// Documents the cost of exact-set semantics: the removal list is
    /// sized by the account's user label vocabulary, not by the incoming
    /// flag set, because the patch is built without knowledge of what the
    /// target messages currently carry.
    #[test]
    fn set_removals_scale_with_the_user_label_vocabulary() {
        let labels = (0..50)
            .map(|n| GmailLabel {
                id: format!("Label_{n}"),
                name: format!("Name {n}"),
                label_type: Some(crate::types::GmailLabelType::User),
                color: None,
            })
            .collect::<Vec<_>>();
        let patch = translate_flag_op(&FlagOp::Set(set(&[FLAG_SEEN])), &labels);
        assert_eq!(
            patch.remove_label_ids.len(),
            50 + 3,
            "every known user label, plus STARRED / IMPORTANT for the \
             omitted canonical flags and UNREAD for the asserted \\Seen"
        );
    }

    #[test]
    fn set_keeps_a_user_label_selected_with_its_stale_name() {
        let patch = translate_flag_op(
            &FlagOp::Set(set(&[FLAG_SEEN, "$gmail-label:Label_1:OldName"])),
            &work_label(),
        );
        assert!(patch.add_label_ids.iter().any(|l| l == "Label_1"));
        assert!(!patch.remove_label_ids.iter().any(|l| l == "Label_1"));
        assert!(patch.unsupported_flags.is_empty());
    }

    /// An unknown flag inside a `Set` is added verbatim and then fails
    /// to translate, so the whole patch is poisoned into the
    /// unsupported lane rather than applying the parts it understood.
    #[test]
    fn an_unknown_flag_inside_a_set_poisons_the_whole_patch() {
        let patch = translate_flag_op(&FlagOp::Set(set(&[FLAG_SEEN, "$Junk"])), &[]);
        assert_eq!(patch.unsupported_flags, vec!["$Junk".to_string()]);
        assert!(
            !patch.remove_label_ids.is_empty(),
            "the canonical half still translates; the driver fails on unsupported_flags",
        );
    }

    /// Flag comparison is ASCII-case-insensitive, matching IMAP
    /// keyword semantics, so `\seen` and `\Seen` are the same flag.
    #[test]
    fn canonical_flag_matching_is_case_insensitive() {
        let patch = translate_flag_op(&FlagOp::Add(set(&["\\sEeN", "$important"])), &[]);
        assert_eq!(patch.remove_label_ids, vec![LABEL_UNREAD.to_string()]);
        assert_eq!(patch.add_label_ids, vec![LABEL_IMPORTANT.to_string()]);
        assert!(patch.unsupported_flags.is_empty());
    }

    /// Adding and removing the same flag in one `Patch` is a caller
    /// contradiction; the label lands in both lists and Gmail resolves
    /// it (removal wins). Pinned so the behaviour is a decision rather
    /// than an accident.
    #[test]
    fn a_contradictory_patch_lands_the_label_in_both_lists() {
        let patch = translate_flag_op(
            &FlagOp::Patch {
                add: set(&[FLAG_FLAGGED]),
                remove: set(&[FLAG_FLAGGED]),
            },
            &[],
        );
        assert_eq!(patch.add_label_ids, vec![LABEL_STARRED.to_string()]);
        assert_eq!(patch.remove_label_ids, vec![LABEL_STARRED.to_string()]);
    }

    #[test]
    fn empty_flag_ops_produce_an_empty_patch() {
        let patch = translate_flag_op(&FlagOp::Add(FlagSet::new()), &[]);
        assert_eq!(patch, LabelPatch::default());
        let patch = translate_flag_op(&FlagOp::Remove(FlagSet::new()), &[]);
        assert_eq!(patch, LabelPatch::default());
    }

    /// The canonical projection is order-independent: Gmail returns
    /// `labelIds` in no guaranteed order, so the hash must not depend
    /// on it.
    #[test]
    fn canonical_flags_are_order_independent_and_deduplicated() {
        let forward = canonical_flags(
            &[
                LABEL_STARRED.to_string(),
                LABEL_IMPORTANT.to_string(),
                "Label_1".to_string(),
            ],
            &work_label(),
        );
        let reversed = canonical_flags(
            &[
                "Label_1".to_string(),
                LABEL_IMPORTANT.to_string(),
                LABEL_STARRED.to_string(),
            ],
            &work_label(),
        );
        assert_eq!(forward.flags, reversed.flags);
        assert_eq!(forward.hash, reversed.hash);

        let duplicated =
            canonical_flags(&[LABEL_STARRED.to_string(), LABEL_STARRED.to_string()], &[]);
        assert_eq!(
            duplicated.flags,
            vec![FLAG_FLAGGED.to_string(), FLAG_SEEN.to_string()]
        );
    }

    /// Folder-like Gmail labels are containers, not flags, and must not
    /// leak into the canonical flag set.
    #[test]
    fn folder_shaped_labels_drop_out_of_the_flag_projection() {
        let canonical = canonical_flags(
            &[
                LABEL_INBOX.to_string(),
                "SENT".to_string(),
                LABEL_TRASH.to_string(),
                LABEL_SPAM.to_string(),
                "CHAT".to_string(),
            ],
            &[],
        );
        assert_eq!(
            canonical.flags,
            vec![FLAG_SEEN.to_string()],
            "only the derived \\Seen survives a folder-only label set"
        );
    }

    /// A label id missing from a freshly fetched vocabulary uses its
    /// stable id as the display-name fallback. A later vocabulary
    /// refresh can update the display-bearing flag and its hash.
    #[test]
    fn an_unknown_label_id_renders_its_id_in_the_name_slot() {
        let canonical = canonical_flags(&["Label_9".to_string()], &[]);
        assert!(
            canonical
                .flags
                .iter()
                .any(|f| f == "$gmail-label:Label_9:Label_9")
        );
    }

    #[test]
    fn system_label_projection_is_case_insensitive() {
        let upper = canonical_flags(&[LABEL_UNREAD.to_string()], &[]);
        assert!(!upper.flags.iter().any(|f| f == FLAG_SEEN));

        let lower = canonical_flags(&["unread".to_string()], &[]);
        assert!(
            !lower.flags.iter().any(|f| f == FLAG_SEEN),
            "a lowercased UNREAD still projects as unread",
        );
        assert!(
            lower.flags.is_empty(),
            "a system label must not leak into the user-label namespace"
        );
    }

    /// One label spelled `ab` and two labels spelled `a` and `b` must
    /// not collide. The `0xff` terminator the hash mixes after every
    /// flag is what separates them.
    #[test]
    fn one_long_label_does_not_hash_like_two_short_ones() {
        let joined = canonical_flags(&["Label_ab".to_string()], &[]);
        let split = canonical_flags(&["Label_a".to_string(), "Label_b".to_string()], &[]);
        assert_ne!(joined.hash, split.hash);
    }
}
