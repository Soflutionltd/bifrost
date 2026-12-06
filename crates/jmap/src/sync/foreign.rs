//! Foreign (shared/delegate) JMAP account codec.
//!
//! A non-personal JMAP account surfaces as ONE account-level cursor scope,
//! `CursorScope::Folder(encode_foreign_account(account_id))` - the same
//! `accountId\u{1f}` namespace with an empty mailbox part, because JMAP
//! `Email/changes` state is per `(accountId, type)` and cannot be
//! filtered by mailbox. Its individual mailboxes keep the two-part
//! `encode_foreign(account_id, mailbox_id)` form, which is the CONTAINER
//! and MEMBERSHIP namespace (`containers_list` native ids, qualified
//! `mailboxIds` on inventory and hydration), not a cursor scope. The
//! owning JMAP `accountId` rides inside the `FolderId` string so the
//! scope is self-routing on a cold cursor resume. `Type(_)` scopes
//! cannot carry a foreign account (`Type(Email)` is the same value for
//! every account, so identical scopes for different accounts would
//! collide in the engine's cursor / membership index); the `Folder`
//! shape is the variant-free resolution.
//!
//! Every consumer-facing JMAP id is owner-qualified, the primary account's
//! included: `accountId` + U+001F + the native id. A JMAP id is only unique
//! inside one `accountId`, and the account that is primary can change between
//! opens, so an id that does not name its account cannot be resolved without
//! guessing. An unqualified id is a legacy identity minted before this rule;
//! it is never resolved against any account (`Owner::Legacy`), because the
//! account it meant is unknowable and a colliding object in the current
//! primary is exactly the wrong answer. An enterprise Outlook user whose
//! stored id is stale expects "not found" and a refresh, never another
//! message, contact or rule edited in its place.
//!
//! Owner meaning stays provider-owned, and this module is the only codec, so
//! every JMAP door uses the same parsing and wire conversion.

use bifrost_types::{FolderId, MembershipScope, PrincipalId};

/// Reserved separator. A `FolderId` of the form
/// `"<accountId>\u{1f}<mailboxId>"` is a foreign-account mailbox. `\u{1f}`
/// (US, unit separator) cannot appear in a JMAP id (RFC 8620 §1.2 ids are
/// printable-ASCII-ish and never contain control characters), so it is an
/// unambiguous delimiter.
const FOREIGN_SEP: char = '\u{1f}';

/// The declared owner of a consumer id. Declared ownership is independent of
/// the current session's reachability: whether the named account can be
/// reached is the registry's question, not the codec's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Owner<'a> {
    /// No qualifier: an id minted before every id carried its account. It
    /// names no account, so it routes nowhere.
    Legacy,
    /// The JMAP `accountId` the id was minted in.
    Account(&'a str),
}

impl<'a> Owner<'a> {
    pub(crate) fn account(self) -> Option<&'a str> {
        match self {
            Self::Legacy => None,
            Self::Account(id) => Some(id),
        }
    }
}

/// A borrowed consumer identity. Parsing retains the historical first separator
/// grammar, including empty owners and suffix separators, for persisted keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct JmapRef<'a> {
    pub(crate) owner: Owner<'a>,
    pub(crate) native: &'a str,
    raw: &'a str,
}

impl<'a> JmapRef<'a> {
    pub(crate) fn parse(raw: &'a str) -> Self {
        match raw.split_once(FOREIGN_SEP) {
            Some((owner, native)) => Self {
                owner: Owner::Account(owner),
                native,
                raw,
            },
            None => Self {
                owner: Owner::Legacy,
                native: raw,
                raw,
            },
        }
    }

    /// The native id when this id was minted in `account`, else `None`.
    pub(crate) fn native_in(self, account: &str) -> Option<&'a str> {
        (self.owner == Owner::Account(account)).then_some(self.native)
    }

    /// Strip only when the id names exactly the account the request goes to.
    /// Every door routes by the declared owner first and refuses an id with
    /// no usable route, so a mismatch here is an id that was routed elsewhere
    /// deliberately (none today); it stays literal, which no server resolves.
    pub(crate) fn wire(self, account: &str) -> &'a str {
        self.native_in(account).unwrap_or(self.raw)
    }

    pub(crate) fn encode(account: &str, native: &str) -> String {
        format!("{account}{FOREIGN_SEP}{native}")
    }

    /// Declared owners must agree. One Email/set addresses exactly one
    /// accountId: a mailbox id of one account sent to another can resolve
    /// there and file a message into an unrelated folder. Routing
    /// reachability must never erase this operand check. A legacy id agrees
    /// with nothing, not even another legacy id: neither names an account.
    pub(crate) fn same_owner(self, other: Self) -> bool {
        matches!(
            (self.owner, other.owner),
            (Owner::Account(a), Owner::Account(b)) if a == b
        )
    }

    pub(crate) fn is_legacy(self) -> bool {
        self.owner == Owner::Legacy
    }
}

/// A foreign-account mailbox: the owning JMAP `accountId` plus the native
/// JMAP mailbox id within it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForeignMailbox {
    /// The foreign JMAP `accountId`.
    pub(crate) account_id: String,
    /// The native JMAP mailbox id. Empty for the account-level cursor
    /// scope (`encode_foreign_account`).
    pub(crate) mailbox_id: String,
}

impl ForeignMailbox {
    /// True for the account-level cursor scope shape (empty mailbox
    /// part), which names the whole foreign account rather than one of
    /// its mailboxes.
    #[cfg(test)]
    pub(crate) fn is_account_scope(&self) -> bool {
        self.mailbox_id.is_empty()
    }
}

/// Encode a `(accountId, mailboxId)` pair into the namespaced `FolderId`
/// used for foreign containers and memberships.
pub(crate) fn encode_foreign(account_id: &str, mailbox_id: &str) -> FolderId {
    FolderId(JmapRef::encode(account_id, mailbox_id))
}

/// Encode a foreign account's single ACCOUNT-LEVEL cursor scope id: the
/// two-part namespace with an empty mailbox part (`"acct\u{1f}"`).
///
/// The empty part is unambiguous because an RFC 8620 `Id` is 1-255
/// characters, so no real mailbox can ever produce it. Routing helpers
/// (`parse_foreign`, `mail_for_scope`, `owner_of_scope`) see the same
/// `account_id` either way; `is_account_scope` distinguishes the two
/// shapes where the mailbox part matters (the inventory filter).
pub(crate) fn encode_foreign_account(account_id: &str) -> FolderId {
    encode_foreign(account_id, "")
}

/// Parse a foreign `FolderId` back into its `(accountId, mailboxId)`
/// pair. Returns `None` for a plain id with no separator (which never
/// occurs for JMAP, whose primary scopes are `Type(_)`, but guards the
/// boundary regardless).
pub(crate) fn parse_foreign(folder: &FolderId) -> Option<ForeignMailbox> {
    let parsed = JmapRef::parse(&folder.0);
    parsed.owner.account().map(|account_id| ForeignMailbox {
        account_id: account_id.to_owned(),
        mailbox_id: parsed.native.to_owned(),
    })
}

/// The `MembershipScope` owner tag for a foreign mailbox: the owning JMAP
/// `accountId` as a `PrincipalId`. Emitted on discovery so the consumer
/// maps the scope to its shared-account owner.
pub(crate) fn owner_tag(account_id: &str) -> MembershipScope {
    MembershipScope::Owner(PrincipalId(account_id.to_string()))
}

/// Encode an account's native object id (an `Email` id, a `blobId`, a
/// `threadId`) into the same `accountId\u{1f}native` namespace the folder
/// codec uses.
///
/// This is what makes hydration and blob reads route to the owning account.
/// `Email/get` and blob download are both accountId-scoped calls, but
/// `get_stream` / `open_blob` receive only an id - no scope - so without the
/// owning account riding inside the id string they could only guess an
/// account and either 404 or, worse, resolve another account's object that
/// happens to share the id. The mint sites are the inventory / changes
/// projections; the request sites decode and select the owning handle. The
/// primary account's ids are encoded the same way, so one logical object
/// has exactly one consumer form whichever account is primary at the next
/// open.
///
/// A `threadId` rides here for the same reason and with a sharper
/// consequence: `Thread/get` is accountId-scoped and the thread id is its
/// only operand. On an id collision another account's `Thread/get` resolves
/// an unrelated thread and every thread-keyed mutation lands on ITS
/// messages - `delete_thread` destroys them.
pub(crate) fn encode_object(account_id: &str, native: &str) -> String {
    JmapRef::encode(account_id, native)
}

/// A parsed object id: `Some((accountId, native))` for a qualified id,
/// `None` for a legacy unqualified one.
pub(crate) fn parse_object(id: &str) -> Option<(&str, &str)> {
    let parsed = JmapRef::parse(id);
    parsed.owner.account().map(|owner| (owner, parsed.native))
}

/// The native (owner-namespace) form of an object id, whether or not it was
/// qualified.
pub(crate) fn native_object(id: &str) -> &str {
    parse_object(id).map_or(id, |(_, native)| native)
}

/// Render an owner for diagnostics. A legacy id names no account, so it
/// needs a name of its own in error text.
pub(crate) fn owner_label(owner: Option<&str>) -> &str {
    owner.unwrap_or("<unqualified>")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreign_round_trips_through_folder_id() {
        let id = encode_foreign("acct-99", "mbx-12");
        let parsed = parse_foreign(&id).expect("foreign");
        assert_eq!(parsed.account_id, "acct-99");
        assert_eq!(parsed.mailbox_id, "mbx-12");
    }

    #[test]
    fn plain_id_is_not_foreign() {
        assert!(parse_foreign(&FolderId("mbx-12".to_string())).is_none());
    }

    #[test]
    fn account_scope_round_trips_and_is_distinguishable() {
        let id = encode_foreign_account("acct-99");
        let parsed = parse_foreign(&id).expect("account scope parses as foreign");
        assert_eq!(parsed.account_id, "acct-99");
        assert!(parsed.is_account_scope());

        // A real mailbox scope is never mistaken for the account scope:
        // RFC 8620 ids are 1-255 chars, so the mailbox part is non-empty.
        let mailbox = parse_foreign(&encode_foreign("acct-99", "mbx-1")).expect("foreign");
        assert!(!mailbox.is_account_scope());
    }

    #[test]
    fn owner_tag_is_owner_membership() {
        assert_eq!(
            owner_tag("acct-99"),
            MembershipScope::Owner(PrincipalId("acct-99".to_string()))
        );
    }

    #[test]
    fn object_id_round_trips_and_an_unqualified_id_is_legacy() {
        let encoded = encode_object("acct-9", "M1234");
        assert_eq!(encoded, format!("acct-9{FOREIGN_SEP}M1234"));
        assert_eq!(parse_object(&encoded), Some(("acct-9", "M1234")));
        assert_eq!(native_object(&encoded), "M1234");

        // An id with no separator names no account: it is legacy, never
        // the primary's.
        assert_eq!(parse_object("M1234"), None);
        assert!(JmapRef::parse("M1234").is_legacy());
        assert_eq!(native_object("M1234"), "M1234");
    }

    /// The wire form strips only for the exact account named, and a legacy
    /// id agrees with no owner, not even another legacy id.
    #[test]
    fn stripping_and_owner_agreement_need_a_named_account() {
        let id = encode_object("a", "M1");
        assert_eq!(JmapRef::parse(&id).wire("a"), "M1");
        assert_eq!(JmapRef::parse(&id).wire("b"), id);
        assert_eq!(JmapRef::parse(&id).native_in("b"), None);
        assert_eq!(JmapRef::parse("M1").native_in("a"), None);
        let same = encode_object("a", "inbox");
        let other = encode_object("b", "inbox");
        assert!(JmapRef::parse(&id).same_owner(JmapRef::parse(&same)));
        assert!(!JmapRef::parse(&id).same_owner(JmapRef::parse(&other)));
        assert!(!JmapRef::parse("M1").same_owner(JmapRef::parse("inbox")));
        assert!(!JmapRef::parse(&id).same_owner(JmapRef::parse("inbox")));
    }

    #[test]
    fn object_id_encoding_is_byte_stable() {
        // Re-encoding a decoded native id under the same account yields the
        // identical bytes: one wire form per logical object.
        let once = encode_object("acct-9", "M1234");
        let twice = encode_object("acct-9", native_object(&once));
        assert_eq!(once, twice);
    }

    #[test]
    fn splits_on_first_separator_only() {
        let id = FolderId(format!("acct{FOREIGN_SEP}mbx{FOREIGN_SEP}weird"));
        let parsed = parse_foreign(&id).expect("foreign");
        assert_eq!(parsed.account_id, "acct");
        assert_eq!(parsed.mailbox_id, format!("mbx{FOREIGN_SEP}weird"));
    }
}
