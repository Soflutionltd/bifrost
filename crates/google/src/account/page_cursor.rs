//! Caller-owned Google page walks, distinct from durable sync cursors.
//!
//! One layout serves every surface:
//! `google-page-3:{tag}:{owner_len}:{owner}{criteria_len}:{criteria}{token}`,
//! lengths in bytes. `tag` is the AccountOperation ledger tag, `owner` the
//! [`PageOwner`] of the account that minted it, and `criteria` the walk the
//! token belongs to, which each surface defines beside its request. Earlier
//! layouts carried no owner and are refused.

use super::mailbox::MailboxAddress;
use crate::client::GmailClient;
use bifrost_types::{AccountError, AccountOperation, PageCursor, Protocol};

const PAGE_V3: &str = "google-page-3";

/// The account a page walk runs as: the mailbox address Gmail's getProfile
/// reported at open (case-folded by [`MailboxAddress`]) plus the configured
/// Gmail, People and Calendar API bases. One `GoogleAccount` serves all three
/// surfaces under one token source, and a token source serves one user for
/// life, so this one owner covers every Google cursor.
///
/// A cursor handed to another account (or to the same login behind another
/// API base) is refused before any request, so its position is never sent
/// under the wrong bearer. An enterprise Outlook user who reopens the app
/// expects to keep scrolling a saved search, so the owner is stable across
/// reopens rather than a per-handle nonce. Google's stable subject id would
/// need an OpenID scope this crate cannot require of the caller's token. The
/// accepted limit: a Workspace address reassigned to a different person, with
/// the same bases, admits a cursor the previous holder persisted. It is then
/// followed under the new person's own token against their own data, so
/// nothing is disclosed; the walk may be incomplete or repeat rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PageOwner(String);

impl PageOwner {
    pub(crate) fn new(client: &GmailClient, mailbox_address: &str) -> Self {
        Self(
            serde_json::json!([
                MailboxAddress::from_provider_value(mailbox_address).into_key(),
                client.api_base(),
                client.people_base(),
                client.calendar_base(),
            ])
            .to_string(),
        )
    }

    #[cfg(test)]
    pub(crate) fn for_test(owner: &str) -> Self {
        Self(owner.to_string())
    }
}

fn protocol(operation: AccountOperation) -> Protocol {
    match operation {
        AccountOperation::Search | AccountOperation::SearchMessages => Protocol::Gmail,
        AccountOperation::EventsInRange | AccountOperation::EventSearch => Protocol::GoogleCalendar,
        _ => Protocol::GooglePeople,
    }
}

fn invalid(operation: AccountOperation, detail: &'static str) -> AccountError {
    AccountError::invalid_page_cursor(operation, protocol(operation), detail)
}

/// The page an explicit zero limit answers on every Google search surface
/// (Gmail, contacts, directory, events): no hits and no continuation, sent
/// after the cursor checks and before any request, since every one of these
/// endpoints reads a zero page size as its default size. It ends the
/// requested walk without evaluating matches. The calendar range read, a
/// coverage read, refuses a zero limit instead.
pub(crate) fn empty_terminal_page<T>() -> bifrost_types::Page<T> {
    bifrost_types::Page {
        truncated: false,
        items: Vec::new(),
        next_cursor: None,
        estimated_total: None,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    }
}

/// A cursor for `token`, minted by `owner` for `operation` and the walk
/// `criteria`.
pub(crate) fn encode(
    owner: &PageOwner,
    operation: AccountOperation,
    criteria: &str,
    token: &str,
) -> PageCursor {
    let owner = &owner.0;
    format!(
        "{PAGE_V3}:{}:{}:{owner}{}:{criteria}{token}",
        operation.ledger_tag(),
        owner.len(),
        criteria.len()
    )
    .into_bytes()
    .into()
}

/// Splits `{len}:{value}` off the front of `rest`.
fn segment(rest: &str) -> Option<(&str, &str)> {
    let (len, rest) = rest.split_once(':')?;
    if len.is_empty() || !len.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let len: usize = len.parse().ok()?;
    Some((rest.get(..len)?, rest.get(len..)?))
}

/// The provider token of `cursor`, refused unless it was minted by `owner`
/// for `operation` and exactly `criteria`. For Gmail search the criteria are
/// the emitted `q` (two requests compiling to the same `q` are the same
/// search, and `limit` is presentation only); if the request ever gains
/// another selection parameter it must join the criteria.
pub(crate) fn token<'a>(
    cursor: &'a [u8],
    owner: &PageOwner,
    operation: AccountOperation,
    criteria: &str,
) -> Result<&'a str, AccountError> {
    let (bound, token) = owned_parts(cursor, owner, operation)?;
    if bound != criteria {
        return Err(invalid(
            operation,
            "Google page cursor does not match this walk",
        ));
    }
    Ok(token)
}

/// The walk criteria `cursor` is bound to, refused unless it was minted by
/// `owner` for `operation`. For a surface that must judge a cursor against
/// its walk without the exact criteria a request would send.
pub(crate) fn bound_criteria<'a>(
    cursor: &'a [u8],
    owner: &PageOwner,
    operation: AccountOperation,
) -> Result<&'a str, AccountError> {
    owned_parts(cursor, owner, operation).map(|(bound, _)| bound)
}

/// `(criteria, token)` of a well-formed cursor minted by `owner` for
/// `operation`.
fn owned_parts<'a>(
    cursor: &'a [u8],
    owner: &PageOwner,
    operation: AccountOperation,
) -> Result<(&'a str, &'a str), AccountError> {
    // An Outlook user expects stale saved results to reload, without clearing
    // durable account state or sending another surface's, walk's or
    // account's token to Google.
    let malformed = || {
        invalid(
            operation,
            "malformed, retired or foreign Google page cursor",
        )
    };
    let text = std::str::from_utf8(cursor).map_err(|_| malformed())?;
    let rest = text
        .strip_prefix(&format!("{PAGE_V3}:{}:", operation.ledger_tag()))
        .ok_or_else(malformed)?;
    let (minted_by, rest) = segment(rest).ok_or_else(malformed)?;
    let (bound, token) = segment(rest).ok_or_else(malformed)?;
    if token.is_empty() {
        return Err(malformed());
    }
    if minted_by != owner.0 {
        return Err(invalid(
            operation,
            "Google page cursor belongs to another account",
        ));
    }
    Ok((bound, token))
}

pub(crate) fn decode(
    cursor: Option<&PageCursor>,
    owner: &PageOwner,
    operation: AccountOperation,
    criteria: &str,
) -> Result<Option<String>, AccountError> {
    cursor
        .map(|cursor| token(cursor, owner, operation, criteria).map(str::to_owned))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{AccountErrorKind, Cause, RequestCause, RequestErrorKind};

    const OPERATIONS: [AccountOperation; 7] = [
        AccountOperation::Search,
        AccountOperation::SearchMessages,
        AccountOperation::ContactsList,
        AccountOperation::ContactSearch,
        AccountOperation::DirectorySearch,
        AccountOperation::EventsInRange,
        AccountOperation::EventSearch,
    ];

    fn owner() -> PageOwner {
        PageOwner::for_test("[\"ada@example.com\"]")
    }

    fn assert_restart(error: &AccountError, used: AccountOperation) {
        assert_eq!(error.operation(), Some(used));
        assert_eq!(error.protocol(), Some(protocol(used)));
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
        assert!(error.chain().iter().any(|cause| matches!(
            cause,
            Cause::Request(RequestCause::InvalidArgument {
                field: Some("page_cursor"),
                ..
            })
        )));
    }

    #[test]
    fn page_cursors_are_surface_bound_and_share_the_restart_signal() {
        for minted in OPERATIONS {
            let cursor = encode(&owner(), minted, "from:a", "opaque:token");
            assert_eq!(
                token(&cursor, &owner(), minted, "from:a").unwrap(),
                "opaque:token"
            );
            for used in OPERATIONS.into_iter().filter(|used| *used != minted) {
                let error = token(&cursor, &owner(), used, "from:a").expect_err("wrong surface");
                assert_restart(&error, used);
            }
        }
        assert!(token(&[0xff], &owner(), AccountOperation::ContactsList, "").is_err());
        assert!(
            token(
                b"bare old token",
                &owner(),
                AccountOperation::ContactsList,
                ""
            )
            .is_err()
        );
    }

    /// A cursor answers only the account that minted it. Owners that differ
    /// only in a byte, or whose length prefix would align with the other's,
    /// are told apart, and the owner check holds on every surface.
    #[test]
    fn page_cursors_are_bound_to_the_minting_account() {
        let ada = owner();
        let others = [
            PageOwner::for_test("[\"bob@example.com\"]"),
            PageOwner::for_test("[\"ada@example.com\",\"x\"]"),
            PageOwner::for_test(""),
        ];
        for op in OPERATIONS {
            let cursor = encode(&ada, op, "q", "tok");
            for other in &others {
                let error = token(&cursor, other, op, "q").expect_err("other account");
                assert_restart(&error, op);
            }
            for other in &others {
                let foreign = encode(other, op, "q", "tok");
                assert_restart(
                    &token(&foreign, &ada, op, "q").expect_err("other account"),
                    op,
                );
            }
        }
    }

    /// The owner folds mailbox case and carries every API base, so a login
    /// behind a redirected surface does not accept another backend's walk.
    #[tokio::test]
    async fn the_owner_is_the_mailbox_key_and_the_api_bases() {
        let client = GmailClient::with_api_base("https://gmail.mock.test/v1", "token");
        let ada = PageOwner::new(&client, "Ada@Example.com");
        assert_eq!(ada, PageOwner::new(&client, "ada@example.com"));
        assert_ne!(ada, PageOwner::new(&client, "bob@example.com"));
        assert_ne!(
            ada,
            PageOwner::new(
                &client.with_people_base("https://people.other.test/v1"),
                "ada@example.com"
            )
        );
        assert_ne!(
            ada,
            PageOwner::new(
                &client.with_calendar_base("https://calendar.other.test/v3"),
                "ada@example.com"
            )
        );
    }

    /// A cursor answers only the criteria it was minted for; criteria may
    /// hold the layout's own delimiter, and retired layouts are refused.
    #[test]
    fn cursors_are_bound_to_their_walk() {
        for op in OPERATIONS {
            for query in ["", "from:a", "subject:\"a:b\" 12:x", "é"] {
                let cursor = encode(&owner(), op, query, "tok:en");
                assert_eq!(token(&cursor, &owner(), op, query).unwrap(), "tok:en");
                for other in ["", "from:b", "from:a ", "subject:\"a:b\""] {
                    if other == query {
                        continue;
                    }
                    let error = token(&cursor, &owner(), op, other).expect_err("other walk");
                    assert_restart(&error, op);
                }
            }
            for retired in [
                format!("google-page-1:{}:token", op.ledger_tag()),
                format!("google-page-2:{}:0:token", op.ledger_tag()),
            ] {
                assert_restart(
                    &token(retired.as_bytes(), &owner(), op, "").expect_err("retired"),
                    op,
                );
            }
            for bad in ["9:x0:t", "0:0:", "x:ab", ":ab", "01a", "0:", "0:9:x"] {
                let cursor = format!("{PAGE_V3}:{}:{bad}", op.ledger_tag()).into_bytes();
                assert!(
                    token(&cursor, &PageOwner::for_test(""), op, "").is_err(),
                    "{bad}"
                );
            }
        }
    }
}
