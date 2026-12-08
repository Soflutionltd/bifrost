//! Mail search routing, query projection and positional page validation.

use super::checked_timestamp;
use super::{MailAccount, to_acct_err};
use crate::core::query;
use crate::email::{Email, EmailGet, EmailId, Property as EmailProperty};
use crate::mailbox::MailboxId;
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, AttachmentFilter, ErrorScope, LabelId, ObjectId,
    Page, SearchFilter, SearchRequest, ThreadId, ThreadSearchPage, UnplacedHit,
};
use std::sync::Arc;

#[path = "search_verify.rs"]
mod verify;

/// Map a page of native ids into the consumer namespace.
fn qualify_page<T>(page: Page<String>, map: impl Fn(String) -> T) -> Page<T> {
    Page {
        truncated: page.truncated,
        items: page.items.into_iter().map(map).collect(),
        next_cursor: page.next_cursor,
        estimated_total: page.estimated_total,
        failed_ids: page.failed_ids,
        skipped_scopes: page.skipped_scopes,
    }
}

/// An `Email/query` `total` in the cursor's `u64` domain. A total that does
/// not fit is reported, not dropped: silently converting it to `None` would
/// switch the walk's termination mode without saying so.
fn query_total(total: Option<usize>, op: AccountOperation) -> Result<Option<u64>, AccountError> {
    total
        .map(|total| {
            u64::try_from(total).map_err(|error| {
                crate::sync::error::unsupported_error(
                    op,
                    None,
                    bifrost_types::UnsupportedReason::DataRepresentation,
                    format!("JMAP search total does not fit u64: {error}"),
                )
            })
        })
        .transpose()
}

/// The JMAP account a search runs against, derived from the `In`
/// containers in its filter.
///
/// `Email/query` addresses exactly one `accountId`, and a container's
/// `ContainerId` is the owner-qualified form `containers_list` mints
/// (`encode_foreign`), so the owner has to be decided BEFORE the query is
/// built: the qualified id is not a mailbox id in any account's namespace.
/// `None` means no `In` at all, which searches the primary account. An `In`
/// naming no account (an id minted before every id carried its owner) is
/// refused by name: searching some account for it could only answer an
/// empty page or another account's folder.
///
/// Two `In` filters naming different owners are rejected rather than
/// unioned. One request cannot carry two `accountId`s, and an implicit
/// cross-account union is a deliberate non-goal.
fn search_owner(
    filter: Option<&SearchFilter>,
    op: AccountOperation,
) -> Result<Option<String>, AccountError> {
    fn walk<'a>(
        filter: &'a SearchFilter,
        found: &mut Option<Option<&'a str>>,
        op: AccountOperation,
    ) -> Result<(), AccountError> {
        match filter {
            SearchFilter::In(container) => {
                let parsed = crate::sync::foreign::JmapRef::parse(&container.0);
                if parsed.is_legacy() {
                    return Err(crate::sync::error::no_route(
                        op,
                        bifrost_types::ResourceKind::Mailbox,
                        &container.0,
                        bifrost_types::ErrorScope::Mailbox {
                            id: container.0.clone().into(),
                        },
                    ));
                }
                let owner = parsed.owner.account();
                match found {
                    Some(seen) if *seen != owner => {
                        return Err(crate::sync::error::search_cross_account_filter(
                            op, *seen, owner,
                        ));
                    }
                    Some(_) => {}
                    None => *found = Some(owner),
                }
            }
            SearchFilter::And(filters) | SearchFilter::Or(filters) => {
                for inner in filters {
                    walk(inner, found, op)?;
                }
            }
            SearchFilter::Not(inner) => walk(inner, found, op)?,
            _ => {}
        }
        Ok(())
    }

    let Some(filter) = filter else {
        return Ok(None);
    };
    let mut found = None;
    walk(filter, &mut found, op)?;
    Ok(found.flatten().map(ToString::to_string))
}

/// Select the `Mail` handle a search routes to, and the account its result
/// ids and page cursor are qualified with.
///
/// An `In` naming an account this session cannot reach fails honestly, as
/// every door refuses an id with no usable route: a local `NotFound` naming
/// the folder. The id is a filter operand, so any other account would answer
/// "no such mailbox" as an empty page rather than a miss.
fn route_search<'a>(
    foreign_mail: &'a crate::sync::registry::Registry,
    filter: Option<&SearchFilter>,
    op: AccountOperation,
) -> Result<(&'a MailAccount, String), AccountError> {
    let owner = search_owner(filter, op)?;
    match owner {
        None => Ok((
            &foreign_mail.primary,
            foreign_mail.primary.id_str().to_owned(),
        )),
        Some(account_id) => match foreign_mail.route_account(&account_id) {
            crate::sync::registry::Route::Primary(handle)
            | crate::sync::registry::Route::Shared(handle) => Ok((handle, account_id)),
            crate::sync::registry::Route::Departed => {
                let container = qualified_container_label(filter, &account_id);
                Err(crate::sync::error::no_route(
                    op,
                    bifrost_types::ResourceKind::Mailbox,
                    &container,
                    bifrost_types::ErrorScope::Mailbox {
                        id: container.clone().into(),
                    },
                ))
            }
        },
    }
}

/// The qualified container id that selected an unreachable owner, for the
/// error text. Falls back to the account id when the filter shape changed
/// under us.
fn qualified_container_label(filter: Option<&SearchFilter>, account_id: &str) -> String {
    fn find(filter: &SearchFilter, account_id: &str) -> Option<String> {
        match filter {
            SearchFilter::In(container) => (crate::sync::foreign::JmapRef::parse(&container.0)
                .owner
                .account()
                == Some(account_id))
            .then(|| container.0.clone()),
            SearchFilter::And(filters) | SearchFilter::Or(filters) => {
                filters.iter().find_map(|inner| find(inner, account_id))
            }
            SearchFilter::Not(inner) => find(inner, account_id),
            _ => None,
        }
    }
    filter
        .and_then(|filter| find(filter, account_id))
        .unwrap_or_else(|| account_id.to_string())
}

/// Re-qualify a native id from `owner`'s namespace back into the
/// consumer-facing one. Searches always pass the routed account.
pub(super) fn qualify(owner: Option<&str>, native: String) -> String {
    match owner {
        Some(account_id) => crate::sync::foreign::encode_object(account_id, &native),
        None => native,
    }
}

/// Refuse a blank operand anywhere in the filter as written, before routing
/// or projection can act on a sibling first. A blank `From`, `To`,
/// `Subject`, `Body`, attachment name, raw leaf, `In` (its native mailbox
/// part included) or `Labeled` is `Request(Malformed)`, as on Gmail and
/// Graph: JMAP would send an empty condition whose meaning each server
/// defines (an empty `subject` substring can match every message), and a
/// blank folder would be routed or sent as a mailbox id.
pub(super) fn validate_search_filter(
    filter: Option<&SearchFilter>,
    op: AccountOperation,
) -> Result<(), AccountError> {
    fn blank(value: &str, detail: &'static str, op: AccountOperation) -> Result<(), AccountError> {
        if value.trim().is_empty() {
            Err(crate::sync::error::request_malformed(op, detail))
        } else {
            Ok(())
        }
    }
    fn walk(filter: &SearchFilter, op: AccountOperation) -> Result<(), AccountError> {
        match filter {
            SearchFilter::From(value) => blank(value, "sender search needs a value", op),
            SearchFilter::To(value) => blank(value, "recipient search needs a value", op),
            SearchFilter::Subject(value) => blank(value, "subject search needs a value", op),
            SearchFilter::Body(value) => blank(value, "body search needs a value", op),
            SearchFilter::Attachment(AttachmentFilter::Name(name)) => {
                blank(name, "attachment name search needs a name", op)
            }
            SearchFilter::ProviderQuery(raw) => blank(raw, "provider query leaf is empty", op),
            SearchFilter::In(container) => {
                const FOLDER: &str = "folder search needs a folder";
                blank(&container.0, FOLDER, op)?;
                blank(
                    crate::sync::foreign::native_object(&container.0),
                    FOLDER,
                    op,
                )
            }
            SearchFilter::Labeled(LabelId(label)) => blank(label, "label search needs a label", op),
            SearchFilter::And(filters) | SearchFilter::Or(filters) => {
                filters.iter().try_for_each(|filter| walk(filter, op))
            }
            SearchFilter::Not(filter) => walk(filter, op),
            _ => Ok(()),
        }
    }
    filter.map_or(Ok(()), |filter| walk(filter, op))
}

pub(crate) fn search(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    request: SearchRequest,
) -> AccountFuture<Result<ThreadSearchPage, AccountError>> {
    Box::pin(async move {
        let op = AccountOperation::Search;
        validate_search_filter(request.filter.as_ref(), op)?;
        let (routed, owner) = route_search(&foreign_mail, request.filter.as_ref(), op)?;
        let owner = Some(owner.as_str());
        if verify::applies(routed, request.filter.as_ref()) {
            let (page, unplaced) =
                verify::search(routed, request, verify::Surface::Threads, owner, op).await?;
            return Ok(ThreadSearchPage {
                page: qualify_page(page, |thread| ThreadId(qualify(owner, thread))),
                unplaced: unplaced_hits(owner, unplaced, op),
            });
        }
        let page = search_email_ids(routed, request, true, owner, op).await?;
        if page.items.is_empty() {
            return Ok(ThreadSearchPage::placed(Page {
                truncated: false,
                items: Vec::new(),
                next_cursor: page.next_cursor,
                estimated_total: page.estimated_total,
                failed_ids: Vec::new(),
                skipped_scopes: Vec::new(),
            }));
        }
        let requested = page.items.clone();
        let response = routed
            .call(
                EmailGet::new()
                    .ids(page.items)
                    .properties([EmailProperty::Id, EmailProperty::ThreadId]),
            )
            .await
            .map_err(to_acct_err(AccountOperation::Search))?;
        let not_found = response.not_found().to_vec();
        let context = response.answer_context;
        let (items, unplaced) =
            reconcile_search_threads(&requested, &not_found, response.into_list(), context)
                .map_err(to_acct_err(AccountOperation::Search))?;
        // Thread ids ride the object namespace, exactly as inventory and
        // hydration mint them: a thread id that does not name its account
        // would leave every thread-keyed door unable to route it.
        let items = items
            .into_iter()
            .map(|thread| ThreadId(qualify(owner, thread.0)))
            .collect();
        let unplaced = unplaced
            .into_iter()
            .map(|id| id.as_str().to_string())
            .collect();
        // `estimated_total` stays the server's collapsed-threads count
        // (`collapseThreads: true`): an estimate of threads, which an
        // unplaced hit (an email the server itself failed to thread) may
        // also be counted in. It is reported as that estimate, never
        // adjusted, since nothing here knows how the server counted it.
        Ok(ThreadSearchPage {
            page: Page {
                truncated: false,
                items,
                next_cursor: page.next_cursor,
                estimated_total: page.estimated_total,
                failed_ids: Vec::new(),
                skipped_scopes: Vec::new(),
            },
            unplaced: unplaced_hits(owner, unplaced, op),
        })
    })
}

/// The unplaced lane for native email ids, in walk order: each id
/// owner-qualified exactly as `search_messages` returns it, carrying the
/// contract violation that kept it out of a thread.
pub(super) fn unplaced_hits(
    owner: Option<&str>,
    unplaced: Vec<String>,
    op: AccountOperation,
) -> Vec<UnplacedHit> {
    unplaced
        .into_iter()
        .map(|native| {
            let id = qualify(owner, native);
            let error = crate::sync::error::contract_violation(
                op,
                Some(ErrorScope::Message {
                    id: id.clone().into(),
                }),
                format!("Email/get answered email {id} without the mandatory threadId"),
            );
            UnplacedHit {
                id: ObjectId(id),
                error,
            }
        })
        .collect()
}

/// Project a thread-id search answer, accounting for every submitted
/// email id.
///
/// A thread search is a query for emails followed by a projection onto
/// their threads. An email `Email/get` declares `notFound` was deleted
/// between the query and the get: the hit no longer exists, and an Outlook
/// user expects it simply gone from the results, so it is dropped.
///
/// An email answered by a row WITHOUT the `threadId` RFC 8621 makes
/// mandatory (absent or empty) is a confirmed match with no thread: it is
/// returned in the second list, by its requested id, deduplicated, in
/// query order, for `ThreadSearchPage::unplaced`. Failing the page instead
/// would withhold its good threads and its continuation, so a server that
/// keeps returning the hit would block the rest of the walk; an Outlook
/// user expects the match to stay visible as a lone message.
///
/// An id answered in neither list or answered twice is the answer
/// contradicting itself rather than a hit without a thread, so it still
/// fails the page, first failure in query order. These are server
/// defects, not transients, so no in-search retry is made; the error's own
/// recovery class tells the caller whether to retry.
///
/// Thread ids are deduplicated: a query that hits several messages of one
/// thread describes one thread, and `collapseThreads` is not guaranteed
/// to have collapsed them.
///
/// The projection is driven by the requested ids through the shared per-id
/// accounting (`read_answers`), never by the rows: a row for an email that
/// was not asked for, or a `notFound` entry for one, answers nothing; an id
/// carried by two rows (which may disagree on `threadId`) or by a row and
/// `notFound` is contradicted and fails rather than letting row order put an
/// unrelated conversation in the results. Output follows query order.
pub(super) fn reconcile_search_threads(
    requested: &[EmailId],
    not_found: &[EmailId],
    list: Vec<Email>,
    context: crate::core::answer::AnswerContext,
) -> crate::Result<(Vec<ThreadId>, Vec<EmailId>)> {
    let rows = list
        .into_iter()
        .map(|email| {
            (
                // An empty id names no email, even against an empty
                // requested id.
                email.id().filter(|id| !id.as_str().is_empty()).cloned(),
                email
                    .thread_id()
                    .map(ToString::to_string)
                    .filter(|thread| !thread.is_empty()),
            )
        })
        .collect();
    let answers =
        crate::core::answer::read_answers(requested, rows, not_found, |row| row.0.clone());

    let mut seen_threads = std::collections::HashSet::new();
    let mut items = Vec::new();
    let mut unplaced_seen = std::collections::HashSet::new();
    let mut unplaced = Vec::new();
    for (id, answer) in answers {
        let thread = match answer {
            crate::core::answer::IdAnswer::NotFound(_) => continue,
            answer => answer.into_result(id.as_str(), context)?.1,
        };
        let Some(thread) = thread else {
            if unplaced_seen.insert(id.clone()) {
                unplaced.push(id);
            }
            continue;
        };
        if seen_threads.insert(thread.clone()) {
            items.push(ThreadId(thread));
        }
    }
    Ok((items, unplaced))
}

pub(crate) fn search_messages(
    foreign_mail: Arc<crate::sync::registry::Registry>,
    request: SearchRequest,
) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
    Box::pin(async move {
        let op = AccountOperation::SearchMessages;
        validate_search_filter(request.filter.as_ref(), op)?;
        let (routed, owner) = route_search(&foreign_mail, request.filter.as_ref(), op)?;
        let owner = Some(owner.as_str());
        if verify::applies(routed, request.filter.as_ref()) {
            // A message surface places nothing in a thread, so it has no
            // unplaced hits to report.
            let (page, _) =
                verify::search(routed, request, verify::Surface::Messages, owner, op).await?;
            return Ok(qualify_page(page, |id| ObjectId(qualify(owner, id))));
        }
        let page = search_email_ids(routed, request, false, owner, op).await?;
        Ok(Page {
            truncated: false,
            items: page
                .items
                .into_iter()
                .map(|id| ObjectId(qualify(owner, id.into_string())))
                .collect(),
            next_cursor: page.next_cursor,
            estimated_total: page.estimated_total,
            failed_ids: Vec::new(),
            skipped_scopes: Vec::new(),
        })
    })
}

pub(super) async fn search_email_ids(
    mail: &MailAccount,
    request: SearchRequest,
    collapse_threads: bool,
    owner: Option<&str>,
    op: AccountOperation,
) -> Result<Page<EmailId>, AccountError> {
    let cursor = decode_position(request.page_cursor.as_deref(), owner, op)?;
    let declined = request.limit == Some(0);
    // The floor only keeps the built query well formed: a zero limit is
    // answered below, before the query is sent.
    let limit = request.limit.unwrap_or(50).max(1);
    // Inspect the same session snapshot that will carry the request.
    let mut envelope = mail.build();
    let dialect = SearchDialect::of(envelope.session_state().session());
    let query_request = build_search_query(
        request,
        collapse_threads,
        cursor.position,
        limit,
        dialect,
        op,
    )?;
    // The cursor's format, owner and tag were settled by the decode above,
    // so a retired cursor restarts paging even when its filter can no longer
    // be built; a well-formed one is compared against the query as it will
    // go on the wire.
    let criteria = search_criteria(&query_request);
    if let Some(minted) = cursor.criteria.as_deref() {
        crate::sync::page_cursor::check_search_criteria(minted, &criteria, op)?;
    }
    // A zero limit ends the walk with the empty terminal page once the
    // cursor and filter checks above have run and before any request: the
    // caller asked for no mail, so none is searched. The pinned `queryState`
    // is not compared, so the page makes no claim about whether the cursor
    // would still resume. Same rule on every provider's search surfaces
    // (reference/types/mail.md, "Zero-limit search").
    if declined {
        return Ok(Page::single(Vec::new(), Vec::new(), Vec::new()));
    }
    let query = envelope.call(query_request).map_err(to_acct_err(op))?;
    let response = envelope
        .send_single(&query)
        .await
        .map_err(to_acct_err(op))?;

    // The result set must not have moved between the page that minted the
    // cursor and this one. `Email/query` positions index an order the server
    // recomputes per call, so a `queryState` change means page 2 is being
    // taken from a DIFFERENT list than page 1: at a single delivery the
    // window slides by one and the caller silently loses a hit or sees a
    // duplicate. One delivered message is enough to move it, so this is not
    // terminal - it is a concurrency conflict: repeat the search.
    if let Some(pinned) = cursor.query_state.as_deref()
        && pinned != response.query_state()
    {
        return Err(crate::sync::error::search_result_set_superseded(op));
    }

    let total = query_total(response.total(), op)?;
    let served_from = response.position();
    let query_state = response.query_state().to_string();
    let ids = response.into_ids();
    let next_position = validate_search_page(cursor.position, served_from, ids.len(), total, op)?;

    // "The page came back full" is not evidence that more remains, and a
    // short page is not evidence that nothing does. `total` (which this query
    // always requests via `calculateTotal`) is the authoritative answer; with
    // no total the walk continues until an EMPTY page, the same rule the
    // anchored contact and calendar walks use. See `validate_search_page` for
    // why the envelope is checked before this test rather than after, and for
    // why the "server ignores position" non-termination residual this comment
    // used to accept is in fact detectable.
    let more = if ids.is_empty() {
        false
    } else if let Some(total) = total {
        // Both the served position and total retain the unsigned wire domain.
        next_position < total
    } else {
        true
    };
    let next_cursor =
        more.then(|| encode_position(next_position, &query_state, &criteria, owner).into());

    Ok(Page {
        truncated: false,
        items: ids,
        next_cursor,
        estimated_total: total,
        failed_ids: Vec::new(),
        skipped_scopes: Vec::new(),
    })
}

/// Check a search page's envelope against the invariants RFC 8620 s5.5 gives
/// it, and return the position a successor cursor would carry.
///
/// Four rules, each of which a conforming server satisfies for free. All are
/// checked BEFORE the termination test, so a broken envelope can never
/// present as a completed search - which is what the old
/// `next_position >= total` arm did on its own.
///
/// - The echoed `position` is an UnsignedInt in the response schema; a
///   negative one indexes nothing.
/// - On a NONEMPTY page `position` is the index of the first returned id and
///   `total` is the length of the whole result list, so
///   `position + served <= total`. A response claiming to have served past
///   the end of the list it just measured is CONTRADICTORY - it is not
///   evidence that the walk finished, which is exactly how `>= total` alone
///   read it.
/// - On a NONEMPTY continuation (a positive requested position, which only a
///   decoded cursor produces) the page must BEGIN where it was asked to. The
///   pinned `queryState` was verified equal just above, so the result list is
///   the same finite ordered list the previous page came from and there is
///   nothing for a conforming server to clamp against; an echo that
///   disagrees with the request means the window moved while the state did
///   not. Trusting the echo instead is what let a server silently re-serve
///   its own idea of the page.
/// - The successor must advance past the position this page resumed from.
///   Given the echo rule this is implied on a continuation and trivial on a
///   first page (`served >= 1` from position 0), so it does not bite at this
///   seam today; it is stated because it is the property TERMINATION rests
///   on, and it is the rule a relaxation of the echo check would otherwise
///   take away silently.
///
/// The last two are why the non-termination residual is detectable. It was
/// documented as undetectable - "a server that omits `total` and ignores
/// `position` is indistinguishable from an unbounded result set" - and that
/// is false. The query state is PINNED, so the result list is stable and
/// finite for the length of the walk; a walk that does not advance under an
/// unmoved state is a server contract violation, not a long list.
///
/// A count or sum that does not fit the cursor's `u64` position is
/// `Request(Malformed)`: it is the CURSOR representation that
/// cannot carry the value, and the caller's answer is to restart the search
/// rather than to conclude anything about the server.
pub(super) fn validate_search_page(
    requested: u64,
    served_from: u64,
    served: usize,
    total: Option<u64>,
    op: AccountOperation,
) -> Result<u64, AccountError> {
    if served > 0 && requested > 0 && served_from != requested {
        return Err(crate::sync::error::contract_violation(
            op,
            None,
            format!(
                "Email/query served page from position {served_from} for a continuation \
                 requested at {requested}, under an unmoved queryState"
            ),
        ));
    }
    let served_count = u64::try_from(served).map_err(|_| invalid_search_cursor(op))?;
    let next_position = served_from
        .checked_add(served_count)
        .ok_or_else(|| invalid_search_cursor(op))?;
    if served > 0 {
        if let Some(total) = total
            && next_position > total
        {
            return Err(crate::sync::error::contract_violation(
                op,
                None,
                format!(
                    "Email/query served {served} ids from position {served_from} of a result \
                     list it reports as {total} long"
                ),
            ));
        }
        if next_position <= requested {
            return Err(crate::sync::error::contract_violation(
                op,
                None,
                format!(
                    "Email/query did not advance past position {requested}: the successor \
                     would resume at {next_position}, under an unmoved queryState"
                ),
            ));
        }
    }
    Ok(next_position)
}

/// A decoded search page cursor: where in the result order the next page
/// starts, plus the `queryState` that order belonged to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SearchCursor {
    pub(super) position: u64,
    /// `None` only for the synthetic first page (no cursor supplied).
    pub(super) query_state: Option<String>,
    /// The criteria digest the cursor was minted under; `None` with
    /// `query_state`.
    pub(super) criteria: Option<String>,
}

/// The selection a search cursor is bound to: the `Email/query` as built,
/// without the per-page fields (position, limit, total) and the account,
/// which the owner binding already pins. That covers the filter exactly as
/// it goes on the wire (so a session dialect change counts), the fixed sort
/// and `collapseThreads`, which is what separates a thread search from a
/// message search over the same filter.
pub(super) fn search_criteria(query: &crate::email::EmailQuery) -> String {
    let mut selection = serde_json::to_value(query).expect("an Email/query always serializes");
    if let Some(object) = selection.as_object_mut() {
        for paging in [
            "position",
            "anchor",
            "anchorOffset",
            "limit",
            "calculateTotal",
            "accountId",
        ] {
            object.remove(paging);
        }
    }
    crate::sync::page_cursor::walk_criteria(&selection)
}

/// Build the `Email/query` a search page issues.
///
/// Split out from `search_email_ids` so the request shape is pinnable without
/// a live session; the sort in particular is load-bearing. RFC 8621 leaves the
/// order of an unsorted `Email/query` server-defined and guarantees nothing
/// about its stability across calls, while the page cursor here is a bare
/// integer position into that order. With no explicit comparator, paging a
/// search can duplicate and skip results on any server whose default order is
/// not stable, and returns a different order per server. Pin the same
/// `receivedAt desc` every inventory query in the crate pins.
pub(super) fn build_search_query(
    request: SearchRequest,
    collapse_threads: bool,
    position: u64,
    limit: u32,
    dialect: SearchDialect,
    op: AccountOperation,
) -> Result<crate::email::EmailQuery, AccountError> {
    let mut query_request = crate::email::EmailQuery::new()
        .collapse_threads(collapse_threads)
        .sort([query::Comparator::new(crate::email::query::Comparator::ReceivedAt).descending()])
        .position(query::QueryPosition::try_from(position).map_err(|_| invalid_search_cursor(op))?)
        .limit(usize::try_from(limit).unwrap_or(usize::MAX))
        .calculate_total(true);
    if let Some(filter) = build_search_filter(request.filter, request.provider_query, dialect, op)?
    {
        query_request = query_request.filter(filter);
    }
    Ok(query_request)
}

/// Search and anchored walks share the persisted cursor codec.
pub(super) fn encode_position(
    position: u64,
    query_state: &str,
    criteria: &str,
    owner: Option<&str>,
) -> Vec<u8> {
    crate::sync::page_cursor::encode_search(position, query_state, criteria, owner)
}

pub(super) fn decode_position(
    cursor: Option<&[u8]>,
    owner: Option<&str>,
    op: AccountOperation,
) -> Result<SearchCursor, AccountError> {
    Ok(
        match crate::sync::page_cursor::decode_search(cursor, owner, op)? {
            Some(decoded) => SearchCursor {
                position: decoded.position,
                query_state: Some(decoded.query_state),
                criteria: Some(decoded.criteria),
            },
            None => SearchCursor {
                position: 0,
                query_state: None,
                criteria: None,
            },
        },
    )
}

/// The server's non-standard search conditions, read from the session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct SearchDialect {
    /// The session advertises the Cyrus mail extension, whose
    /// `attachmentName` condition answers `AttachmentFilter::Name`.
    pub(super) attachment_name: bool,
    pub(super) sent_range: bool,
}

impl SearchDialect {
    pub(super) fn of(session: &crate::core::session::Session) -> Self {
        Self {
            attachment_name: session.has_capability(crate::email::query::CYRUS_MAIL_CAPABILITY),
            sent_range: session.has_capability(crate::email::query::STALWART_CAPABILITY),
        }
    }
}

fn build_search_filter(
    filter: Option<SearchFilter>,
    provider_query: Option<String>,
    dialect: SearchDialect,
    op: AccountOperation,
) -> Result<Option<query::Filter<crate::email::query::Filter>>, AccountError> {
    let mut filters = Vec::new();
    if let Some(filter) = filter {
        filters.push(search_filter_to_jmap(filter, dialect, op)?);
    }
    // A blank request-level query is no query, as on Graph; a nonblank one
    // goes verbatim, untrimmed, as text data.
    if let Some(provider_query) = provider_query
        && !provider_query.trim().is_empty()
    {
        filters.push(crate::email::query::Filter::text(provider_query).into());
    }
    Ok(match filters.len() {
        0 => None,
        1 => filters.pop(),
        _ => Some(query::Filter::and(filters)),
    })
}

fn search_filter_to_jmap(
    filter: SearchFilter,
    dialect: SearchDialect,
    op: AccountOperation,
) -> Result<query::Filter<crate::email::query::Filter>, AccountError> {
    Ok(match filter {
        SearchFilter::From(value) => crate::email::query::Filter::from(value).into(),
        SearchFilter::To(value) => query::Filter::or([
            crate::email::query::Filter::to(value.clone()),
            crate::email::query::Filter::cc(value.clone()),
            crate::email::query::Filter::bcc(value),
        ]),
        SearchFilter::Subject(value) => crate::email::query::Filter::subject(value).into(),
        SearchFilter::Body(value) => crate::email::query::Filter::body(value).into(),
        SearchFilter::Attachment(AttachmentFilter::Any) => {
            crate::email::query::Filter::has_attachment(true).into()
        }
        // A blank name is malformed on every provider, so it is reported as
        // such before any capability question.
        SearchFilter::Attachment(AttachmentFilter::Name(name)) if name.trim().is_empty() => {
            return Err(crate::sync::error::request_malformed(
                op,
                "attachment name search needs a name",
            ));
        }
        // An Outlook user on a Cyrus (Fastmail) account searches attachment
        // names through the server's own `attachmentName` index, sent only
        // when the session advertises the extension; the condition declares
        // its capability so `using` carries it. It is the bare leaf, not
        // `hasAttachment AND attachmentName`: the extra predicate would drop
        // valid hits and change what `Not` means. Unconditional sending is
        // not an option: a server that ignores an unknown condition rather
        // than answering `unsupportedFilter` would return a superset.
        SearchFilter::Attachment(AttachmentFilter::Name(name)) if dialect.attachment_name => {
            crate::email::query::Filter::attachment_name(name).into()
        }
        // RFC 8621 has no attachment-name or attachment-type condition, and
        // `text` searches headers and body text rather than names, so
        // sending `hasAttachment AND text(name)` would answer a different
        // question (it once did: an Outlook user asking for attachments named
        // "invoice" got every attachment-bearing message mentioning the
        // word). That full-text search stays available as
        // `And(Attachment(Any), ProviderQuery(text))`. On such a server a
        // `Name` leaf never reaches this projection: `verify` answers the
        // search by checking `bodyStructure` names itself. What is left here
        // is a `Name` leaf the caller routed past `verify` and the
        // attachment-type form, which no JMAP server can answer.
        SearchFilter::Attachment(_) => {
            return Err(crate::sync::error::unsupported_error(
                op,
                None,
                bifrost_types::UnsupportedReason::RequestShape,
                "this JMAP server has no attachment-name search extension, and JMAP has no \
                 attachment-type search condition",
            ));
        }
        // The same `text` filter the request-level `provider_query` becomes,
        // sent verbatim: it is text data, so nothing can escape a group.
        SearchFilter::ProviderQuery(value) => {
            if value.trim().is_empty() {
                return Err(crate::sync::error::request_malformed(
                    op,
                    "provider query leaf is empty",
                ));
            }
            crate::email::query::Filter::text(value).into()
        }
        // The owner qualifier is stripped here, never sent: `route_search`
        // already selected the owning account handle and refused a filter
        // that names two, so the native part is a mailbox id in exactly the
        // account this query addresses. Sending the qualified form is the
        // old defect - it matched nothing in the primary account and the
        // consumer got an empty page with no error.
        SearchFilter::In(container) => crate::email::query::Filter::in_mailbox(MailboxId::new(
            crate::sync::foreign::native_object(&container.0).to_string(),
        ))
        .into(),
        SearchFilter::Labeled(LabelId(label)) => crate::email::query::Filter::has_keyword(
            crate::email::keyword::Keyword::parse(label).map_err(to_acct_err(op))?,
        )
        .into(),
        SearchFilter::DateRange { after, before } => {
            // RFC 8621 before/after filter receivedAt. An Outlook user
            // searching by send date expects delayed deliveries and imports
            // to match their original send time.
            if (after.is_some() || before.is_some()) && !dialect.sent_range {
                return Err(crate::sync::error::unsupported_error(
                    op,
                    None,
                    bifrost_types::UnsupportedReason::RequestShape,
                    "this JMAP server does not advertise sent-date search",
                ));
            }
            let mut filters: Vec<query::Filter<crate::email::query::Filter>> = Vec::new();
            if let Some(after) = after {
                filters.push(
                    crate::email::query::Filter::sent_after(sent_date_bound(after, true, op)?)
                        .into(),
                );
            }
            if let Some(before) = before {
                filters.push(
                    crate::email::query::Filter::sent_before(sent_date_bound(before, false, op)?)
                        .into(),
                );
            }
            query::Filter::and(filters)
        }
        SearchFilter::And(filters) => query::Filter::and(
            filters
                .into_iter()
                .map(|filter| search_filter_to_jmap(filter, dialect, op))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        SearchFilter::Or(filters) => query::Filter::or(
            filters
                .into_iter()
                .map(|filter| search_filter_to_jmap(filter, dialect, op))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        SearchFilter::Not(filter) => {
            query::Filter::not([search_filter_to_jmap(*filter, dialect, op)?])
        }
        _ => {
            return Err(crate::sync::error::unsupported_error(
                op,
                None,
                bifrost_types::UnsupportedReason::RequestShape,
                "JMAP does not support this SearchFilter variant",
            ));
        }
    })
}

// Stalwart compares whole-second sent times using strict bounds. Use the
// second preceding the inclusive lower edge and round the exclusive upper
// edge up to the next integral second when it has a fractional part.
fn sent_date_bound(
    time: std::time::SystemTime,
    lower: bool,
    op: AccountOperation,
) -> Result<jiff::Timestamp, AccountError> {
    const NANOS_PER_SECOND: i128 = 1_000_000_000;
    let nanos = checked_timestamp(time, op)?.as_nanosecond();
    let second = (nanos - 1).div_euclid(NANOS_PER_SECOND);
    let second = if lower { second } else { second + 1 };
    jiff::Timestamp::from_nanosecond(second * NANOS_PER_SECOND)
        .map_err(|error| crate::sync::error::invalid_timestamp(op, error.to_string()))
}

/// Page cursors belong to the caller, never the engine's durable sync state.
/// An Outlook user expects a broken search to restart without clearing mail.
fn invalid_search_cursor(op: AccountOperation) -> AccountError {
    crate::sync::error::page_cursor_error(
        op,
        "search page cursor is malformed, retired or out of range".to_string(),
    )
}
