//! Attachment-name search on a JMAP server without an attachment-name
//! condition, answered by checking `bodyStructure` part names on the client.
//!
//! RFC 8621 has no attachment-name condition; only Cyrus' `attachmentName`
//! extension does, and that path stays in `search_filter_to_jmap`. Every
//! other server (Stalwart among them) would otherwise refuse
//! `Attachment(Name)`, and an Outlook user there could not find the mail
//! carrying "invoice.pdf". So the search is evaluated in two steps:
//!
//! 1. **Universe.** The filter with every `Name` leaf widened - `TRUE` under
//!    an even number of `Not`s, `FALSE` under an odd number, constants
//!    folded - conjoined with the request-level provider query. Widening
//!    cannot lose a hit. It is walked by position in the same pinned
//!    `receivedAt desc` order as every search, without `collapseThreads`.
//! 2. **Exact predicate, per candidate.** Each candidate's
//!    `bodyStructure` names are substituted into the ORIGINAL filter and
//!    constants are folded. `FALSE` drops it, `TRUE` keeps it, and any
//!    remaining residual is asked of the server as ONE query,
//!    `And(universe, residual, receivedAt window)`, read to completion and
//!    intersected with the candidates that share that residual. The
//!    residual is evaluated whole, never as separately queried subtrees:
//!    two subtree answers read at different moments can both be true of a
//!    message that never satisfied their conjunction (a message moved
//!    from A to B between reads would match `And(In(A), In(B))`).
//!
//! A message's `bodyStructure`, `receivedAt` and `threadId` are immutable
//! (RFC 8621 s4.1), so the local half stays true of that id across the
//! reads. The window only narrows the residual query; it contains every
//! candidate's `receivedAt`, so it changes no answer. It does not bound
//! that query's size when many messages share one timestamp (a bulk
//! import): the query is still read to completion, slow but exact.
//!
//! Paging: one call consumes at most [`SCAN_BUDGET`] universe positions and
//! stops early once `limit` items matched, so a page can be short or empty
//! while its cursor continues the walk. `estimated_total` is `None`: the
//! server's total counts the universe, not the matches. A thread search
//! emits a thread at its first matching member in walk order; the server
//! cannot collapse threads by a predicate it does not evaluate (the
//! representative it would pick need not be the member that matched), so
//! the cursor carries every thread already returned.

use super::{
    MailAccount, SearchDialect, build_search_filter, invalid_search_cursor, query_total,
    search_filter_to_jmap, to_acct_err, validate_search_page,
};
use crate::core::query;
use crate::email::{BodyProperty, EmailBodyPart, EmailGet, EmailId, Property as EmailProperty};
use bifrost_types::{
    AccountError, AccountOperation, AttachmentFilter, Page, SearchFilter, SearchRequest,
};
use std::collections::{HashMap, HashSet};

/// Universe positions one call may consume. It bounds how long a search
/// for a rare name runs before the user sees a page and can stop.
pub(super) const SCAN_BUDGET: usize = 500;

/// Candidates hydrated per `Email/get`, further capped by the session's
/// `maxObjectsInGet`.
const CHUNK: usize = 100;

/// Ids per page of a residual membership query.
const RESIDUAL_PAGE: usize = 256;

/// Bound into every cursor with the criteria: a change to what `Name`
/// matches must restart walks minted under the old rule.
const MATCHER: &str = "part-name-substring-1";

type JmapFilter = query::Filter<crate::email::query::Filter>;

/// Which result surface is being served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Surface {
    Threads,
    Messages,
}

/// Whether this search must be verified on the client: the filter names an
/// attachment and the session (read from the snapshot a request would use)
/// does not advertise a server-side attachment-name condition.
pub(super) fn applies(mail: &MailAccount, filter: Option<&SearchFilter>) -> bool {
    filter.is_some_and(has_name)
        && !SearchDialect::of(mail.build().session_state().session()).attachment_name
}

fn has_name(filter: &SearchFilter) -> bool {
    match filter {
        SearchFilter::Attachment(AttachmentFilter::Name(_)) => true,
        SearchFilter::And(filters) | SearchFilter::Or(filters) => filters.iter().any(has_name),
        SearchFilter::Not(inner) => has_name(inner),
        _ => false,
    }
}

/// A filter with its `Name` leaves decided, constants folded.
#[derive(Debug, Clone)]
enum Folded {
    Const(bool),
    Filter(SearchFilter),
}

/// Decide every `Name` leaf through `name(text, odd)`, where `odd` says the
/// leaf sits under an odd number of `Not`s, and fold the constants. A
/// subtree without a `Name` leaf is returned untouched, so its meaning on
/// the wire (an empty `And`, say) is exactly what the server path sends.
fn fold(filter: &SearchFilter, odd: bool, name: &dyn Fn(&str, bool) -> bool) -> Folded {
    if !has_name(filter) {
        return Folded::Filter(filter.clone());
    }
    match filter {
        SearchFilter::Attachment(AttachmentFilter::Name(text)) => Folded::Const(name(text, odd)),
        SearchFilter::And(filters) | SearchFilter::Or(filters) => {
            let conjunction = matches!(filter, SearchFilter::And(_));
            let mut kept = Vec::new();
            for inner in filters {
                match fold(inner, odd, name) {
                    // `false` absorbs a conjunction, `true` a disjunction.
                    Folded::Const(value) if value != conjunction => {
                        return Folded::Const(value);
                    }
                    Folded::Const(_) => {}
                    Folded::Filter(inner) => kept.push(inner),
                }
            }
            match kept.len() {
                0 => Folded::Const(conjunction),
                1 => Folded::Filter(kept.pop().expect("one kept branch")),
                _ if conjunction => Folded::Filter(SearchFilter::And(kept)),
                _ => Folded::Filter(SearchFilter::Or(kept)),
            }
        }
        SearchFilter::Not(inner) => match fold(inner, !odd, name) {
            Folded::Const(value) => Folded::Const(!value),
            Folded::Filter(inner) => Folded::Filter(SearchFilter::Not(Box::new(inner))),
        },
        other => Folded::Filter(other.clone()),
    }
}

/// The over-approximation the universe query selects: a `Name` leaf is
/// `TRUE` where widening helps the whole filter and `FALSE` where its
/// negation does.
fn widen(filter: &SearchFilter) -> Folded {
    fold(filter, false, &|_, odd| !odd)
}

/// The filter as one candidate answers it: its own part names decide every
/// `Name` leaf.
fn residual(filter: &SearchFilter, names: &[String]) -> Folded {
    fold(filter, false, &|text, _| name_matches(names, text))
}

/// A case-insensitive substring of any part name, the same rule IMAP
/// applies to decoded filenames. `names` are already folded.
fn name_matches(names: &[String], text: &str) -> bool {
    let needle = fold_case(text);
    names.iter().any(|name| name.contains(&needle))
}

/// Per-character lowercase. `str::to_lowercase` applies the final-sigma
/// rule, so "ΟΣ.pdf" folds to "ος.pdf" while the term "Σ.pdf" folds to
/// "σ.pdf" and a literal substring would miss; folding each character on
/// its own keeps both operands under one context-free mapping.
fn fold_case(text: &str) -> String {
    text.chars().flat_map(char::to_lowercase).collect()
}

/// Every part name in a `bodyStructure`, lowercased, inline parts included
/// (Cyrus' `attachmentName` matches those too, and an Outlook user sees an
/// inline image's name in the message). An embedded `message/rfc822` part
/// counts by its own name only: RFC 8621 does not descend into it, and the
/// user sees the forwarded message, not its contents, as the attachment.
///
/// A missing observation must never read as "no such name", because under
/// `Not(Name)` that would show mail the filter excludes. So a part without
/// its `type`, or a `multipart/*` part without its `subParts`, fails the
/// page. An absent `name` is read as `null`: RFC 8621 makes it nullable,
/// and servers commonly omit null members, so refusing it would refuse
/// every search on them.
fn part_names(part: &EmailBodyPart, out: &mut Vec<String>) -> Result<(), crate::Error> {
    let kind = part
        .content_type()
        .ok_or(crate::Error::MissingResponseField(
            "Email/get.bodyStructure.type",
        ))?;
    if let Some(name) = part.name() {
        out.push(fold_case(name));
    }
    if kind
        .get(..10)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("multipart/"))
    {
        let children = part.sub_parts().ok_or(crate::Error::MissingResponseField(
            "Email/get.bodyStructure.subParts",
        ))?;
        for child in children {
            part_names(child, out)?;
        }
    }
    Ok(())
}

/// One hydrated universe member.
#[derive(Debug, Clone)]
struct Candidate {
    id: EmailId,
    /// `None` when the server answered without the mandatory `threadId`.
    thread: Option<String>,
    received: i64,
    names: Vec<String>,
}

/// The cursor criteria: the universe query as sent, the original tree, the
/// provider query, the surface and the matcher rule.
fn criteria(
    universe: &crate::email::EmailQuery,
    request: &SearchRequest,
    surface: Surface,
) -> String {
    crate::sync::page_cursor::walk_criteria(&serde_json::json!({
        "universe": super::search_criteria(universe),
        "filter": format!("{:?}", request.filter),
        "providerQuery": request.provider_query,
        "surface": format!("{surface:?}"),
        "matcher": MATCHER,
    }))
}

fn universe_query(
    filter: Option<&JmapFilter>,
    position: u64,
    limit: usize,
    op: AccountOperation,
) -> Result<crate::email::EmailQuery, AccountError> {
    let mut query = crate::email::EmailQuery::new()
        .collapse_threads(false)
        .sort([query::Comparator::new(crate::email::query::Comparator::ReceivedAt).descending()])
        .position(query::QueryPosition::try_from(position).map_err(|_| invalid_search_cursor(op))?)
        .limit(limit)
        .calculate_total(true);
    if let Some(filter) = filter {
        query = query.filter(filter.clone());
    }
    Ok(query)
}

/// Answer one search page by client verification. Items are native email
/// ids (`Messages`) or native thread ids (`Threads`); the caller qualifies.
/// The second list holds, for `Threads` only, the native email ids of
/// matched candidates this page consumed that carry no `threadId`, in walk
/// order and once each (see `ThreadSearchPage::unplaced`).
pub(super) async fn search(
    mail: &MailAccount,
    request: SearchRequest,
    surface: Surface,
    owner: Option<&str>,
    op: AccountOperation,
) -> Result<(Page<String>, Vec<String>), AccountError> {
    let cursor =
        crate::sync::page_cursor::decode_verified(request.page_cursor.as_deref(), owner, op)?;
    let declined = request.limit == Some(0);
    let limit = usize::try_from(request.limit.unwrap_or(50).max(1)).unwrap_or(usize::MAX);
    let (dialect, max_get) = {
        let envelope = mail.build();
        let session = envelope.session_state().session();
        (
            SearchDialect::of(session),
            session.object_limits().max_objects_in_get.get(),
        )
    };
    let filter = request
        .filter
        .clone()
        .expect("verification applies only to a filter naming an attachment");
    let widened = widen(&filter);
    let empty_universe = matches!(widened, Folded::Const(false));
    let universe = match widened {
        Folded::Filter(tree) => {
            build_search_filter(Some(tree), request.provider_query.clone(), dialect, op)?
        }
        Folded::Const(_) => build_search_filter(None, request.provider_query.clone(), dialect, op)?,
    };
    let criteria = criteria(
        &universe_query(universe.as_ref(), 0, 1, op)?,
        &request,
        surface,
    );
    if let Some(minted) = cursor.as_ref() {
        crate::sync::page_cursor::check_search_criteria(&minted.criteria, &criteria, op)?;
    }
    check_leaves(&filter, dialect, op)?;
    // A zero limit ends the walk before any request, as on the server path;
    // a universe that is empty by construction (a `Name` that every branch
    // needs to be absent and present at once) holds no mail to search.
    if declined || empty_universe {
        return Ok((Page::single(Vec::new(), Vec::new(), Vec::new()), Vec::new()));
    }

    let (mut position, mut pinned, emitted) = match cursor {
        Some(cursor) => (cursor.position, Some(cursor.query_state), cursor.emitted),
        None => (0, None, Vec::new()),
    };
    let mut seen: HashSet<String> = emitted.iter().cloned().collect();
    let mut emitted = emitted;
    let mut items = Vec::new();
    let mut unplaced_seen = HashSet::new();
    let mut unplaced = Vec::new();
    let mut scanned = 0usize;
    let mut exhausted = false;
    // `limit` bounds the hits a page returns, unplaced ones included.
    'walk: while scanned < SCAN_BUDGET && items.len() + unplaced.len() < limit {
        let want = CHUNK.min(SCAN_BUDGET - scanned).min(max_get).max(1);
        let response = mail
            .call(universe_query(universe.as_ref(), position, want, op)?)
            .await
            .map_err(to_acct_err(op))?;
        if let Some(pinned) = pinned.as_deref()
            && pinned != response.query_state()
        {
            return Err(crate::sync::error::search_result_set_superseded(op));
        }
        pinned = Some(response.query_state().to_string());
        let total = query_total(response.total(), op)?;
        let served_from = response.position();
        let ids = response.into_ids();
        let next = checked_page(position, served_from, ids.len(), total, op)?;
        if ids.is_empty() {
            exhausted = true;
            break;
        }
        let candidates = hydrate(mail, &ids, op).await?;
        let verdicts = decide(mail, &filter, universe.as_ref(), &candidates, dialect, op).await?;
        for (offset, (candidate, matched)) in candidates.iter().zip(verdicts).enumerate() {
            position = served_from
                .checked_add(u64::try_from(offset + 1).map_err(|_| invalid_search_cursor(op))?)
                .ok_or_else(|| invalid_search_cursor(op))?;
            scanned += 1;
            if let (Some(candidate), true) = (candidate, matched) {
                match surface {
                    Surface::Messages => items.push(candidate.id.as_str().to_string()),
                    Surface::Threads => match &candidate.thread {
                        Some(thread) => {
                            if seen.insert(thread.clone()) {
                                emitted.push(thread.clone());
                                items.push(thread.clone());
                            }
                        }
                        // Matched, and this page consumed its position, but
                        // the server gave it no thread: reported, not
                        // placed, and the walk goes on.
                        None => {
                            let id = candidate.id.as_str().to_string();
                            if unplaced_seen.insert(id.clone()) {
                                unplaced.push(id);
                            }
                        }
                    },
                }
            }
            // The end of a known list ends the walk even when this
            // candidate also filled the page: a cursor past the last
            // position would cost a call that can only answer nothing, or
            // report a superseded walk the user already saw complete.
            if total.is_some_and(|total| position >= total) {
                exhausted = true;
                break 'walk;
            }
            if items.len() + unplaced.len() >= limit {
                break 'walk;
            }
        }
        debug_assert_eq!(position, next);
    }
    let next_cursor = match (exhausted, pinned) {
        (false, Some(state)) => Some(
            crate::sync::page_cursor::encode_verified(
                position,
                &state,
                &criteria,
                if surface == Surface::Threads {
                    emitted
                } else {
                    Vec::new()
                },
                owner,
            )
            .into(),
        ),
        _ => None,
    };
    Ok((
        Page {
            truncated: false,
            items,
            next_cursor,
            estimated_total: None,
            failed_ids: Vec::new(),
            skipped_scopes: Vec::new(),
        },
        unplaced,
    ))
}

/// Hydrate one universe chunk, in query order. `None` marks an email the
/// server declares deleted between the query and the get: an Outlook user
/// expects it gone from the results. A missing `threadId` is carried as
/// `None`: it decides no part of the predicate, so the candidate is still
/// verified and, if it matches, reported unplaced on a thread search (a
/// message search never needs the thread). Any other unanswerable id, or a
/// missing `receivedAt` or `bodyStructure`, fails the page, since a missing
/// observation could read as a match under `Not(Name)`.
async fn hydrate(
    mail: &MailAccount,
    ids: &[EmailId],
    op: AccountOperation,
) -> Result<Vec<Option<Candidate>>, AccountError> {
    let response = mail
        .call(
            EmailGet::new()
                .ids(ids.to_vec())
                .properties([
                    EmailProperty::Id,
                    EmailProperty::ThreadId,
                    EmailProperty::ReceivedAt,
                    EmailProperty::BodyStructure,
                ])
                .body_properties([
                    BodyProperty::Name,
                    BodyProperty::Type,
                    BodyProperty::SubParts,
                ]),
        )
        .await
        .map_err(to_acct_err(op))?;
    let not_found = response.not_found().to_vec();
    let context = response.answer_context;
    let answers = crate::core::answer::read_answers(ids, response.into_list(), &not_found, |row| {
        row.id().filter(|id| !id.as_str().is_empty()).cloned()
    });
    answers
        .into_iter()
        .map(|(id, answer)| {
            let email = match answer {
                crate::core::answer::IdAnswer::NotFound(_) => return Ok(None),
                answer => answer.into_result(id.as_str(), context)?,
            };
            let thread = email
                .thread_id()
                .map(ToString::to_string)
                .filter(|thread| !thread.is_empty());
            let received = email
                .received_at()
                .ok_or(crate::Error::MissingResponseField("Email/get.receivedAt"))?;
            let structure = email
                .body_structure()
                .ok_or(crate::Error::MissingResponseField(
                    "Email/get.bodyStructure",
                ))?;
            let mut names = Vec::new();
            part_names(structure, &mut names)?;
            Ok(Some(Candidate {
                id,
                thread,
                received,
                names,
            }))
        })
        .collect::<crate::Result<Vec<_>>>()
        .map_err(to_acct_err(op))
}

/// Decide every hydrated candidate of one chunk against the original
/// filter. Candidates sharing a residual share one server query.
async fn decide(
    mail: &MailAccount,
    filter: &SearchFilter,
    universe: Option<&JmapFilter>,
    candidates: &[Option<Candidate>],
    dialect: SearchDialect,
    op: AccountOperation,
) -> Result<Vec<bool>, AccountError> {
    let mut verdicts = vec![false; candidates.len()];
    // Keyed by the residual's own debug form, so equal residuals group.
    let mut groups: HashMap<String, (SearchFilter, Vec<usize>)> = HashMap::new();
    for (index, candidate) in candidates.iter().enumerate() {
        let Some(candidate) = candidate else {
            continue;
        };
        match residual(filter, &candidate.names) {
            Folded::Const(value) => verdicts[index] = value,
            Folded::Filter(tree) => {
                groups
                    .entry(format!("{tree:?}"))
                    .or_insert_with(|| (tree, Vec::new()))
                    .1
                    .push(index);
            }
        }
    }
    for (tree, members) in groups.into_values() {
        let received = members
            .iter()
            .filter_map(|index| candidates[*index].as_ref().map(|c| c.received));
        let (Some(earliest), Some(latest)) = (received.clone().min(), received.max()) else {
            continue;
        };
        let mut conditions = Vec::new();
        if let Some(universe) = universe {
            conditions.push(universe.clone());
        }
        conditions.push(search_filter_to_jmap(tree, dialect, op)?);
        // `receivedAt` is read at whole seconds, floored, and `before` is
        // exclusive. The lower edge is one second early because released
        // Stalwart (v0.15.5) reads `after` as strict where RFC 8621 makes it
        // inclusive; widening is free since the answer is intersected with
        // the members. A bound that cannot be represented is left off.
        if let Some(after) = earliest
            .checked_sub(1)
            .and_then(|second| jiff::Timestamp::from_second(second).ok())
        {
            conditions.push(crate::email::query::Filter::after(after).into());
        }
        if let Some(before) = latest
            .checked_add(1)
            .and_then(|second| jiff::Timestamp::from_second(second).ok())
        {
            conditions.push(crate::email::query::Filter::before(before).into());
        }
        let matching = members_of(mail, query::Filter::and(conditions), op).await?;
        for index in members {
            if let Some(candidate) = &candidates[index] {
                verdicts[index] = matching.contains(&candidate.id);
            }
        }
    }
    Ok(verdicts)
}

/// Every id a residual query selects, read to completion under its own
/// pinned `queryState` and sort. A short page proves no absence and an empty
/// page before the reported total is a contradiction: either read as the
/// end would silently lose a hit.
async fn members_of(
    mail: &MailAccount,
    filter: JmapFilter,
    op: AccountOperation,
) -> Result<HashSet<EmailId>, AccountError> {
    let mut position = 0u64;
    let mut pinned: Option<String> = None;
    let mut found = HashSet::new();
    loop {
        let response = mail
            .call(universe_query(Some(&filter), position, RESIDUAL_PAGE, op)?)
            .await
            .map_err(to_acct_err(op))?;
        if let Some(pinned) = pinned.as_deref()
            && pinned != response.query_state()
        {
            return Err(crate::sync::error::search_result_set_superseded(op));
        }
        pinned = Some(response.query_state().to_string());
        let total = query_total(response.total(), op)?;
        let served_from = response.position();
        let ids = response.into_ids();
        let next = checked_page(position, served_from, ids.len(), total, op)?;
        if ids.is_empty() {
            return Ok(found);
        }
        found.extend(ids);
        position = next;
        if total.is_some_and(|total| position >= total) {
            return Ok(found);
        }
    }
}

/// [`validate_search_page`] plus the two rules a walk that consumes every
/// position needs on top of it. Both walks here read their list to the end
/// and treat an empty page as that end, so a page must begin exactly where
/// it was asked to (position 0 included: an echo above it would skip a
/// prefix), and an empty page before the reported total is a contradiction,
/// never completion. Either misreading silently loses hits.
fn checked_page(
    requested: u64,
    served_from: u64,
    served: usize,
    total: Option<u64>,
    op: AccountOperation,
) -> Result<u64, AccountError> {
    let next = validate_search_page(requested, served_from, served, total, op)?;
    if served > 0 && served_from != requested {
        return Err(crate::sync::error::contract_violation(
            op,
            None,
            format!(
                "Email/query served page from position {served_from} when {requested} was \
                 requested"
            ),
        ));
    }
    if served == 0
        && let Some(total) = total
        && requested < total
    {
        return Err(crate::sync::error::contract_violation(
            op,
            None,
            format!(
                "Email/query served no ids at position {requested} of a result list it reports \
                 as {total} long"
            ),
        ));
    }
    Ok(next)
}

/// Refuse, before any request, a leaf no JMAP server here can answer
/// (the attachment-type form, a sent date without the extension, a blank
/// operand). Every non-`Name` leaf is projected as written: a leaf that
/// only some candidates' residuals expose would otherwise fail the walk on
/// whichever page first reached such a candidate, and the same search
/// would succeed or fail depending on the mailbox.
fn check_leaves(
    filter: &SearchFilter,
    dialect: SearchDialect,
    op: AccountOperation,
) -> Result<(), AccountError> {
    match filter {
        SearchFilter::Attachment(AttachmentFilter::Name(_)) => Ok(()),
        SearchFilter::And(filters) | SearchFilter::Or(filters) => filters
            .iter()
            .try_for_each(|inner| check_leaves(inner, dialect, op)),
        SearchFilter::Not(inner) => check_leaves(inner, dialect, op),
        other => search_filter_to_jmap(other.clone(), dialect, op).map(drop),
    }
}

#[cfg(test)]
#[path = "search_verify_tests.rs"]
mod tests;
