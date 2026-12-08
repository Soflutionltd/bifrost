//! Shared Gmail query encoding for search and stored filter criteria.

use std::time::SystemTime;

use bifrost_types::{
    AccountError, AccountOperation, AttachmentFilter, FilterCondition, Provider, SearchFilter,
};

use super::error::{GmailErrorContext, into_account_error};

fn invalid(op: AccountOperation, detail: impl Into<String>) -> AccountError {
    into_account_error(
        crate::Error::invalid_request(op, detail),
        GmailErrorContext::base(op),
    )
}

// Keep the public predicate algebras at the boundary: search has filename and
// label predicates while stored rules also have sizes and arbitrary headers.
// Unifying those public contracts belongs in their owning crate. Here both
// surfaces use one encoder so escaping, grouping and containers cannot drift.
//
// `op` stamps every refusal, so a `SearchMessages` request refused here reports
// `SearchMessages`, not `Search`.
pub(super) fn filter_query(
    filter: &SearchFilter,
    op: AccountOperation,
) -> Result<String, AccountError> {
    let condition = search_condition(filter, op)?;
    render(&condition, op, Origin::Search)
}

/// Where a condition tree came from, which decides whether its
/// `ProviderExpression`s are trusted. Search builds them itself (`filename:`,
/// `label:`) or has already checked the raw leaf in `search_condition`; a stored
/// rule's expression is caller (or Gmail `criteria.query`) text, so once it is
/// composed with anything it is screened and grouped. The one exemption, a raw
/// expression filling the whole native query field, is `filters.rs`'s call.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    Search,
    Stored,
}

/// The shared raw-text screen under Gmail's group delimiters: `()` and `{}`
/// (Gmail's OR group) on one stack, no backslash. Applied to raw Gmail text
/// spliced beside or inside terms the encoder builds; a standalone request
/// `provider_query` is never screened.
fn gmail_raw_embeddable(raw: &str) -> bool {
    bifrost_types::embeddable_raw_query(raw, &[('(', ')'), ('{', '}')])
}

/// A blank (empty or whitespace-only) value would render as a valueless
/// operator (`subject:` with nothing after it), whose reading Gmail does not
/// define: it may take the next term as its value. Folding it to "every
/// message" instead could widen a stored rule that moves or deletes mail, so
/// an explicit blank is refused, as a blank attachment name already is. An
/// enterprise user with an empty search box expects no term, which is the
/// consumer's absent leaf, not a blank one.
fn refuse_blank(value: &str, what: &str, op: AccountOperation) -> Result<(), AccountError> {
    if sanitize_term(value).is_empty() {
        Err(invalid(op, format!("{what} search needs a value")))
    } else {
        Ok(())
    }
}

/// Every blank operand in a condition tree as written, before `reduce` can
/// fold a constant sibling over it and hide it (`Or(And([]), Subject(""))`).
/// Search reaches this through `render` after `search_condition`; a stored
/// rule reaches it at `criteria_from_condition`, before the rule splits into
/// native fields and query fragments, and again through `render`.
pub(super) fn refuse_blank_operands(
    condition: &FilterCondition,
    op: AccountOperation,
) -> Result<(), AccountError> {
    match condition {
        FilterCondition::From(value) => refuse_blank(value, "sender", op),
        FilterCondition::To(value)
        | FilterCondition::Cc(value)
        | FilterCondition::Recipient(value) => refuse_blank(value, "recipient", op),
        FilterCondition::Subject(value) => refuse_blank(value, "subject", op),
        FilterCondition::Body(value) => refuse_blank(value, "body", op),
        FilterCondition::InContainer(container) => refuse_blank(&container.0, "folder", op),
        FilterCondition::And(items) | FilterCondition::Or(items) => items
            .iter()
            .try_for_each(|item| refuse_blank_operands(item, op)),
        FilterCondition::Not(item) => refuse_blank_operands(item, op),
        _ => Ok(()),
    }
}

fn search_condition(
    filter: &SearchFilter,
    op: AccountOperation,
) -> Result<FilterCondition, AccountError> {
    Ok(match filter {
        SearchFilter::From(value) => FilterCondition::From(value.clone()),
        SearchFilter::To(value) => FilterCondition::To(value.clone()),
        SearchFilter::Subject(value) => FilterCondition::Subject(value.clone()),
        SearchFilter::Body(value) => FilterCondition::Body(value.clone()),
        SearchFilter::Attachment(AttachmentFilter::Any) => FilterCondition::HasAttachment(true),
        // Gmail's own attachment-name search (name or extension, word
        // matching), which is what the shared Name form promises.
        SearchFilter::Attachment(AttachmentFilter::Name(name)) => {
            if name.trim().is_empty() {
                return Err(invalid(op, "attachment name search needs a name"));
            }
            FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                expression: format!("filename:{}", query_term(name)),
            }
        }
        // Gmail has no MIME-type operator; `filename:application/pdf` would
        // be a filename search, so the type form is refused, not faked.
        SearchFilter::Attachment(_) => {
            return Err(into_account_error(
                crate::Error::unsupported(op),
                GmailErrorContext::base(op),
            ));
        }
        // Raw Gmail query, as `provider_query` takes it, parenthesised so an
        // inner OR or a leading `-` stays inside this leaf. The balance check
        // stops an unmatched `)` or quote from escaping the group.
        SearchFilter::ProviderQuery(raw) => {
            let raw = sanitize_term(raw);
            if raw.is_empty() {
                return Err(invalid(op, "provider query leaf is empty"));
            }
            if !gmail_raw_embeddable(&raw) {
                return Err(invalid(
                    op,
                    "provider query leaf has unbalanced parentheses, braces or quotes, \
                     or a backslash",
                ));
            }
            FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                expression: format!("({raw})"),
            }
        }
        SearchFilter::In(container) => FilterCondition::InContainer(container.clone()),
        // Checked here: past this point it is an encoder-built expression.
        SearchFilter::Labeled(label) => {
            refuse_blank(&label.0, "label", op)?;
            FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                expression: format!("label:{}", query_term(&label.0)),
            }
        }
        SearchFilter::DateRange { after, before } => FilterCondition::DateRange {
            after: *after,
            before: *before,
        },
        SearchFilter::And(items) => FilterCondition::And(
            items
                .iter()
                .map(|item| search_condition(item, op))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        SearchFilter::Or(items) => FilterCondition::Or(
            items
                .iter()
                .map(|item| search_condition(item, op))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        SearchFilter::Not(item) => FilterCondition::Not(Box::new(search_condition(item, op)?)),
        _ => {
            return Err(into_account_error(
                crate::Error::unsupported(op),
                GmailErrorContext::base(op),
            ));
        }
    })
}

enum Reduced {
    Constant(bool),
    Condition(FilterCondition),
}

fn reduce(condition: &FilterCondition) -> Reduced {
    match condition {
        FilterCondition::DateRange {
            after: None,
            before: None,
        } => Reduced::Constant(true),
        FilterCondition::And(items) | FilterCondition::Or(items) => {
            let and = matches!(condition, FilterCondition::And(_));
            let mut kept = Vec::new();
            for item in items {
                match reduce(item) {
                    Reduced::Constant(value) if value != and => return Reduced::Constant(value),
                    Reduced::Constant(_) => {}
                    Reduced::Condition(item) => kept.push(item),
                }
            }
            match kept.len() {
                0 => Reduced::Constant(and),
                1 => Reduced::Condition(kept.remove(0)),
                _ => Reduced::Condition(if and {
                    FilterCondition::And(kept)
                } else {
                    FilterCondition::Or(kept)
                }),
            }
        }
        FilterCondition::Not(item) => match reduce(item) {
            Reduced::Constant(value) => Reduced::Constant(!value),
            Reduced::Condition(item) => Reduced::Condition(FilterCondition::Not(Box::new(item))),
        },
        other => Reduced::Condition(other.clone()),
    }
}

/// Stored-filter entry: the rule's `ProviderExpression`s are raw text.
pub(super) fn condition_query(
    condition: &FilterCondition,
    op: AccountOperation,
) -> Result<String, AccountError> {
    render(condition, op, Origin::Stored)
}

fn render(
    condition: &FilterCondition,
    op: AccountOperation,
    origin: Origin,
) -> Result<String, AccountError> {
    refuse_blank_operands(condition, op)?;
    match reduce(condition) {
        // Gmail has no Boolean literals. A predicate and its complement keep
        // constants explicit without widening the mailbox scope with in:anywhere.
        // Users expect an all/none query to compose with provider terms too.
        Reduced::Constant(true) => Ok("(has:attachment OR -has:attachment)".into()),
        Reduced::Constant(false) => Ok("has:attachment -has:attachment".into()),
        Reduced::Condition(condition) => compile_condition(
            &condition,
            op,
            Context {
                positive: true,
                origin,
            },
        ),
    }
}

#[derive(Clone, Copy)]
struct Context {
    /// Even negation depth; decides date rounding.
    positive: bool,
    origin: Origin,
}

fn nonempty(fragment: String, op: AccountOperation) -> Result<String, AccountError> {
    if fragment.is_empty() {
        Err(invalid(
            op,
            "empty Gmail query fragment or unfolded Boolean constant",
        ))
    } else {
        Ok(fragment)
    }
}

fn compile_condition(
    condition: &FilterCondition,
    op: AccountOperation,
    cx: Context,
) -> Result<String, AccountError> {
    let positive = cx.positive;
    let fragment = match condition {
        FilterCondition::From(value) => Ok(format!("from:{}", query_term(value))),
        FilterCondition::To(value)
        | FilterCondition::Cc(value)
        | FilterCondition::Recipient(value) => Ok(format!("to:{}", query_term(value))),
        FilterCondition::Subject(value) => Ok(format!("subject:{}", query_term(value))),
        // Gmail has no body-only operator: a bare term is its free-text search,
        // which also matches headers such as the subject. Kept because it is
        // what Gmail's own search does for message text and refusing it would
        // remove body search from Gmail accounts; the widening (and the
        // narrowing it causes beneath `Not`) is recorded in reference/google/search.md, "Body matching".
        FilterCondition::Body(value) => Ok(query_term(value)),
        FilterCondition::HasAttachment(true) => Ok("has:attachment".to_string()),
        FilterCondition::HasAttachment(false) => Ok("-has:attachment".to_string()),
        FilterCondition::InContainer(container) => Ok(container_query(&container.0)),
        FilterCondition::SizeGreaterThan(size) => Ok(format!("larger:{size}")),
        FilterCondition::SizeLessThan(size) => Ok(format!("smaller:{size}")),
        FilterCondition::DateRange { after, before } => {
            let mut parts = Vec::new();
            if let Some(after) = after {
                parts.push(format!(
                    "after:{}",
                    gmail_date(
                        *after,
                        if positive {
                            BoundSide::After
                        } else {
                            BoundSide::Before
                        },
                        op
                    )?
                ));
            }
            if let Some(before) = before {
                parts.push(format!(
                    "before:{}",
                    gmail_date(
                        *before,
                        if positive {
                            BoundSide::Before
                        } else {
                            BoundSide::After
                        },
                        op
                    )?
                ));
            }
            Ok(parts.join(" "))
        }
        FilterCondition::ProviderExpression {
            provider,
            expression,
        } => {
            let expression = gmail_expression(*provider, expression, op)?;
            match cx.origin {
                Origin::Search => Ok(expression),
                // Composed with anything, raw text is screened and grouped: a
                // balanced but incomplete `subject:a OR` would otherwise take
                // the next term as its right-hand side.
                Origin::Stored if gmail_raw_embeddable(&expression) => {
                    Ok(format!("({expression})"))
                }
                Origin::Stored => Err(invalid(
                    op,
                    "Gmail query expression has unbalanced parentheses, \
                     braces or quotes, or a backslash",
                )),
            }
        }
        FilterCondition::And(items) => items
            .iter()
            .map(|item| compile_condition(item, op, cx))
            .collect::<Result<Vec<_>, _>>()
            .map(|items| items.join(" ")),
        // Gmail binds OR tighter than juxtaposition, so `a b OR c` is
        // `a AND (b OR c)`. Every operand is grouped, not only the ones that
        // look multi-term: no text test can tell one term from `(a)(b)` or a
        // bare `OR`, and a two-sided date range or the Archive container is
        // several terms too.
        FilterCondition::Or(items) => items
            .iter()
            .map(|item| compile_condition(item, op, cx).map(|item| format!("({item})")))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|items| nonempty(items.join(" OR "), op))
            .map(|items| format!("({items})")),
        FilterCondition::Not(item) => Ok(format!(
            "-({})",
            compile_condition(
                item,
                op,
                Context {
                    positive: !positive,
                    origin: cx.origin,
                },
            )?
        )),
        FilterCondition::HeaderContains { .. } => Err(invalid(
            op,
            "Gmail filters do not support arbitrary header conditions",
        )),
        _ => Err(invalid(op, "unsupported Gmail filter condition")),
    }?;
    nonempty(fragment, op)
}

/// A Gmail `ProviderExpression`'s text, sanitized and nonempty, unscreened.
/// Stored filters send it as is when it fills the whole native query field.
pub(super) fn gmail_expression(
    provider: Provider,
    expression: &str,
    op: AccountOperation,
) -> Result<String, AccountError> {
    if provider == Provider::Gmail {
        nonempty(sanitize_term(expression), op)
    } else {
        Err(invalid(
            op,
            "Gmail filters accept only Provider::Gmail expressions; \
             Provider::Google names the non-mail Google APIs",
        ))
    }
}

pub(super) fn sanitize_term(value: &str) -> String {
    value
        .chars()
        .map(|ch| if matches!(ch, '\r' | '\n') { ' ' } else { ch })
        .collect::<String>()
        .trim()
        .to_string()
}

/// A value Gmail would read as itself, bare; anything that could lex as syntax
/// is quoted. A colon would make `in:trash` (a `Body` search, or `re:x` after
/// `subject:`) an operator, a leading `-` a negation, and a bare `OR` / `AND`
/// the keyword. A quoted phrase is the only literal form Gmail documents; it is
/// still a phrase search, not proof that every string round-trips.
fn query_term(value: &str) -> String {
    let sanitized = sanitize_term(value);
    if sanitized
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | '@' | '/'))
        && !sanitized.starts_with('-')
        && !matches!(sanitized.as_str(), "OR" | "AND")
    {
        sanitized
    } else {
        format!(
            "\"{}\"",
            sanitized.replace('\\', "\\\\").replace('"', "\\\"")
        )
    }
}

// User labels are sent by id (`label:Label_123`). Gmail documents `label:` as
// taking the display name; whether REST `q` also resolves an id is unverified
// and needs a live probe. Resolving to a name is not a safe substitute: Gmail's
// name spelling (space and `/` become `-`) can make two labels collide, and a
// stored rule written by name drifts on rename. `labelIds` on the list calls
// only expresses a positive top-level conjunct.
fn container_query(id: &str) -> String {
    super::flags::container_search_operator(id)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("label:{}", query_term(id)))
}

/// Positive range sides: `After` floors and `Before` ceils to whole seconds.
/// The compiler swaps them under odd negation to round inward.
#[derive(Clone, Copy)]
pub(super) enum BoundSide {
    After,
    Before,
}

pub(super) fn gmail_date(
    time: SystemTime,
    side: BoundSide,
    op: AccountOperation,
) -> Result<String, AccountError> {
    // Round outward when asserted, inward beneath odd negation: an enterprise
    // user expects rounding to preserve every real match of the whole query.
    let elapsed = time.duration_since(SystemTime::UNIX_EPOCH).map_err(|_| {
        invalid(
            op,
            "Gmail query date bounds must be on or after the Unix epoch",
        )
    })?;
    let mut secs = elapsed.as_secs();
    if matches!(side, BoundSide::Before) && elapsed.subsec_nanos() != 0 {
        secs = secs
            .checked_add(1)
            .ok_or_else(|| invalid(op, "Gmail query date bound exceeds signed Unix seconds"))?;
    }
    let seconds = i64::try_from(secs)
        .map_err(|_| invalid(op, "Gmail query date bound exceeds signed Unix seconds"))?;
    Ok(seconds.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::ContainerId;

    fn filter_query(filter: &SearchFilter) -> Result<String, AccountError> {
        super::filter_query(filter, AccountOperation::Search)
    }

    #[test]
    fn container_queries_share_case_insensitive_system_vocabulary() {
        for id in ["inbox", "sent", "draft", "trash", "spam", "Archive"] {
            assert_eq!(
                container_query(id),
                container_query(&id.to_ascii_uppercase())
            );
        }
        assert!(container_query("Archive").starts_with("-in:inbox"));
        assert_eq!(container_query("Label_Case"), "label:Label_Case");
    }

    #[test]
    fn refusals_name_the_receiving_search_operation() {
        let op = AccountOperation::SearchMessages;
        let pdf = SearchFilter::Attachment(AttachmentFilter::MediaType(
            bifrost_types::MediaTypePattern::parse("application/pdf").unwrap(),
        ));
        // Unsupported carries the operation in its kind and recovery as well
        // as in `operation()`; nesting proves the recursion keeps it.
        let nested = SearchFilter::Or(vec![
            SearchFilter::Subject("a".into()),
            SearchFilter::Not(Box::new(pdf)),
        ]);
        let err = super::filter_query(&nested, op).expect_err("no type operator");
        assert_eq!(err.operation(), Some(op));
        assert_eq!(
            err.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(op)
        );
        assert_eq!(
            err.recovery(),
            &bifrost_types::RecoveryClass::Unsupported(op)
        );
        let malformed = SearchFilter::And(vec![
            SearchFilter::From("x@example.com".into()),
            SearchFilter::Not(Box::new(SearchFilter::ProviderQuery("a) OR (b".into()))),
        ]);
        let err = super::filter_query(&malformed, op).expect_err("unbalanced");
        assert_eq!(err.operation(), Some(op));
        assert!(matches!(
            err.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
    }

    #[test]
    fn compiler_refuses_unfolded_constants() {
        for condition in [
            FilterCondition::DateRange {
                after: None,
                before: None,
            },
            FilterCondition::And(vec![]),
            FilterCondition::Or(vec![]),
        ] {
            let cx = Context {
                positive: true,
                origin: Origin::Search,
            };
            let err = compile_condition(&condition, AccountOperation::Search, cx)
                .expect_err("constant must have been folded");
            assert!(matches!(
                err.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ));
        }
    }

    #[test]
    fn constants_fold_before_gmail_rendering() {
        let all = SearchFilter::DateRange {
            after: None,
            before: None,
        };
        let leaf = SearchFilter::Subject("x".into());
        for constant in [all, SearchFilter::And(vec![])] {
            assert_eq!(
                filter_query(&SearchFilter::Or(vec![constant.clone(), leaf.clone()])).unwrap(),
                "(has:attachment OR -has:attachment)"
            );
            assert_eq!(
                filter_query(&SearchFilter::Not(Box::new(constant))).unwrap(),
                "has:attachment -has:attachment"
            );
        }
        assert_eq!(
            filter_query(&SearchFilter::Or(vec![])).unwrap(),
            "has:attachment -has:attachment"
        );
        assert_eq!(
            filter_query(&SearchFilter::Or(vec![SearchFilter::Or(vec![]), leaf])).unwrap(),
            "subject:x"
        );
    }

    #[test]
    fn negated_dates_round_inward_and_double_negation_outward() {
        let t = SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(131_696_250);
        let range = SearchFilter::DateRange {
            after: Some(t),
            before: Some(t),
        };
        let negated = SearchFilter::Not(Box::new(range));
        assert_eq!(
            filter_query(&negated).unwrap(),
            "-(after:131697 before:131696)"
        );
        assert_eq!(
            filter_query(&SearchFilter::Not(Box::new(negated))).unwrap(),
            "-(-(after:131696 before:131697))"
        );
    }

    #[test]
    fn empty_provider_fragment_is_malformed() {
        let err = condition_query(
            &FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                expression: " \r\n ".into(),
            },
            AccountOperation::FilterCreate,
        )
        .expect_err("empty fragment");
        assert!(matches!(
            err.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
    }

    #[test]
    fn date_bounds_keep_time_of_day_on_both_surfaces() {
        let after = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(131_696);
        let before = after + std::time::Duration::from_secs(123);
        let search = SearchFilter::DateRange {
            after: Some(after),
            before: Some(before),
        };
        let rule = FilterCondition::DateRange {
            after: Some(after),
            before: Some(before),
        };
        assert_eq!(filter_query(&search).unwrap(), "after:131696 before:131819");
        assert_eq!(
            condition_query(&rule, AccountOperation::FilterCreate).unwrap(),
            "after:131696 before:131819"
        );
    }

    #[test]
    fn unrepresentable_date_bounds_are_refused() {
        let op = AccountOperation::Search;
        let before_epoch = SystemTime::UNIX_EPOCH - std::time::Duration::from_secs(1);
        assert!(gmail_date(before_epoch, BoundSide::After, op).is_err());
        assert!(gmail_date(before_epoch, BoundSide::Before, op).is_err());
    }

    #[test]
    fn fractional_bounds_round_outward() {
        let op = AccountOperation::Search;
        let t = SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(131_696_250);
        assert_eq!(gmail_date(t, BoundSide::After, op).unwrap(), "131696");
        assert_eq!(gmail_date(t, BoundSide::Before, op).unwrap(), "131697");
        let whole = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(131_696);
        assert_eq!(gmail_date(whole, BoundSide::Before, op).unwrap(), "131696");
        let search = SearchFilter::DateRange {
            after: Some(t),
            before: Some(t),
        };
        assert_eq!(filter_query(&search).unwrap(), "after:131696 before:131697");
    }

    #[test]
    fn search_and_rule_queries_share_nested_encoding() {
        let search = SearchFilter::And(vec![
            SearchFilter::From("Ada Example".into()),
            SearchFilter::Or(vec![
                SearchFilter::In(ContainerId("Archive".into())),
                SearchFilter::Not(Box::new(SearchFilter::Attachment(AttachmentFilter::Any))),
            ]),
        ]);
        let rule = FilterCondition::And(vec![
            FilterCondition::From("Ada Example".into()),
            FilterCondition::Or(vec![
                FilterCondition::InContainer(ContainerId("Archive".into())),
                FilterCondition::Not(Box::new(FilterCondition::HasAttachment(true))),
            ]),
        ]);
        let encoded = filter_query(&search).unwrap();
        assert_eq!(
            encoded,
            condition_query(&rule, AccountOperation::FilterCreate).unwrap(),
        );
        assert_eq!(
            encoded,
            format!(
                "from:\"Ada Example\" (({}) OR (-(has:attachment)))",
                container_query("Archive"),
            ),
        );
    }

    #[test]
    fn attachment_forms_map_to_gmail_operators_or_are_refused() {
        let name = |value: &str| SearchFilter::Attachment(AttachmentFilter::Name(value.into()));
        assert_eq!(
            filter_query(&SearchFilter::Attachment(AttachmentFilter::Any)).unwrap(),
            "has:attachment"
        );
        // No magic word: a file called "attachment" is a name search.
        assert_eq!(
            filter_query(&name("attachment")).unwrap(),
            "filename:attachment"
        );
        assert_eq!(
            filter_query(&SearchFilter::Not(Box::new(name("q3 report")))).unwrap(),
            "-(filename:\"q3 report\")"
        );
        for empty in ["", "  "] {
            let err = filter_query(&name(empty)).expect_err("empty name");
            assert!(matches!(
                err.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ));
        }
        let pdf = SearchFilter::Attachment(AttachmentFilter::MediaType(
            bifrost_types::MediaTypePattern::parse("application/pdf").unwrap(),
        ));
        assert!(matches!(
            filter_query(&pdf).expect_err("no type operator").kind(),
            bifrost_types::AccountErrorKind::Unsupported(_)
        ));
    }

    #[test]
    fn a_raw_query_leaf_stays_inside_its_group() {
        let search = SearchFilter::And(vec![
            SearchFilter::ProviderQuery("from:a OR from:b".into()),
            SearchFilter::Subject("budget".into()),
        ]);
        assert_eq!(
            filter_query(&search).unwrap(),
            "(from:a OR from:b) subject:budget"
        );
        assert_eq!(
            filter_query(&SearchFilter::Not(Box::new(SearchFilter::ProviderQuery(
                "larger:5M".into()
            ))))
            .unwrap(),
            "-((larger:5M))"
        );
        for bad in ["", " ", "a) OR (b", "\"open", "{from:a", "\"a\\\"", "a\\b"] {
            let err = filter_query(&SearchFilter::ProviderQuery(bad.into())).expect_err(bad);
            assert!(matches!(
                err.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ));
        }
    }

    #[test]
    fn blank_operands_are_refused_even_where_folding_would_hide_them() {
        let malformed = |err: AccountError| {
            matches!(
                err.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            )
        };
        for blank in ["", "  ", "\r\n"] {
            for leaf in [
                SearchFilter::From(blank.into()),
                SearchFilter::To(blank.into()),
                SearchFilter::Subject(blank.into()),
                SearchFilter::Body(blank.into()),
                SearchFilter::In(ContainerId(blank.into())),
                SearchFilter::Labeled(bifrost_types::LabelId(blank.into())),
            ] {
                // An empty And is constant true, so the Or would fold to
                // true and drop the blank leaf unless it is judged first.
                let hidden = SearchFilter::Or(vec![SearchFilter::And(vec![]), leaf.clone()]);
                for search in [leaf, hidden] {
                    let err = filter_query(&search).expect_err("blank operand");
                    assert!(malformed(err), "{search:?}");
                }
            }
            let op = AccountOperation::FilterCreate;
            for rule in [
                FilterCondition::From(blank.into()),
                FilterCondition::Recipient(blank.into()),
                FilterCondition::Cc(blank.into()),
                FilterCondition::Subject(blank.into()),
                FilterCondition::Or(vec![
                    FilterCondition::DateRange {
                        after: None,
                        before: None,
                    },
                    FilterCondition::InContainer(ContainerId(blank.into())),
                ]),
            ] {
                let err = condition_query(&rule, op).expect_err("blank operand");
                assert!(malformed(err), "{rule:?}");
            }
        }
    }

    #[test]
    fn every_or_operand_is_its_own_group() {
        let subject = |value: &str| SearchFilter::Subject(value.into());
        let t = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(100);
        let search = SearchFilter::Or(vec![
            SearchFilter::And(vec![subject("a"), subject("b")]),
            subject("c"),
            SearchFilter::DateRange {
                after: Some(t),
                before: Some(t),
            },
            SearchFilter::In(ContainerId("Archive".into())),
        ]);
        assert_eq!(
            filter_query(&search).unwrap(),
            format!(
                "((subject:a subject:b) OR (subject:c) OR (after:100 before:100) OR ({}))",
                container_query("Archive"),
            ),
        );
    }

    #[test]
    fn values_that_would_lex_as_syntax_are_quoted() {
        for (value, encoded) in [
            ("in:trash", "\"in:trash\""),
            ("OR", "\"OR\""),
            ("AND", "\"AND\""),
            ("-draft", "\"-draft\""),
            ("+draft", "\"+draft\""),
            ("or", "or"),
            ("re-run", "re-run"),
            ("ada@example.com", "ada@example.com"),
        ] {
            assert_eq!(
                filter_query(&SearchFilter::Body(value.into())).unwrap(),
                encoded,
                "{value}"
            );
        }
        assert_eq!(
            filter_query(&SearchFilter::Subject("re:budget".into())).unwrap(),
            "subject:\"re:budget\""
        );
    }

    #[test]
    fn generated_quoted_atoms_are_not_raw_checked() {
        // The encoder's own escaped quote must not trip the raw boundary.
        let name = SearchFilter::Attachment(AttachmentFilter::Name("a\"b.pdf".into()));
        let search = SearchFilter::Or(vec![name.clone(), SearchFilter::Not(Box::new(name))]);
        assert_eq!(
            filter_query(&search).unwrap(),
            "((filename:\"a\\\"b.pdf\") OR (-(filename:\"a\\\"b.pdf\")))"
        );
    }

    #[test]
    fn stored_raw_expressions_are_screened_everywhere() {
        let op = AccountOperation::FilterCreate;
        let raw = |value: &str| FilterCondition::ProviderExpression {
            provider: Provider::Gmail,
            expression: value.into(),
        };
        assert_eq!(
            condition_query(&raw("{from:a from:b} \"x (y\""), op).unwrap(),
            "({from:a from:b} \"x (y\")"
        );
        // Grouped inside a nested And, so an incomplete OR keeps to itself.
        let and = FilterCondition::And(vec![raw("subject:a OR"), raw("subject:b")]);
        assert_eq!(
            condition_query(&FilterCondition::Not(Box::new(and)), op).unwrap(),
            "-((subject:a OR) (subject:b))"
        );
        for grouped in [
            raw("a) b"),
            raw("\"invoice"),
            raw("({)}"),
            FilterCondition::Or(vec![raw("a) OR (b"), FilterCondition::Subject("c".into())]),
            FilterCondition::Not(Box::new(raw("{a"))),
        ] {
            let err = condition_query(&grouped, op).expect_err("escapes its group");
            assert!(matches!(
                err.kind(),
                bifrost_types::AccountErrorKind::Request(
                    bifrost_types::RequestErrorKind::Malformed
                )
            ));
        }
    }
}
