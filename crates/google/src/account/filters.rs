//! Gmail settings filters: list, create, delete, and typed-rule mapping.
//!
//! Audit boundary: the 2026-07 google bug sweep did NOT line-audit this
//! module; it was skipped as already test-dense. A later auditor should read
//! it fresh rather than assuming that sweep covered it.

use std::sync::Arc;

use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, ContainerId, FilterAction, FilterCondition,
    FilterDiagnostic, FilterDiagnosticSeverity, FilterRule, FilterRuleCreate, FilterValidation,
    Provider, ServerFilter, ServerFilterCreate, ServerFilterId,
};

use crate::client::GmailClient;
use crate::types::{
    GmailFilter, GmailFilterAction, GmailFilterCriteria, GmailFilterSizeComparison,
};

use super::error::{GmailErrorContext, into_account_error};
use super::flags;
use super::flags::{LABEL_STARRED, LABEL_TRASH, LABEL_UNREAD};
#[cfg(test)]
use super::query::container_query;
use super::query::{condition_query, gmail_expression, refuse_blank_operands, sanitize_term};

pub(crate) fn list(
    client: Arc<GmailClient>,
) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
    Box::pin(async move {
        let filters = client
            .list_filters()
            .await
            .map_err(to_acct_err(AccountOperation::FiltersList))?;
        filters
            .into_iter()
            .map(rule_from_gmail)
            .map(|result| result.map(ServerFilter::Rule))
            .collect()
    })
}

pub(crate) fn create(
    client: Arc<GmailClient>,
    filter: ServerFilterCreate,
) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
    Box::pin(async move {
        let ServerFilterCreate::Rule(rule) = filter else {
            return Err(unsupported(
                AccountOperation::FilterCreate,
                "Gmail filters only support typed rules",
            ));
        };
        let request = gmail_filter_from_rule(rule, AccountOperation::FilterCreate)?;
        let created = client
            .create_filter(&request)
            .await
            .map_err(to_acct_err(AccountOperation::FilterCreate))?;
        Ok(super::created::created_or_unidentified(
            created.id,
            "id",
            "created Gmail filter has no usable id",
            GmailErrorContext::base(AccountOperation::FilterCreate),
        )
        .map(ServerFilterId))
    })
}

pub(crate) fn delete(
    client: Arc<GmailClient>,
    filter: ServerFilterId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        client
            .delete_filter(&filter.0)
            .await
            .map_err(to_acct_err(AccountOperation::FilterDelete))
    })
}

pub(crate) fn validate(
    filter: ServerFilterCreate,
) -> AccountFuture<Result<FilterValidation, AccountError>> {
    Box::pin(async move {
        let ServerFilterCreate::Rule(rule) = filter else {
            return Ok(validation_error("Gmail filters only support typed rules"));
        };
        match gmail_filter_from_rule(rule, AccountOperation::FilterValidate) {
            Ok(_) => Ok(FilterValidation::default()),
            Err(error) => Ok(validation_error(error.to_string())),
        }
    })
}

fn to_acct_err(op: AccountOperation) -> impl Fn(crate::error::Error) -> AccountError {
    move |err| into_account_error(err, GmailErrorContext::base(op))
}

fn unsupported(op: AccountOperation, detail: &'static str) -> AccountError {
    into_account_error(
        crate::error::Error::unsupported_with(op, detail),
        GmailErrorContext::base(op),
    )
}

fn invalid(op: AccountOperation, detail: impl Into<String>) -> AccountError {
    into_account_error(
        crate::error::Error::invalid_request(op, detail),
        GmailErrorContext::base(op),
    )
}

fn validation_error(message: impl Into<String>) -> FilterValidation {
    FilterValidation {
        diagnostics: vec![FilterDiagnostic {
            severity: FilterDiagnosticSeverity::Error,
            message: message.into(),
            line: None,
            column: None,
        }],
    }
}

fn rule_from_gmail(filter: GmailFilter) -> Result<FilterRule, AccountError> {
    let id = filter.id.ok_or_else(|| {
        into_account_error(
            crate::error::Error::missing_field("id", "listed Gmail filter has no id"),
            GmailErrorContext::base(AccountOperation::FiltersList),
        )
    })?;
    Ok(FilterRule {
        id: ServerFilterId(id),
        name: None,
        is_enabled: true,
        condition: condition_from_criteria(filter.criteria),
        actions: actions_from_gmail(filter.action),
        stop_processing: false,
    })
}

fn condition_from_criteria(criteria: GmailFilterCriteria) -> FilterCondition {
    let mut conditions = Vec::new();
    if let Some(value) = criteria.from {
        conditions.push(FilterCondition::From(value));
    }
    if let Some(value) = criteria.to {
        conditions.push(FilterCondition::Recipient(value));
    }
    if let Some(value) = criteria.subject {
        conditions.push(FilterCondition::Subject(value));
    }
    if let Some(value) = criteria.query {
        conditions.push(FilterCondition::ProviderExpression {
            provider: Provider::Gmail,
            expression: value,
        });
    }
    if let Some(value) = criteria.negated_query {
        conditions.push(FilterCondition::Not(Box::new(
            FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                expression: value,
            },
        )));
    }
    if let Some(value) = criteria.has_attachment {
        conditions.push(FilterCondition::HasAttachment(value));
    }
    if let (Some(size), Some(comparison)) = (criteria.size, criteria.size_comparison) {
        match comparison {
            GmailFilterSizeComparison::Larger => {
                conditions.push(FilterCondition::SizeGreaterThan(size));
            }
            GmailFilterSizeComparison::Smaller => {
                conditions.push(FilterCondition::SizeLessThan(size));
            }
        }
    }
    match conditions.len() {
        0 => FilterCondition::And(Vec::new()),
        1 => conditions.remove(0),
        _ => FilterCondition::And(conditions),
    }
}

fn actions_from_gmail(action: GmailFilterAction) -> Vec<FilterAction> {
    let mut actions = Vec::new();
    for id in action.add_label_ids {
        actions.push(FilterAction::AddLabel(ContainerId(id)));
    }
    for id in action.remove_label_ids {
        actions.push(FilterAction::RemoveLabel(ContainerId(id)));
    }
    if let Some(address) = action.forward {
        actions.push(FilterAction::RedirectTo(address));
    }
    if actions.is_empty() {
        actions.push(FilterAction::Keep);
    }
    actions
}

fn gmail_filter_from_rule(
    rule: FilterRuleCreate,
    op: AccountOperation,
) -> Result<GmailFilter, AccountError> {
    if rule.name.is_some() {
        return Err(invalid(op, "Gmail filters do not store rule names"));
    }
    if !rule.is_enabled {
        return Err(invalid(op, "Gmail filters cannot be created disabled"));
    }
    if rule.stop_processing {
        return Err(invalid(op, "Gmail filters do not support stop-processing"));
    }

    let criteria = criteria_from_condition(&rule.condition, op)?;
    let action = action_from_filter_actions(&rule.actions, op)?;
    if action.add_label_ids.is_empty()
        && action.remove_label_ids.is_empty()
        && action.forward.is_none()
    {
        return Err(invalid(op, "Gmail filters require at least one action"));
    }
    Ok(GmailFilter {
        id: None,
        criteria,
        action,
    })
}

#[derive(Default)]
struct CriteriaBuilder {
    criteria: GmailFilterCriteria,
    query: Vec<String>,
    /// Top-level raw expressions, and raw children of top-level `Not`s, held
    /// back until the shape of the whole query is known.
    raw: Vec<String>,
    negated_raw: Vec<String>,
}

fn criteria_from_condition(
    condition: &FilterCondition,
    op: AccountOperation,
) -> Result<GmailFilterCriteria, AccountError> {
    // A blank operand is refused before the rule splits into native fields
    // (where `from: ""` would read as no sender restriction at all) and query
    // fragments. A rule listed from Gmail with a blank criterion is read back
    // unchanged and so refused here on recreation: whether Gmail reads an
    // explicit blank (`negatedQuery: " "` above all) as absent or as a term is
    // undocumented, and dropping it could misreport what a rule matches.
    refuse_blank_operands(condition, op)?;
    let mut builder = CriteriaBuilder::default();
    apply_condition(&mut builder, condition, op)?;
    // A raw expression that fills its whole native field is sent as Gmail
    // returned it, so a filter listed from Gmail (including one this crate
    // wrote, whose escaped quotes the delimiter screen refuses) recreates as
    // read. Composed with anything else it is screened and grouped, so it
    // cannot merge with or borrow a sibling across the join.
    if builder.negated_raw.len() == 1 {
        builder.criteria.negated_query = builder.negated_raw.pop();
    }
    for raw in std::mem::take(&mut builder.negated_raw) {
        builder.query.push(condition_query(
            &FilterCondition::Not(Box::new(raw_condition(raw))),
            op,
        )?);
    }
    if builder.raw.len() == 1 && builder.query.is_empty() {
        builder.criteria.query = builder.raw.pop();
    }
    for raw in std::mem::take(&mut builder.raw) {
        builder
            .query
            .push(condition_query(&raw_condition(raw), op)?);
    }
    if !builder.query.is_empty() {
        builder.criteria.query = Some(builder.query.join(" "));
    }
    Ok(builder.criteria)
}

fn raw_condition(expression: String) -> FilterCondition {
    FilterCondition::ProviderExpression {
        provider: Provider::Gmail,
        expression,
    }
}

fn apply_condition(
    builder: &mut CriteriaBuilder,
    condition: &FilterCondition,
    op: AccountOperation,
) -> Result<(), AccountError> {
    match condition {
        FilterCondition::From(value) => set_or_query(
            &mut builder.criteria.from,
            sanitize_term(value),
            condition_query(condition, op)?,
            &mut builder.query,
        ),
        FilterCondition::To(value)
        | FilterCondition::Cc(value)
        | FilterCondition::Recipient(value) => {
            set_or_query(
                &mut builder.criteria.to,
                sanitize_term(value),
                condition_query(condition, op)?,
                &mut builder.query,
            );
        }
        FilterCondition::Subject(value) => set_or_query(
            &mut builder.criteria.subject,
            sanitize_term(value),
            condition_query(condition, op)?,
            &mut builder.query,
        ),
        FilterCondition::HasAttachment(value) => {
            if builder.criteria.has_attachment.is_none() {
                builder.criteria.has_attachment = Some(*value);
            } else {
                builder.query.push(condition_query(condition, op)?);
            }
        }
        FilterCondition::SizeGreaterThan(size) => set_size_or_query(
            &mut builder.criteria,
            *size,
            GmailFilterSizeComparison::Larger,
            condition_query(condition, op)?,
            &mut builder.query,
        ),
        FilterCondition::SizeLessThan(size) => set_size_or_query(
            &mut builder.criteria,
            *size,
            GmailFilterSizeComparison::Smaller,
            condition_query(condition, op)?,
            &mut builder.query,
        ),
        FilterCondition::DateRange {
            after: None,
            before: None,
        } => {}
        FilterCondition::Body(_)
        | FilterCondition::InContainer(_)
        | FilterCondition::DateRange { .. }
        | FilterCondition::Or(_) => builder.query.push(condition_query(condition, op)?),
        FilterCondition::ProviderExpression {
            provider,
            expression,
        } => {
            // Validated now, kept unsanitized: a whole native field goes out
            // byte for byte, and embedding sanitizes it on the way in.
            gmail_expression(*provider, expression, op)?;
            builder.raw.push(expression.clone());
        }
        FilterCondition::And(items) => {
            for item in items {
                apply_condition(builder, item, op)?;
            }
        }
        FilterCondition::Not(child) => match &**child {
            // A negated raw expression is Gmail's own `negatedQuery` shape.
            FilterCondition::ProviderExpression {
                provider,
                expression,
            } => {
                gmail_expression(*provider, expression, op)?;
                builder.negated_raw.push(expression.clone());
            }
            // Compile the negation itself so fractional bounds round inward.
            // Compiling its child into negatedQuery would lose that polarity.
            _ => builder.query.push(condition_query(condition, op)?),
        },
        FilterCondition::HeaderContains { .. } => {
            return Err(invalid(
                op,
                "Gmail filters do not support arbitrary header conditions",
            ));
        }
        _ => return Err(invalid(op, "unsupported Gmail filter condition")),
    }
    Ok(())
}

fn set_or_query(
    slot: &mut Option<String>,
    value: String,
    query: String,
    queries: &mut Vec<String>,
) {
    if slot.is_none() {
        *slot = Some(value);
    } else {
        queries.push(query);
    }
}

fn set_size_or_query(
    criteria: &mut GmailFilterCriteria,
    size: u64,
    comparison: GmailFilterSizeComparison,
    query: String,
    queries: &mut Vec<String>,
) {
    if criteria.size.is_none() {
        criteria.size = Some(size);
        criteria.size_comparison = Some(comparison);
    } else {
        queries.push(query);
    }
}

fn action_from_filter_actions(
    actions: &[FilterAction],
    op: AccountOperation,
) -> Result<GmailFilterAction, AccountError> {
    let mut gmail = GmailFilterAction::default();
    for action in actions {
        match action {
            FilterAction::Keep => {}
            FilterAction::Delete | FilterAction::MoveTo(_) => {
                let destination = match action {
                    FilterAction::MoveTo(container) => container.0.as_str(),
                    _ => LABEL_TRASH,
                };
                let patch = flags::move_placement_patch(destination, None);
                for id in patch.add_label_ids {
                    push_unique(&mut gmail.add_label_ids, &id);
                }
                for id in patch.remove_label_ids {
                    push_unique(&mut gmail.remove_label_ids, &id);
                }
            }
            FilterAction::AddLabel(container) => {
                push_unique(&mut gmail.add_label_ids, &container.0);
            }
            FilterAction::RemoveLabel(container) => {
                push_unique(&mut gmail.remove_label_ids, &container.0);
            }
            FilterAction::MarkRead => push_unique(&mut gmail.remove_label_ids, LABEL_UNREAD),
            FilterAction::MarkUnread => push_unique(&mut gmail.add_label_ids, LABEL_UNREAD),
            FilterAction::Star => push_unique(&mut gmail.add_label_ids, LABEL_STARRED),
            FilterAction::Unstar => push_unique(&mut gmail.remove_label_ids, LABEL_STARRED),
            FilterAction::ForwardTo(address) | FilterAction::RedirectTo(address) => {
                if gmail
                    .forward
                    .as_deref()
                    .is_some_and(|existing| existing != address)
                {
                    return Err(invalid(
                        op,
                        "Gmail filters support only one forwarding address",
                    ));
                }
                gmail.forward = Some(address.clone());
            }
            FilterAction::Discard
            | FilterAction::SetKeyword(_)
            | FilterAction::ClearKeyword(_)
            | FilterAction::Reject { .. } => {
                return Err(invalid(op, "unsupported Gmail filter action"));
            }
            _ => return Err(invalid(op, "unsupported Gmail filter action")),
        }
    }
    Ok(gmail)
}

fn push_unique(values: &mut Vec<String>, value: &str) {
    if !values.iter().any(|existing| existing == value) {
        values.push(value.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negated_date_criteria_keep_rounding_polarity() {
        let t = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(1250);
        let condition = FilterCondition::Not(Box::new(FilterCondition::DateRange {
            after: Some(t),
            before: Some(t),
        }));
        let criteria = criteria_from_condition(&condition, AccountOperation::FilterCreate).unwrap();
        assert_eq!(criteria.query.as_deref(), Some("-(after:2 before:1)"));
        assert!(criteria.negated_query.is_none());
    }

    #[test]
    fn flattened_raw_fragments_cannot_merge_across_the_join() {
        // Joined with a space, these two would become one phrase.
        let raw = |value: &str| FilterCondition::ProviderExpression {
            provider: Provider::Gmail,
            expression: value.into(),
        };
        let condition = FilterCondition::And(vec![raw("\"invoice"), raw("urgent\"")]);
        assert!(criteria_from_condition(&condition, AccountOperation::FilterCreate).is_err());
        let op = AccountOperation::FilterCreate;
        let fine = FilterCondition::And(vec![raw("larger:5M"), raw("{a b}")]);
        let criteria = criteria_from_condition(&fine, op).unwrap();
        assert_eq!(criteria.query.as_deref(), Some("(larger:5M) ({a b})"));
        // An incomplete OR cannot take its sibling as a right-hand side.
        let borrow = FilterCondition::And(vec![raw("subject:a OR"), raw("subject:b")]);
        let criteria = criteria_from_condition(&borrow, op).unwrap();
        assert_eq!(
            criteria.query.as_deref(),
            Some("(subject:a OR) (subject:b)")
        );
        let beside =
            FilterCondition::And(vec![FilterCondition::Body("x".into()), raw("subject:a OR")]);
        let criteria = criteria_from_condition(&beside, op).unwrap();
        assert_eq!(criteria.query.as_deref(), Some("x (subject:a OR)"));
    }

    #[test]
    fn whole_field_raw_queries_recreate_as_read() {
        let op = AccountOperation::FilterCreate;
        // What this crate writes for a subject holding a backslash, as Gmail
        // returns it: the delimiter screen refuses it, the whole field is
        // still sent back unchanged.
        let written = criteria_from_condition(
            &FilterCondition::Or(vec![
                FilterCondition::Subject("a\\b".into()),
                FilterCondition::Subject("c".into()),
            ]),
            op,
        )
        .unwrap()
        .query
        .unwrap();
        assert_eq!(written, "((subject:\"a\\\\b\") OR (subject:c))");
        let read = condition_from_criteria(GmailFilterCriteria {
            subject: Some("s".into()),
            query: Some(written.clone()),
            negated_query: Some(" a) b\r\nc ".into()),
            ..GmailFilterCriteria::default()
        });
        let recreated = criteria_from_condition(&read, op).unwrap();
        assert_eq!(recreated.query.as_deref(), Some(written.as_str()));
        assert_eq!(recreated.negated_query.as_deref(), Some(" a) b\r\nc "));
        let spaced = "  subject:a\nsubject:b  ";
        let read = condition_from_criteria(GmailFilterCriteria {
            query: Some(spaced.into()),
            ..GmailFilterCriteria::default()
        });
        assert_eq!(
            criteria_from_condition(&read, op).unwrap().query.as_deref(),
            Some(spaced)
        );
        assert_eq!(recreated.subject.as_deref(), Some("s"));
    }

    #[test]
    fn a_blank_criterion_is_refused_before_it_reaches_a_native_field() {
        let op = AccountOperation::FilterCreate;
        // Each blank would fill its native slot (a sender restriction of
        // nothing) while the real criterion beside it went out as normal.
        for blank in [
            FilterCondition::From(" ".into()),
            FilterCondition::Recipient(String::new()),
            FilterCondition::Subject("\r\n".into()),
        ] {
            let rule =
                FilterCondition::And(vec![FilterCondition::SizeGreaterThan(5), blank.clone()]);
            assert!(
                criteria_from_condition(&rule, op).is_err(),
                "{blank:?} must be refused"
            );
        }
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
    fn filter_moves_use_canonical_placement() {
        for (action, add, remove) in [
            (
                FilterAction::MoveTo(ContainerId("archive".into())),
                vec![],
                vec!["INBOX", "SPAM", "TRASH"],
            ),
            (
                FilterAction::MoveTo(ContainerId("INBOX".into())),
                vec!["INBOX"],
                vec!["SPAM", "TRASH"],
            ),
            (
                FilterAction::MoveTo(ContainerId("Label_42".into())),
                vec!["Label_42"],
                vec!["INBOX", "SPAM", "TRASH"],
            ),
            (FilterAction::Delete, vec!["TRASH"], vec!["INBOX", "SPAM"]),
        ] {
            let patch =
                action_from_filter_actions(&[action], AccountOperation::FilterCreate).unwrap();
            assert_eq!(patch.add_label_ids, add);
            assert_eq!(patch.remove_label_ids, remove);
        }
    }

    #[test]
    fn list_mapping_preserves_native_query_as_provider_expression() {
        let rule = rule_from_gmail(GmailFilter {
            id: Some("f1".to_string()),
            criteria: GmailFilterCriteria {
                query: Some("larger:5M".to_string()),
                ..GmailFilterCriteria::default()
            },
            action: GmailFilterAction {
                add_label_ids: vec!["Label_1".to_string()],
                ..GmailFilterAction::default()
            },
        })
        .expect("gmail filter maps");

        assert_eq!(rule.id.0, "f1");
        assert!(matches!(
            rule.condition,
            FilterCondition::ProviderExpression {
                provider: Provider::Gmail,
                ..
            }
        ));
        assert!(matches!(
            rule.actions.as_slice(),
            [FilterAction::AddLabel(ContainerId(id))] if id == "Label_1"
        ));
    }

    #[test]
    fn create_mapping_rejects_unstored_name() {
        let rule = FilterRuleCreate {
            name: Some("named".to_string()),
            is_enabled: true,
            condition: FilterCondition::From("ada@example.com".to_string()),
            actions: vec![FilterAction::MarkRead],
            stop_processing: false,
        };
        assert!(gmail_filter_from_rule(rule, AccountOperation::FilterCreate).is_err());
    }

    #[test]
    fn create_mapping_builds_gmail_criteria_and_labels() {
        let rule = FilterRuleCreate {
            name: None,
            is_enabled: true,
            condition: FilterCondition::And(vec![
                FilterCondition::From("ada@example.com".to_string()),
                FilterCondition::ProviderExpression {
                    provider: Provider::Gmail,
                    expression: "larger:5M".to_string(),
                },
            ]),
            actions: vec![
                FilterAction::MarkRead,
                FilterAction::AddLabel(ContainerId("Label_1".to_string())),
            ],
            stop_processing: false,
        };
        let gmail = gmail_filter_from_rule(rule, AccountOperation::FilterCreate)
            .expect("rule maps to gmail");
        assert_eq!(gmail.criteria.from.as_deref(), Some("ada@example.com"));
        assert_eq!(gmail.criteria.query.as_deref(), Some("larger:5M"));
        assert_eq!(
            gmail.action.remove_label_ids,
            vec![LABEL_UNREAD.to_string()]
        );
        assert_eq!(gmail.action.add_label_ids, vec!["Label_1".to_string()]);
    }
}
