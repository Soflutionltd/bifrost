//! Gmail search operations.

use super::super::error;
use super::super::query::filter_query;
use super::{account_error_for, non_negative_i64};
use crate::client::GmailClient;
use bifrost_types::{
    AccountError, AccountFuture, ObjectId, Page, SearchFilter, SearchRequest, ThreadId,
};
use std::sync::Arc;

const MAX_GMAIL_PAGE_SIZE: u32 = 500;

pub(crate) fn search(
    client: Arc<GmailClient>,
    request: SearchRequest,
) -> AccountFuture<Result<Page<ThreadId>, AccountError>> {
    Box::pin(async move {
        let query = gmail_query(&request, bifrost_types::AccountOperation::Search)?;
        let binding = query.as_deref().unwrap_or_default();
        let page_token = page_token(&request, bifrost_types::AccountOperation::Search, binding)?;
        let max = request
            .limit
            .unwrap_or(MAX_GMAIL_PAGE_SIZE)
            .min(MAX_GMAIL_PAGE_SIZE);
        // Gmail treats maxResults=0 as "use the default page size", so a
        // zero limit must short-circuit locally to mean "return nothing".
        if max == 0 {
            return Ok(Page {
                truncated: false,
                items: Vec::new(),
                next_cursor: None,
                estimated_total: None,
                failed_ids: Vec::new(),
                skipped_scopes: Vec::new(),
            });
        }
        let (threads, next) = client
            .list_threads(query.as_deref(), Some(max), page_token.as_deref())
            .await
            .map_err(|e| account_error_for(e, error::GmailErrorContext::search()))?;
        Ok(Page {
            truncated: false,
            items: threads
                .into_iter()
                .map(|thread| ThreadId(thread.id))
                .collect(),
            next_cursor: next.map(|token| {
                super::super::page_cursor::encode_search(
                    bifrost_types::AccountOperation::Search,
                    binding,
                    &token,
                )
            }),
            estimated_total: None,
            failed_ids: Vec::new(),
            skipped_scopes: Vec::new(),
        })
    })
}

pub(crate) fn search_messages(
    client: Arc<GmailClient>,
    request: SearchRequest,
) -> AccountFuture<Result<Page<ObjectId>, AccountError>> {
    Box::pin(async move {
        let query = gmail_query(&request, bifrost_types::AccountOperation::SearchMessages)?;
        let binding = query.as_deref().unwrap_or_default();
        let page_token = page_token(
            &request,
            bifrost_types::AccountOperation::SearchMessages,
            binding,
        )?;
        let max = request
            .limit
            .unwrap_or(MAX_GMAIL_PAGE_SIZE)
            .min(MAX_GMAIL_PAGE_SIZE);
        // Gmail treats maxResults=0 as "use the default page size", so a
        // zero limit must short-circuit locally to mean "return nothing".
        if max == 0 {
            return Ok(Page {
                truncated: false,
                items: Vec::new(),
                next_cursor: None,
                estimated_total: None,
                failed_ids: Vec::new(),
                skipped_scopes: Vec::new(),
            });
        }
        let response = client
            .list_messages(query.as_deref(), Some(max), page_token.as_deref())
            .await
            .map_err(|e| account_error_for(e, error::GmailErrorContext::search_messages()))?;
        Ok(Page {
            truncated: false,
            items: response
                .messages
                .into_iter()
                .map(|message| ObjectId(message.id))
                .collect(),
            next_cursor: response.next_page_token.map(|token| {
                super::super::page_cursor::encode_search(
                    bifrost_types::AccountOperation::SearchMessages,
                    binding,
                    &token,
                )
            }),
            estimated_total: response.result_size_estimate.and_then(non_negative_i64),
            failed_ids: Vec::new(),
            skipped_scopes: Vec::new(),
        })
    })
}

fn gmail_query(
    request: &SearchRequest,
    operation: bifrost_types::AccountOperation,
) -> Result<Option<String>, AccountError> {
    let provider = request
        .provider_query
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty());
    match (&request.filter, provider) {
        // Conjoined, the raw query is a `ProviderQuery` leaf: checked and
        // grouped so it cannot close or join a term of the structured part.
        (Some(filter), Some(raw)) => filter_query(
            &SearchFilter::And(vec![
                filter.clone(),
                SearchFilter::ProviderQuery(raw.to_string()),
            ]),
            operation,
        )
        .map(Some),
        (Some(filter), None) => filter_query(filter, operation).map(Some),
        // Alone it is the whole query and goes to Gmail as typed: refusing a
        // stray quote in a user's own search would be hostile.
        (None, Some(raw)) => Ok(Some(raw.to_string())),
        (None, None) => Ok(None),
    }
}

/// The resumed provider token, refused unless the cursor was minted for this
/// surface and exactly this `q` (`binding`, the query this request sends).
fn page_token(
    request: &SearchRequest,
    operation: bifrost_types::AccountOperation,
    binding: &str,
) -> Result<Option<String>, AccountError> {
    super::super::page_cursor::decode_search(request.page_cursor.as_ref(), operation, binding)
}

#[cfg(test)]
mod tests {
    use super::super::super::query::container_query;
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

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
    fn search_query_combines_structured_and_provider_terms() {
        let mut request = SearchRequest::default();
        request.filter = Some(SearchFilter::From("ada@example.com".to_string()));
        request.provider_query = Some("larger:5M".to_string());
        let query = gmail_query(&request, bifrost_types::AccountOperation::Search)
            .expect("query")
            .expect("some query");
        assert_eq!(query, "from:ada@example.com (larger:5M)");

        request.provider_query = Some("a) OR (b".to_string());
        assert!(gmail_query(&request, bifrost_types::AccountOperation::Search).is_err());

        request.filter = None;
        assert_eq!(
            gmail_query(&request, bifrost_types::AccountOperation::Search)
                .unwrap()
                .as_deref(),
            Some("a) OR (b")
        );
        request.provider_query = Some("  ".to_string());
        assert_eq!(
            gmail_query(&request, bifrost_types::AccountOperation::Search).unwrap(),
            None
        );
    }

    #[test]
    fn date_query_uses_gmail_epoch_seconds() {
        let time = UNIX_EPOCH + Duration::from_secs(86_400);
        assert_eq!(
            super::super::super::query::gmail_date(
                time,
                super::super::super::query::BoundSide::After,
                bifrost_types::AccountOperation::Search,
            )
            .unwrap(),
            "86400",
        );
    }
}
