//! Graph `translateExchangeIds`: the wire shape and one owner-scoped call.
//!
//! Push converts primary-mailbox folder ids to EWS ids for its Subscribe.
//! Mixed public-folder moves convert message and folder ids in the primary
//! or a shared mailbox, through the configured client for that mailbox.
use serde::{Deserialize, Serialize};

use crate::client::{GraphClient, Resource};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TranslateExchangeIdsRequest {
    pub(crate) input_ids: Vec<String>,
    pub(crate) source_id_type: &'static str,
    pub(crate) target_id_type: &'static str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TranslateExchangeIdsResponse {
    pub(crate) value: Vec<TranslatedExchangeId>,
}

/// One `convertIdResult`.
///
/// Graph answers PER input id inside an otherwise successful 200: a converted
/// id carries `targetId`, an id it could not convert carries `errorDetails`
/// and no target. Requiring `targetId` made a single refused id fail
/// deserialization of the whole response, so one stale folder surfaced as a
/// terminal `Protocol(ParseFailed)` naming nothing instead of a
/// scope-correlated refusal naming the folder and Graph's own code.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TranslatedExchangeId {
    pub(crate) source_id: String,
    pub(crate) target_id: Option<String>,
    pub(crate) error_details: Option<ConvertIdError>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConvertIdError {
    pub(crate) code: Option<String>,
    pub(crate) message: Option<String>,
}

/// What one `convertIdResult` says about its id, before duplicates are
/// reconciled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum IdVerdict {
    Converted(String),
    /// `errorDetails` with a non-blank code or message, and no target.
    Refused {
        code: Option<String>,
        message: Option<String>,
    },
    /// Anything else: no target and no usable error, an unusable target, or
    /// a target AND an error object (which one did Graph mean?).
    Malformed,
}

/// A converted id must be something EWS can carry as an opaque `Id`
/// attribute: non-empty, with no whitespace or control character anywhere.
/// It is never trimmed or rewritten.
pub(super) fn usable_ews_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn non_blank(text: Option<&String>) -> Option<String> {
    text.filter(|text| !text.trim().is_empty()).cloned()
}

pub(super) fn id_verdict(answer: &TranslatedExchangeId) -> IdVerdict {
    // A blank `targetId` is read as absent: serializers emit an empty
    // string as readily as a null, and Microsoft's contract leaves the
    // target out of a failed conversion.
    let target = answer
        .target_id
        .as_ref()
        .filter(|target| !target.trim().is_empty());
    match (target, &answer.error_details) {
        (Some(target), None) if usable_ews_id(target) => IdVerdict::Converted(target.clone()),
        (None, Some(details)) => {
            let code = non_blank(details.code.as_ref());
            let message = non_blank(details.message.as_ref());
            if code.is_none() && message.is_none() {
                IdVerdict::Malformed
            } else {
                IdVerdict::Refused { code, message }
            }
        }
        _ => IdVerdict::Malformed,
    }
}

/// Graph caps `translateExchangeIds`' `inputIds` collection at 1,000 strings
/// and rejects the whole request above it.
pub(crate) const TRANSLATE_EXCHANGE_IDS_MAX_INPUTS: usize = 1_000;

/// One translation in `client`'s own mailbox (`/me` or `/users/{key}`).
/// A read-only conversion, so it is replayable whatever operation it serves.
pub(crate) async fn translate(
    client: &GraphClient,
    input_ids: Vec<String>,
    source_id_type: &'static str,
    target_id_type: &'static str,
) -> Result<TranslateExchangeIdsResponse, crate::error::GraphError> {
    let path = format!("{}/translateExchangeIds", client.api_path_prefix());
    client
        .post(
            Resource::Outlook,
            &path,
            &TranslateExchangeIdsRequest {
                input_ids,
                source_id_type,
                target_id_type,
            },
            bifrost_net::ReplayPolicy::Idempotent,
        )
        .await
}
