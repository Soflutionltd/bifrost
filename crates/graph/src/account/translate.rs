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
