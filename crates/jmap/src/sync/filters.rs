use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, FilterDiagnostic, FilterDiagnosticSeverity,
    FilterScript, FilterValidation, ScriptLanguage, ServerFilter, ServerFilterCreate,
    ServerFilterId, ServerFilterPatch,
};
use futures::StreamExt;

use crate::blob::BlobRef;
use crate::core::SetCreate;
use crate::core::id::BlobId;
use crate::core::set::SetError;
use crate::sieve::validate::SieveScriptValidateRequest;
use crate::sieve::{
    Property as SieveProperty, SieveScriptGet, SieveScriptId, SieveScriptQuery, SieveScriptSet,
};

type SieveAccount = crate::account::Account<crate::core::capability::Sieve>;

const SIEVE_MIME: &str = "application/sieve";
const SIEVE_DOWNLOAD_NAME: &str = "filter.sieve";

#[inline]
fn to_acct_err(op: AccountOperation) -> impl Fn(crate::Error) -> AccountError {
    move |err| super::error::into_account_error(err, super::error::JmapErrorContext::new(op))
}

fn unsupported(op: AccountOperation, detail: &'static str) -> AccountError {
    super::error::unsupported_error(
        op,
        None,
        bifrost_types::UnsupportedReason::RequestShape,
        detail,
    )
}

fn require_sieve(
    account: Option<SieveAccount>,
    op: AccountOperation,
) -> Result<SieveAccount, AccountError> {
    account.ok_or_else(|| {
        super::error::unsupported_error(
            op,
            None,
            bifrost_types::UnsupportedReason::CapabilityUnavailable,
            "JMAP Sieve capability not available",
        )
    })
}

// Production requests, including the per-filter script-body downloads, are
// metered and bandwidth-limited by AccountNet independently of ByteTally.
// This passthrough returns values directly rather than emitting scope-stream
// batches, so it carries no Batch.bytes_in attribution - no passthrough door
// on any provider does. Revisit if a consumer needs per-call byte attribution
// for passthrough operations, or a production transport bypasses AccountNet
// without equivalent accounting and bandwidth admission.
pub(crate) fn list(
    sieve: Option<SieveAccount>,
) -> AccountFuture<Result<Vec<ServerFilter>, AccountError>> {
    Box::pin(async move {
        let account = require_sieve(sieve, AccountOperation::FiltersList)?;
        let ids = account
            .call(SieveScriptQuery::new())
            .await
            .map_err(to_acct_err(AccountOperation::FiltersList))?
            .into_ids();
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        // The query's id list is unbounded - it is whatever the account
        // holds - so hydrating it in ONE `SieveScript/get` puts a call on
        // the wire that a server may refuse wholesale with
        // `requestTooLarge` (RFC 8620 s5.1). Batch at the advertised
        // `maxObjectsInGet`.
        let batch = super::capabilities::max_objects_in_get(&account.client().session());
        let mut listed = Vec::new();
        for chunk in ids.chunks(batch) {
            let response = account
                .call(SieveScriptGet::new().ids(chunk.to_vec()).properties([
                    SieveProperty::Id,
                    SieveProperty::Name,
                    SieveProperty::BlobId,
                    SieveProperty::IsActive,
                ]))
                .await
                .map_err(to_acct_err(AccountOperation::FiltersList))?;
            for id in chunk {
                let script = super::error::query_answer(
                    response.answer(id, |script| script.id() == Some(id)),
                    id.as_str(),
                    response.answer_context,
                    super::error::JmapErrorContext::new(AccountOperation::FiltersList),
                )?;
                listed.push(script.clone());
            }
        }

        // One `SieveScript/get` describes every script, but each body
        // lives behind its own blob download. Serially that is N further
        // round trips, all of them independent. They run concurrently,
        // bounded by the SAME `maxConcurrentRequests` clamp the open-time
        // foreign probes use (`factory::api_request_concurrency`), so the
        // crate has one answer to how wide it may fan out rather than a
        // second bound that could drift from the session.
        //
        // `buffered` (not `buffer_unordered`) keeps completion order equal
        // to submission order, which is what preserves the error
        // accounting unchanged: the first failing download in SCRIPT order
        // is still the error the whole call returns, exactly as the serial
        // loop's `?` produced.
        let scripts = listed
            .into_iter()
            .map(|mut script| {
                (
                    script.take_id().into_string(),
                    script.name().map(str::to_owned),
                    script.is_active(),
                    script.blob_id().cloned(),
                )
            })
            .collect::<Vec<_>>();
        let concurrency = super::factory::api_request_concurrency(&account.client().session());
        let blob_ids = scripts
            .iter()
            .map(|(_, _, _, blob_id)| blob_id.clone())
            .collect::<Vec<_>>();
        let account_ref = &account;
        let bodies: Vec<Result<String, AccountError>> =
            futures::stream::iter(blob_ids.into_iter().map(move |blob_id| async move {
                match blob_id {
                    Some(blob_id) => {
                        download_script_body(account_ref, &blob_id, AccountOperation::FiltersList)
                            .await
                    }
                    None => Ok(String::new()),
                }
            }))
            .buffered(concurrency)
            .collect()
            .await;

        let mut filters = Vec::new();
        for ((id, name, is_active, _), body) in scripts.into_iter().zip(bodies) {
            filters.push(ServerFilter::Script(FilterScript {
                // Qualified like every JMAP id: a script id is only unique
                // in its account, and the Sieve primary can change between
                // opens.
                id: ServerFilterId(super::foreign::encode_object(account_ref.id_str(), &id)),
                name,
                language: ScriptLanguage::Sieve,
                body: body?,
                is_active,
            }));
        }
        Ok(filters)
    })
}

pub(crate) fn create(
    sieve: Option<SieveAccount>,
    filter: ServerFilterCreate,
) -> AccountFuture<Result<bifrost_types::Created<ServerFilterId>, AccountError>> {
    Box::pin(async move {
        let account = require_sieve(sieve, AccountOperation::FilterCreate)?;
        let ServerFilterCreate::Script(script) = filter else {
            return Err(unsupported(
                AccountOperation::FilterCreate,
                "JMAP Sieve only supports literal script filters",
            ));
        };
        if !matches!(script.language, ScriptLanguage::Sieve) {
            return Err(unsupported(
                AccountOperation::FilterCreate,
                "JMAP Sieve only supports Sieve scripts",
            ));
        }

        let blob_id = upload_script_body(&account, script.body, AccountOperation::FilterCreate)
            .await?
            .into_string();
        let mut create = crate::sieve::SieveScriptCreate::new(None);
        create.blob_id(BlobId::new(blob_id));
        if let Some(name) = script.name {
            create.name(name);
        }

        let mut set = SieveScriptSet::new();
        let create_id = set.create_item(create);
        if script.is_active {
            set = set.on_success_activate_script(create_id.clone());
        }

        let mut response = account
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::FilterCreate))?;
        let created = response
            .created(&create_id)
            .map_err(super::error::answer_error(AccountOperation::FilterCreate))?;
        let outcome = super::error::created_or_unidentified(
            created.id().map(crate::sieve::SieveScriptId::as_str),
            AccountOperation::FilterCreate,
            "SieveScript/set",
        )
        .map(|id| ServerFilterId(super::foreign::encode_object(account.id_str(), &id)));
        // Activation evidence is judged independently of identity, so an
        // id-less create still reports an unconfirmed activation. draft-14
        // requires a script activated by `onSuccessActivateScript` to appear
        // in `created` with an explicit `isActive: true`, and lets the server
        // ignore an invalid activation reference, so anything else is a save
        // whose activation did not happen or was never confirmed. Read the raw
        // wire value: the `is_active()` accessor folds omission into `false`.
        // An Outlook user who saved a rule as enabled expects "saved" (the
        // rule exists, and re-creating it would duplicate it) plus a visible
        // note that it may not be running.
        let activation = script
            .is_active
            .then(|| created.reported_active())
            .and_then(|reported| match reported {
                Some(true) => None,
                Some(false) => Some("the server saved the filter but left it inactive"),
                None => Some("the server saved the filter but did not confirm activating it"),
            });
        Ok(match activation {
            None => outcome,
            Some(detail) => outcome.with_warning(
                bifrost_types::Warning::user_safe(
                    bifrost_types::WarningKind::FilterActivationIncomplete,
                    "The filter was saved, but it may not be active.",
                )
                .with_next_action(bifrost_types::DiagnosticText::user_safe(
                    "Refresh the filter list and enable the filter there; do not create it again.",
                ))
                .with_protocol_detail(bifrost_types::DiagnosticText::support_only(detail)),
            ),
        })
    })
}

/// The native script id of a filter this Sieve account listed. A filter id
/// naming another account, or none (minted before ids were qualified), is
/// refused as not found before any request: replacing, deactivating or
/// deleting a same-id script of another account would edit somebody
/// else's rule.
fn script_native(
    account: &SieveAccount,
    filter: &ServerFilterId,
    operation: AccountOperation,
) -> Result<String, AccountError> {
    super::foreign::JmapRef::parse(&filter.0)
        .native_in(account.id_str())
        .map(str::to_owned)
        .ok_or_else(|| {
            super::error::no_route(
                operation,
                bifrost_types::ResourceKind::Filter,
                &filter.0,
                bifrost_types::ErrorScope::Filter { id: filter.clone() },
            )
        })
}

pub(crate) fn update(
    sieve: Option<SieveAccount>,
    filter: ServerFilterId,
    patch: ServerFilterPatch,
) -> AccountFuture<Result<bifrost_types::Updated, AccountError>> {
    Box::pin(async move {
        let account = require_sieve(sieve, AccountOperation::FilterUpdate)?;
        let ServerFilterPatch::Script(patch) = patch else {
            return Err(unsupported(
                AccountOperation::FilterUpdate,
                "JMAP Sieve only supports literal script filters",
            ));
        };

        let id = SieveScriptId::new(script_native(
            &account,
            &filter,
            AccountOperation::FilterUpdate,
        )?);
        let mut set = SieveScriptSet::new();
        let mut script_patch = crate::sieve::SieveScriptPatch::default();
        let mut has_patch = false;

        // Deactivation is account-wide on the wire. Read this script first,
        // and guard the write so a concurrent activation cannot redirect it
        // to another script between the read and the set.
        // Keep a stateMismatch visible even if an unrelated script caused it.
        // An Outlook user expects concurrent rule edits to be preserved: this
        // call can also replace the target's name/body, so a fresh read and
        // automatic retry would silently authorize those edits against a newer
        // ruleset. The caller can refresh and explicitly retry the whole patch.
        // Do not retry only the deactivation leg and split this atomic set.
        // An activation-only set silently ignores a missing id. An Outlook
        // user enabling a vanished rule expects it to be reported as missing.
        // The observed state guards the activation against concurrent deletion.
        let activate_only =
            patch.is_active == Some(true) && patch.name.is_none() && patch.body.is_none();
        let deactivate = if patch.is_active == Some(false) || activate_only {
            let response = account
                .call(
                    SieveScriptGet::new()
                        .ids([id.clone()])
                        .properties([SieveProperty::Id, SieveProperty::IsActive]),
                )
                .await
                .map_err(to_acct_err(AccountOperation::FilterUpdate))?;
            let context = super::error::JmapErrorContext::new(AccountOperation::FilterUpdate);
            let target = match response.answer(&id, |script| script.id() == Some(&id)) {
                crate::core::answer::IdAnswer::NotFound(_) => {
                    return Err(super::error::get_filter_not_found(id.as_str(), context));
                }
                answer => answer
                    .into_result(id.as_str(), response.answer_context)
                    .map_err(|error| super::error::into_account_error(error, context))?,
            };
            if activate_only && target.reported_active() == Some(true) {
                return Ok(bifrost_types::Updated::new());
            }
            if activate_only || target.is_active() {
                set = set.if_in_state(response.state());
            }
            patch.is_active == Some(false) && target.is_active()
        } else {
            false
        };

        if let Some(name) = patch.name {
            // A clear (Some(None)) collapses to an empty name: Sieve
            // script names are not nullable, so the empty string is the
            // closest representation of "unset".
            script_patch.name(name.unwrap_or_default());
            has_patch = true;
        }
        if let Some(body) = patch.body {
            let blob_id = upload_script_body(&account, body, AccountOperation::FilterUpdate)
                .await?
                .into_string();
            script_patch.blob_id(BlobId::new(blob_id));
            has_patch = true;
        }

        if has_patch {
            set.update_item(id.clone(), script_patch);
        }
        if let Some(is_active) = patch.is_active {
            if is_active {
                set = set.on_success_activate_script_id(id.clone());
            } else if deactivate {
                set = set.on_success_deactivate_script(true);
            }
        }
        if !has_patch && patch.is_active != Some(true) && !deactivate {
            return Ok(bifrost_types::Updated::new());
        }

        let mut response = account
            .call(set)
            .await
            .map_err(to_acct_err(AccountOperation::FilterUpdate))?;
        if has_patch {
            response
                .updated(&id)
                .map_err(super::error::answer_error(AccountOperation::FilterUpdate))?;
        } else {
            // Activation-only sends no update map. A notUpdated entry cannot
            // be a refusal of a submitted update; retain every unexpected id
            // in the contract diagnostic instead of choosing a hash winner.
            let mut unexpected = response
                .update_errors()
                .map(|(id, error)| format!("{id}: {error}"))
                .collect::<Vec<_>>();
            if !unexpected.is_empty() {
                unexpected.sort();
                return Err(super::error::contract_violation(
                    AccountOperation::FilterUpdate,
                    None,
                    format!(
                        "activation-only SieveScript/set returned notUpdated: {}",
                        unexpected.join(", ")
                    ),
                ));
            }
        }
        if activate_only {
            let updated = response
                .updated(&id)
                .map_err(super::error::answer_error(AccountOperation::FilterUpdate))?;
            if updated.and_then(|script| script.reported_active()) != Some(true) {
                return Err(super::error::contract_violation(
                    AccountOperation::FilterUpdate,
                    None,
                    "SieveScript/set did not confirm activating the target script",
                ));
            }
        }
        // One atomic SieveScript/set carries no advisory channel.
        Ok(bifrost_types::Updated::new())
    })
}

pub(crate) fn delete(
    sieve: Option<SieveAccount>,
    filter: ServerFilterId,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let account = require_sieve(sieve, AccountOperation::FilterDelete)?;
        let id = SieveScriptId::new(script_native(
            &account,
            &filter,
            AccountOperation::FilterDelete,
        )?);
        let mut response = account
            .call(SieveScriptSet::new().destroy([id.clone()]))
            .await
            .map_err(to_acct_err(AccountOperation::FilterDelete))?;
        response
            .destroyed(&id)
            .map_err(super::error::answer_error(AccountOperation::FilterDelete))
    })
}

pub(crate) fn validate(
    sieve: Option<SieveAccount>,
    filter: ServerFilterCreate,
) -> AccountFuture<Result<FilterValidation, AccountError>> {
    Box::pin(async move {
        let account = require_sieve(sieve, AccountOperation::FilterValidate)?;
        let ServerFilterCreate::Script(script) = filter else {
            return Err(unsupported(
                AccountOperation::FilterValidate,
                "JMAP Sieve only validates literal script filters",
            ));
        };
        if !matches!(script.language, ScriptLanguage::Sieve) {
            return Err(unsupported(
                AccountOperation::FilterValidate,
                "JMAP Sieve only validates Sieve scripts",
            ));
        }

        // SieveScript/validate takes a blob, so the body is uploaded
        // first. The blob is never referenced by a stored script, so the
        // server garbage-collects it.
        let blob_id = upload_script_body(&account, script.body, AccountOperation::FilterValidate)
            .await?
            .into_string();
        let response = account
            .call(SieveScriptValidateRequest::new(BlobId::new(blob_id)))
            .await
            .map_err(to_acct_err(AccountOperation::FilterValidate))?;
        Ok(validation_from_error(response.into_error()))
    })
}

fn validation_from_error(error: Option<SetError<String>>) -> FilterValidation {
    match error {
        None => FilterValidation::default(),
        Some(error) => FilterValidation {
            diagnostics: vec![FilterDiagnostic {
                severity: FilterDiagnosticSeverity::Error,
                message: error.to_string(),
                line: None,
                column: None,
            }],
        },
    }
}

async fn upload_script_body(
    account: &SieveAccount,
    body: String,
    op: AccountOperation,
) -> Result<BlobId, AccountError> {
    let blob = account
        .upload(body.into_bytes(), Some(SIEVE_MIME))
        .await
        .map_err(to_acct_err(op))?;
    Ok(blob.blob_id)
}

async fn download_script_body(
    account: &SieveAccount,
    blob_id: &BlobId,
    op: AccountOperation,
) -> Result<String, AccountError> {
    let blob = BlobRef::new(account.id().clone(), blob_id.clone())
        .with_name(SIEVE_DOWNLOAD_NAME)
        .with_content_type(SIEVE_MIME);
    let bytes = account
        .client()
        .download(&blob)
        .await
        .map_err(to_acct_err(op))?;
    String::from_utf8(bytes.to_vec()).map_err(|err| {
        to_acct_err(op)(crate::Error::NotParsable(format!(
            "Sieve script body is not UTF-8: {err}"
        )))
    })
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bifrost_types::{AccountErrorKind, ProtocolErrorKind};

    use super::*;

    /// A JMAP boundary that answers a scripted API sequence and serves
    /// blob downloads keyed by the blob id in the URL, while recording
    /// the high-water mark of downloads in flight at once.
    #[derive(Default)]
    struct DownloadMeter {
        in_flight: AtomicUsize,
        peak: AtomicUsize,
    }

    type Recorder = std::sync::Arc<StdMutex<Vec<serde_json::Value>>>;

    /// The server: a scripted API sequence (each request recorded) and
    /// blob downloads keyed by the blob id in the URL.
    fn blob_server(
        api: impl IntoIterator<Item = String>,
        meter: std::sync::Arc<DownloadMeter>,
        requests: Recorder,
    ) -> std::sync::Arc<bifrost_net::test_support::ScriptedDispatch> {
        let api = std::sync::Arc::new(StdMutex::new(api.into_iter().collect::<VecDeque<_>>()));
        crate::test_wire::async_server(move |request| {
            let api = std::sync::Arc::clone(&api);
            let meter = std::sync::Arc::clone(&meter);
            let requests = std::sync::Arc::clone(&requests);
            async move {
                if crate::test_wire::is_api(&request) {
                    requests
                        .lock()
                        .expect("recorded requests")
                        .push(crate::test_wire::body_json(&request));
                    return match api.lock().expect("script").pop_front() {
                        Some(reply) => crate::test_wire::ok(reply),
                        None => crate::test_wire::refused("api script exhausted"),
                    };
                }
                if request.method == reqwest::Method::POST {
                    let content_type = request
                        .headers
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or("application/octet-stream")
                        .to_owned();
                    return crate::test_wire::ok_json(&serde_json::json!({
                        "accountId": "primary",
                        "blobId": "b-uploaded",
                        "type": content_type,
                        "size": crate::test_wire::body_bytes(&request).len()
                    }));
                }
                let url = request.url.to_string();
                // Answered without ever yielding, so its failure ARRIVES
                // before any download that parks below. Ordering that is
                // arrival-driven rather than submission-driven reports this
                // one; the ordering test exists to catch exactly that.
                if url.contains("/b-broken/") {
                    return crate::test_wire::status(404);
                }

                let now = meter.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                meter.peak.fetch_max(now, Ordering::SeqCst);
                // Under `start_paused` the runtime auto-advances, so this is
                // a scheduling point rather than wall-clock time: every
                // download that MAY overlap is parked here at once, and the
                // peak counter above records how many that was.
                tokio::time::sleep(Duration::from_millis(10)).await;
                meter.in_flight.fetch_sub(1, Ordering::SeqCst);

                if url.contains("/b-badutf8/") {
                    return crate::test_wire::ok(&[0xff_u8, 0xfe][..]);
                }
                crate::test_wire::ok(format!("# body for {url}"))
            }
        })
    }

    fn sieve_session() -> crate::core::session::Session {
        sieve_session_with_get_limit(256)
    }

    fn sieve_session_with_get_limit(max_objects_in_get: usize) -> crate::core::session::Session {
        serde_json::from_value(serde_json::json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 1000,
                    "maxConcurrentUpload": 2,
                    "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": 4,
                    "maxCallsInRequest": 8,
                    "maxObjectsInGet": max_objects_in_get,
                    "maxObjectsInSet": 256,
                    "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:sieve": {}
            },
            "accounts": {"primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false, "accountCapabilities": {"urn:ietf:params:jmap:sieve": {}}}},
            "primaryAccounts": {"urn:ietf:params:jmap:sieve": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .expect("test session parses")
    }

    fn query_reply(ids: &[&str]) -> String {
        serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[
                "SieveScript/query",
                {
                    "accountId": "primary",
                    "queryState": "q1",
                    "canCalculateChanges": false,
                    "position": 0,
                    "ids": ids
                },
                "s0"
            ]]
        })
        .to_string()
    }

    fn get_reply(scripts: &[(&str, &str)]) -> String {
        let list: Vec<_> = scripts
            .iter()
            .map(|(id, blob_id)| {
                serde_json::json!({
                    "id": id,
                    "name": id,
                    "blobId": blob_id,
                    "isActive": false
                })
            })
            .collect();
        serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[
                "SieveScript/get",
                {"accountId": "primary", "state": "s1", "list": list, "notFound": []},
                "s0"
            ]]
        })
        .to_string()
    }

    fn sieve_account(
        api: impl IntoIterator<Item = String>,
        meter: &std::sync::Arc<DownloadMeter>,
    ) -> SieveAccount {
        sieve_account_with_session(api, meter, sieve_session(), &Recorder::default())
    }

    fn sieve_account_with_session(
        api: impl IntoIterator<Item = String>,
        meter: &std::sync::Arc<DownloadMeter>,
        session: crate::core::session::Session,
        requests: &Recorder,
    ) -> SieveAccount {
        let client = crate::test_wire::client(
            &blob_server(
                api,
                std::sync::Arc::clone(meter),
                std::sync::Arc::clone(requests),
            ),
            session,
        );
        crate::account::Account::new(client, "primary")
    }

    /// BITES the owner check on filter writes: a filter id naming another
    /// account, or none (minted before ids were qualified), is refused
    /// before any request. Sent on, it could replace, deactivate or delete a
    /// same-id rule of whichever account is the Sieve primary now.
    #[tokio::test]
    async fn a_filter_id_not_minted_by_this_sieve_account_is_refused_before_io() {
        for raw in [
            "B".to_owned(),
            super::super::foreign::encode_object("former", "B"),
        ] {
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let requests = Recorder::default();
            let account = sieve_account_with_session(
                Vec::<String>::new(),
                &meter,
                sieve_session(),
                &requests,
            );
            let update = update(
                Some(account.clone()),
                ServerFilterId(raw.clone()),
                ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                    name: Some(Some("renamed".into())),
                    body: None,
                    is_active: Some(false),
                }),
            )
            .await
            .expect_err("not this account's filter");
            let delete = delete(Some(account), ServerFilterId(raw.clone()))
                .await
                .expect_err("not this account's filter");
            for error in [update, delete] {
                assert_eq!(
                    error.kind(),
                    &bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Filter),
                    "{raw}"
                );
            }
            assert!(requests.lock().expect("requests").is_empty(), "{raw}");
        }
    }

    #[tokio::test]
    async fn deactivation_only_targets_the_observed_active_script() {
        for active in [false, true] {
            for rename in [false, true] {
                let meter = std::sync::Arc::new(DownloadMeter::default());
                let requests = Recorder::default();
                // A is active when B is not; deactivating B must leave A alone.
                let read = serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [["SieveScript/get", {
                        "accountId": "primary", "state": "observed-state",
                        "list": [{"id": "B", "isActive": active}], "notFound": []
                    }, "s0"]]
                })
                .to_string();
                let write = serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [["SieveScript/set", {
                        "accountId": "primary", "oldState": "observed-state",
                        "newState": "next-state", "updated": {"B": null}
                    }, "s0"]]
                })
                .to_string();
                let account =
                    sieve_account_with_session([read, write], &meter, sieve_session(), &requests);
                let _ = update(
                    Some(account),
                    ServerFilterId(super::super::foreign::encode_object("primary", "B")),
                    ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                        name: rename.then(|| Some("renamed".into())),
                        body: None,
                        is_active: Some(false),
                    }),
                )
                .await
                .expect("deactivation succeeds");

                let requests = requests.lock().expect("requests");
                assert_eq!(requests[0]["methodCalls"][0][0], "SieveScript/get");
                assert_eq!(
                    requests[0]["methodCalls"][0][1]["ids"],
                    serde_json::json!(["B"])
                );
                assert_eq!(requests.len(), if active || rename { 2 } else { 1 });
                if active || rename {
                    let args = &requests[1]["methodCalls"][0][1];
                    assert_eq!(
                        args.get("onSuccessDeactivateScript")
                            .and_then(serde_json::Value::as_bool),
                        active.then_some(true)
                    );
                    if active {
                        assert_eq!(args["ifInState"], "observed-state");
                    }
                    if rename {
                        assert_eq!(args["update"]["B"]["name"], "renamed");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn activation_only_reports_a_missing_script_before_sending_a_set() {
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let requests = Recorder::default();
        let read = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [["SieveScript/get", {
                "accountId": "primary", "state": "s1", "list": [], "notFound": ["B"]
            }, "s0"]]
        })
        .to_string();
        let account = sieve_account_with_session([read], &meter, sieve_session(), &requests);
        let error = update(
            Some(account),
            ServerFilterId(super::super::foreign::encode_object("primary", "B")),
            ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                name: None,
                body: None,
                is_active: Some(true),
            }),
        )
        .await
        .expect_err("the script has vanished");
        assert!(matches!(error.kind(), AccountErrorKind::NotFound(_)));
        let requests = requests.lock().expect("requests");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["methodCalls"][0][0], "SieveScript/get");
    }

    #[tokio::test]
    async fn activation_only_requires_confirmation_for_the_observed_script() {
        for confirmed in [true, false] {
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let requests = Recorder::default();
            let read = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [["SieveScript/get", {
                    "accountId": "primary", "state": "s1",
                    "list": [{"id": "B", "isActive": false}], "notFound": []
                }, "s0"]]
            })
            .to_string();
            let write = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [["SieveScript/set", {
                    "accountId": "primary", "oldState": "s1", "newState": "s2",
                    "updated": {"B": {"isActive": confirmed}}
                }, "s0"]]
            })
            .to_string();
            let account =
                sieve_account_with_session([read, write], &meter, sieve_session(), &requests);
            let result = update(
                Some(account),
                ServerFilterId(super::super::foreign::encode_object("primary", "B")),
                ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                    name: None,
                    body: None,
                    is_active: Some(true),
                }),
            )
            .await;
            assert_eq!(result.is_ok(), confirmed, "{result:?}");
            let requests = requests.lock().expect("requests");
            assert_eq!(requests.len(), 2);
            let args = &requests[1]["methodCalls"][0][1];
            assert_eq!(args["ifInState"], "s1");
            assert_eq!(args["onSuccessActivateScript"], "B");
        }
    }

    #[tokio::test]
    async fn an_unresolved_deactivation_target_never_sends_a_set() {
        for not_found in [false, true] {
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let requests = Recorder::default();
            let read = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [["SieveScript/get", {
                    "accountId": "primary", "state": "s1", "list": [],
                    "notFound": if not_found { vec!["B"] } else { vec![] }
                }, "s0"]]
            })
            .to_string();
            let account = sieve_account_with_session([read], &meter, sieve_session(), &requests);
            let err = update(
                Some(account),
                ServerFilterId(super::super::foreign::encode_object("primary", "B")),
                ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                    name: None,
                    body: None,
                    is_active: Some(false),
                }),
            )
            .await
            .expect_err("target must be resolved before deactivation");
            if not_found {
                assert!(matches!(err.kind(), AccountErrorKind::NotFound(_)));
            } else {
                assert_eq!(
                    err.kind(),
                    &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse)
                );
            }
            assert_eq!(requests.lock().expect("requests").len(), 1);
        }
    }

    #[tokio::test]
    async fn concurrent_activation_refuses_deactivation_with_the_observed_state_guard() {
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let requests = Recorder::default();
        let read = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [["SieveScript/get", {
                "accountId": "primary", "state": "before-activation",
                "list": [{"id": "B", "isActive": true}], "notFound": []
            }, "s0"]]
        })
        .to_string();
        let conflict = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [["error", {"type": "stateMismatch"}, "s0"]]
        })
        .to_string();
        let account =
            sieve_account_with_session([read, conflict], &meter, sieve_session(), &requests);
        let err = update(
            Some(account),
            ServerFilterId(super::super::foreign::encode_object("primary", "B")),
            ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                name: None,
                body: None,
                is_active: Some(false),
            }),
        )
        .await
        .expect_err("concurrent activation must not be overwritten");
        assert_eq!(err.kind(), &AccountErrorKind::ConcurrencyConflict);
        let requests = requests.lock().expect("requests");
        assert_eq!(
            requests[1]["methodCalls"][0][1]["ifInState"],
            "before-activation"
        );
    }

    /// `filters_list` used to cost N+2 serial round trips: one query, one
    /// get, then a blob download per script awaited one at a time. The
    /// downloads are independent, so they run concurrently under the same
    /// `maxConcurrentRequests` clamp the open-time foreign probes use -
    /// here 4, so six scripts must show four downloads in flight at once
    /// and never a fifth.
    #[tokio::test(start_paused = true)]
    async fn script_bodies_download_concurrently_within_the_advertised_limit() {
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let ids: Vec<&str> = vec!["s1", "s2", "s3", "s4", "s5", "s6"];
        let scripts: Vec<(&str, &str)> = ids.iter().map(|id| (*id, "b-ok")).collect();
        let account = sieve_account([query_reply(&ids), get_reply(&scripts)], &meter);

        let filters = list(Some(account)).await.expect("filters list");
        assert_eq!(filters.len(), 6);
        assert_eq!(
            meter.peak.load(Ordering::SeqCst),
            4,
            "the downloads must overlap, bounded by maxConcurrentRequests"
        );
    }

    /// The concurrency must not change WHICH failure the call reports.
    /// The serial loop returned the first failing script in list order;
    /// `buffered` preserves that by yielding in submission order, so a
    /// bad-UTF-8 body at position two still wins over a dead download at
    /// position three even though both fail in the same wave.
    #[tokio::test(start_paused = true)]
    async fn the_first_failing_script_in_order_is_the_reported_error() {
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let ids = vec!["s1", "s2", "s3"];
        let account = sieve_account(
            [
                query_reply(&ids),
                get_reply(&[("s1", "b-ok"), ("s2", "b-badutf8"), ("s3", "b-broken")]),
            ],
            &meter,
        );

        let err = list(Some(account)).await.expect_err("a failing download");
        assert_eq!(
            err.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::ParseFailed),
            "the undecodable body at position two is the reported failure, \
             not the transport failure behind it"
        );
    }

    /// `SieveScript/query` returns however many scripts the account
    /// holds, so hydrating that list in ONE `SieveScript/get` builds a
    /// call a server may refuse outright on its own `maxObjectsInGet`.
    /// Five ids under a limit of two are three gets.
    #[tokio::test(start_paused = true)]
    async fn the_script_hydration_batches_at_max_objects_in_get() {
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let requests = Recorder::default();
        let ids = vec!["s1", "s2", "s3", "s4", "s5"];
        let account = sieve_account_with_session(
            [
                query_reply(&ids),
                get_reply(&[("s1", "b-ok"), ("s2", "b-ok")]),
                get_reply(&[("s3", "b-ok"), ("s4", "b-ok")]),
                get_reply(&[("s5", "b-ok")]),
            ],
            &meter,
            sieve_session_with_get_limit(2),
            &requests,
        );

        let filters = list(Some(account)).await.expect("filters list");
        assert_eq!(filters.len(), 5);

        let gets: Vec<Vec<String>> = requests
            .lock()
            .expect("recorded requests")
            .iter()
            .filter_map(|request| {
                let call = request.get("methodCalls")?.get(0)?;
                (call.get(0)?.as_str()? == "SieveScript/get").then(|| {
                    call.get(1)
                        .and_then(|args| args.get("ids"))
                        .and_then(serde_json::Value::as_array)
                        .expect("a SieveScript/get carries ids")
                        .iter()
                        .map(|id| id.as_str().expect("string id").to_string())
                        .collect()
                })
            })
            .collect();
        assert_eq!(
            gets,
            vec![
                vec!["s1".to_string(), "s2".to_string()],
                vec!["s3".to_string(), "s4".to_string()],
                vec!["s5".to_string()],
            ],
        );
    }

    /// A `SieveScript/set` that answers the submitted id in neither its
    /// success nor its error map does not prove the write failed: update and
    /// delete report a partial response, not a terminal missing field.
    #[tokio::test]
    async fn an_omitted_script_set_answer_is_a_partial_response() {
        let omitted = || {
            serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[
                    "SieveScript/set",
                    {"accountId": "primary", "oldState": "s1", "newState": "s2"},
                    "s0"
                ]]
            })
            .to_string()
        };
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let partial = AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse);

        let updated = update(
            Some(sieve_account([omitted()], &meter)),
            ServerFilterId(super::super::foreign::encode_object("primary", "s1")),
            ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                name: Some(Some("renamed".into())),
                ..Default::default()
            }),
        )
        .await
        .expect_err("an omitted update answer");
        assert_eq!(updated.kind(), &partial, "{updated:?}");

        let deleted = delete(
            Some(sieve_account([omitted()], &meter)),
            ServerFilterId(super::super::foreign::encode_object("primary", "s1")),
        )
        .await
        .expect_err("an omitted destroy answer");
        assert_eq!(deleted.kind(), &partial, "{deleted:?}");

        // The create may have landed too: no answer is not a refusal.
        let created = create(
            Some(sieve_account([omitted()], &meter)),
            ServerFilterCreate::Script(bifrost_types::FilterScriptCreate {
                name: Some("new".into()),
                language: ScriptLanguage::Sieve,
                body: "keep;".into(),
                is_active: false,
            }),
        )
        .await
        .expect_err("an omitted create answer");
        assert_eq!(created.kind(), &partial, "{created:?}");
    }

    /// A create answered in the success map without a usable id is refused,
    /// never handed back as `ServerFilterId("")`.
    #[tokio::test]
    async fn a_created_script_without_a_usable_id_is_an_unidentified_success() {
        for entry in [serde_json::json!({}), serde_json::json!({"id": ""})] {
            let reply = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[
                    "SieveScript/set",
                    {"accountId": "primary", "oldState": "s1", "newState": "s2",
                     "created": {"c0": entry}},
                    "s0"
                ]]
            })
            .to_string();
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let created = create(
                Some(sieve_account([reply], &meter)),
                ServerFilterCreate::Script(bifrost_types::FilterScriptCreate {
                    name: Some("new".into()),
                    language: ScriptLanguage::Sieve,
                    body: "keep;".into(),
                    is_active: false,
                }),
            )
            .await
            .expect("an acknowledged create is a success");
            crate::sync::error::assert_unidentified_create(&created);
        }
    }

    /// A create asked active is plain success only when its `created` entry
    /// reports `isActive: true`. An explicit `false` or an omitted value is a
    /// saved filter with a `FilterActivationIncomplete` warning, judged
    /// independently of identity; a create not asked active never gets one.
    #[tokio::test]
    async fn an_active_create_warns_unless_the_server_confirms_activation() {
        let incomplete = bifrost_types::WarningKind::FilterActivationIncomplete;
        let identity = bifrost_types::WarningKind::CreatedWithoutIdentity;
        for (entry, is_active, expected) in [
            (
                serde_json::json!({"id": "S1", "isActive": true}),
                true,
                vec![],
            ),
            (
                serde_json::json!({"id": "S1", "isActive": false}),
                true,
                vec![incomplete.clone()],
            ),
            (
                serde_json::json!({"id": "S1"}),
                true,
                vec![incomplete.clone()],
            ),
            (
                serde_json::json!({}),
                true,
                vec![identity.clone(), incomplete.clone()],
            ),
            (serde_json::json!({"id": "S1"}), false, vec![]),
        ] {
            let reply = serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[
                    "SieveScript/set",
                    {"accountId": "primary", "oldState": "s1", "newState": "s2",
                     "created": {"c0": entry.clone()}},
                    "s0"
                ]]
            })
            .to_string();
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let created = create(
                Some(sieve_account([reply], &meter)),
                ServerFilterCreate::Script(bifrost_types::FilterScriptCreate {
                    name: Some("new".into()),
                    language: ScriptLanguage::Sieve,
                    body: "keep;".into(),
                    is_active,
                }),
            )
            .await
            .expect("a saved filter is a success");
            let kinds: Vec<_> = created.warnings().iter().map(|w| w.kind.clone()).collect();
            assert_eq!(kinds, expected, "{entry} asked active {is_active}");
        }
    }

    /// A create the server both created and refused is not success: the
    /// contradiction reconciles instead of reporting a filter saved.
    #[tokio::test]
    async fn a_create_answered_both_created_and_refused_reconciles() {
        let reply = serde_json::json!({
            "sessionState": "session-1",
            "methodResponses": [[
                "SieveScript/set",
                {"accountId": "primary", "oldState": "s1", "newState": "s2",
                 "created": {"c0": {"id": "S1"}},
                 "notCreated": {"c0": {"type": "forbidden"}}},
                "s0"
            ]]
        })
        .to_string();
        let meter = std::sync::Arc::new(DownloadMeter::default());
        let error = create(
            Some(sieve_account([reply], &meter)),
            ServerFilterCreate::Script(bifrost_types::FilterScriptCreate {
                name: Some("new".into()),
                language: ScriptLanguage::Sieve,
                body: "keep;".into(),
                is_active: false,
            }),
        )
        .await
        .expect_err("a contradiction is not a saved filter");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse),
            "{error:?}"
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(_)),
            "{error:?}"
        );
    }

    /// A script the `/get` leaves out of `list` used to vanish from the
    /// returned Vec, which reads to the consumer as "that filter does not
    /// exist" - a deletion the response never claimed. `notFound` cannot
    /// carry the distinction either: it decodes as empty when absent. The
    /// answer is reconciled against the submitted ids, and since this
    /// door has no per-item lane the whole call fails, retryably.
    #[tokio::test(start_paused = true)]
    async fn a_script_the_get_never_answers_fails_the_list() {
        for (case, reply) in [
            (
                "silently omitted",
                get_reply(&[("s1", "b-ok")]),
            ),
            (
                "declared notFound",
                serde_json::json!({
                    "sessionState": "session-1",
                    "methodResponses": [[
                        "SieveScript/get",
                        {
                            "accountId": "primary",
                            "state": "s1",
                            "list": [{"id": "s1", "name": "s1", "blobId": "b-ok", "isActive": false}],
                            "notFound": ["s2"]
                        },
                        "s0"
                    ]]
                })
                .to_string(),
            ),
        ] {
            let meter = std::sync::Arc::new(DownloadMeter::default());
            let account = sieve_account([query_reply(&["s1", "s2"]), reply], &meter);

            let err = list(Some(account))
                .await
                .expect_err("an unresolved script must not vanish");
            assert_eq!(
                err.kind(),
                &AccountErrorKind::Protocol(ProtocolErrorKind::PartialResponse),
                "{case}: retryable, not a shorter list and not terminal"
            );
        }
    }

    #[test]
    fn validate_maps_sieve_set_error_to_error_diagnostic() {
        let error = serde_json::from_str::<SetError<String>>(
            r#"{"type":"invalidScript","description":"line 1: bad command"}"#,
        )
        .expect("set error decodes");
        let validation = validation_from_error(Some(error));
        assert!(!validation.is_valid());
        assert_eq!(validation.diagnostics.len(), 1);
        assert_eq!(
            validation.diagnostics[0].severity,
            FilterDiagnosticSeverity::Error
        );
        assert!(
            validation.diagnostics[0]
                .message
                .contains("line 1: bad command")
        );
    }

    #[test]
    fn validate_success_has_no_diagnostics() {
        let validation = validation_from_error(None);
        assert!(validation.is_valid());
        assert!(validation.diagnostics.is_empty());
    }
}
