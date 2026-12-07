//! `scheduled_sends_list`: the pending `EmailSubmission`s of every owner.
//!
//! A readable owner is also swept for held Emails whose send went out
//! (`held_send`); the sweep's own failures never touch the listing.
//!
//! Each owner's queue is read as one pinned walk: `EmailSubmission/query`
//! filtered to `undoStatus: pending`, paged until the server's own `total`
//! (or an empty page) ends it under an unmoved `queryState`, then the rows
//! read back with `EmailSubmission/get` in `maxObjectsInGet` chunks. The
//! status is read again on the rows, because the query and the get are two
//! instants: a submission that went out or was cancelled in between is no
//! longer pending and is not listed.
//!
//! One owner that cannot be read is a skipped scope, not a failed call: an
//! Outlook user whose delegate's outbox is unreachable still expects to see,
//! and stop, the sends queued in their own mailbox. Only a call where no
//! owner could be read at all is an error.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

use super::{SubmissionAccount, to_acct_err};
use crate::email_submission::{
    EmailSubmission, EmailSubmissionGet, EmailSubmissionId, EmailSubmissionQuery, UndoStatus,
    query::Filter,
};
use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, ErrorScope, ObjectId, Page, ScheduledSend,
    ScheduledSendHandle, SkippedScope,
};

const OP: AccountOperation = AccountOperation::ScheduledSendsList;

/// Ids asked for per `EmailSubmission/query` page. The server may clamp it;
/// the walk never reads a short page as the end.
const PAGE: usize = 256;

pub(crate) fn scheduled_sends_list(
    owners: Vec<SubmissionAccount>,
    sweep_positions: Arc<Mutex<HashMap<String, u64>>>,
) -> AccountFuture<Result<Page<ScheduledSend>, AccountError>> {
    Box::pin(async move {
        if owners.is_empty() {
            return Err(crate::sync::error::unsupported_error(
                OP,
                None,
                bifrost_types::UnsupportedReason::SubmissionUnavailable,
                "no account in this JMAP session serves submission",
            ));
        }
        let mut items = Vec::new();
        let mut skipped = Vec::new();
        let mut first_error = None;
        let total = owners.len();
        for owner in owners {
            match owner_pending(&owner).await {
                Ok(mut pending) => {
                    items.append(&mut pending);
                    // The owner's queue was just read, so this is when sends that
                    // declined their Sent copy are seen to have gone out: their
                    // held Emails are removed here, best effort (`held_send`).
                    // The positions live on the account, including for live
                    // owners whose routing slot is rebuilt on each call.
                    let mut positions = sweep_positions.lock().await;
                    let position = positions.entry(owner.id_str().to_owned()).or_default();
                    super::held_send::sweep(&owner, position).await;
                    // Filed Emails under an abandoned reschedule claim walk
                    // their own window (`filed_send`); a NUL cannot occur in
                    // an account id, so the key cannot collide.
                    let position = positions
                        .entry(format!("{}\0filed", owner.id_str()))
                        .or_default();
                    super::filed_send::sweep(&owner, position).await;
                }
                Err(error) => {
                    first_error.get_or_insert_with(|| error.clone());
                    skipped.push(SkippedScope {
                        scope: ErrorScope::Owner {
                            id: bifrost_types::PrincipalId(owner.id_str().to_owned()),
                        },
                        error,
                    });
                }
            }
        }
        if skipped.len() == total {
            return Err(first_error.expect("every owner failed"));
        }
        Ok(Page::single(items, Vec::new(), skipped))
    })
}

/// Every pending submission of one owner, with its owner-qualified handle.
async fn owner_pending(owner: &SubmissionAccount) -> Result<Vec<ScheduledSend>, AccountError> {
    let ids = pending_ids(owner).await?;
    let chunk = owner.limits.max_objects_in_get.get();
    let mut listed = Vec::new();
    for ids in ids.chunks(chunk) {
        let response = owner
            .call(EmailSubmissionGet::new().ids(ids.to_vec()))
            .await
            .map_err(to_acct_err(OP))?;
        for id in ids {
            let row = match response.answer(id, |row| row.id() == Some(id)) {
                // Gone between the query and the read: no longer queued.
                crate::core::answer::IdAnswer::NotFound(_) => continue,
                answer => answer
                    .into_result(id.as_str(), response.answer_context)
                    .map_err(to_acct_err(OP))?,
            };
            if let Some(send) = pending_row(owner, id, row) {
                listed.push(send);
            }
        }
    }
    Ok(listed)
}

/// A row read back as still pending, as the consumer sees it. A row whose
/// status moved on is dropped; one with no readable status is kept, since
/// the query just matched it as pending and hiding a send the user may
/// still stop is the worse error.
fn pending_row(
    owner: &SubmissionAccount,
    id: &EmailSubmissionId,
    row: &EmailSubmission,
) -> Option<ScheduledSend> {
    if matches!(
        row.undo_status(),
        Some(UndoStatus::Final | UndoStatus::Canceled)
    ) {
        return None;
    }
    Some(ScheduledSend::new(
        ScheduledSendHandle(owner.public_id(id.as_str())),
        row.email_id()
            .filter(|email| !email.as_str().is_empty())
            .map(|email| ObjectId(owner.public_id(email.as_str()))),
        row.send_at().and_then(super::unix_to_system_time),
    ))
}

/// The ids of every pending submission of one owner, walked under one
/// pinned `queryState`.
async fn pending_ids(owner: &SubmissionAccount) -> Result<Vec<EmailSubmissionId>, AccountError> {
    let mut ids: Vec<EmailSubmissionId> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut pinned: Option<String> = None;
    loop {
        let position = u64::try_from(ids.len()).unwrap_or(u64::MAX);
        let query = EmailSubmissionQuery::new()
            .filter(Filter::undo_status(UndoStatus::Pending))
            .position(
                crate::core::query::QueryPosition::try_from(position)
                    .map_err(|_| contract("the pending submission listing overflowed"))?,
            )
            .limit(PAGE)
            .calculate_total(true);
        let response = owner.call(query).await.map_err(to_acct_err(OP))?;
        let state = response.query_state().to_string();
        match pinned.as_deref() {
            None => pinned = Some(state),
            // The queue changed under the walk; a later page would index a
            // different list. Repeat the listing.
            Some(pinned) if pinned != state => {
                return Err(crate::sync::error::search_result_set_superseded(OP));
            }
            Some(_) => {}
        }
        let served_from = response.position();
        let total = response.total();
        let page = response.into_ids();
        // Every page, the first included, must begin where it was asked to:
        // a window served from elsewhere would skip queued sends silently.
        if !page.is_empty() && served_from != position {
            return Err(contract(
                "EmailSubmission/query served a page from another position under an unmoved queryState",
            ));
        }
        if page.is_empty() {
            // An empty page ends the walk only if the server's own total
            // agrees; one that still promises rows would hide them.
            if total.is_some_and(|total| ids.len() < total) {
                return Err(contract(
                    "EmailSubmission/query returned no rows before the total it reported",
                ));
            }
            break;
        }
        for id in page {
            if !seen.insert(id.clone()) {
                return Err(contract(
                    "EmailSubmission/query named one submission twice under an unmoved queryState",
                ));
            }
            ids.push(id);
        }
        if total.is_some_and(|total| ids.len() >= total) {
            break;
        }
    }
    Ok(ids)
}

fn contract(message: &'static str) -> AccountError {
    crate::sync::error::contract_violation(OP, None, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `primary` queues three pending submissions, served two per page;
    /// `sub-2` has gone out by the time it is read back. `shared` refuses
    /// every call.
    #[derive(Clone, Default)]
    struct Queue {
        calls: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    }

    #[allow(clippy::unwrap_in_result)]
    impl crate::test_wire::ServerDouble for Queue {
        fn api_request(
            &self,
            _url: &str,
            body: Vec<u8>,
        ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
            let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let call = &request["methodCalls"][0];
            self.calls.lock().unwrap().push(call.clone());
            let (method, args) = (call[0].as_str().unwrap(), &call[1]);
            let account = args["accountId"].as_str().unwrap();
            let answer = if account == "shared" {
                json!(["error", {"type": "forbidden"}, call[2]])
            } else if method == "EmailSubmission/query" {
                assert_eq!(args["filter"], json!({"undoStatus": "pending"}));
                let all = ["sub-1", "sub-2", "sub-3"];
                let from = usize::try_from(args["position"].as_u64().unwrap()).unwrap();
                let ids: Vec<_> = all.iter().skip(from).take(2).collect();
                // `skewed` echoes a window it was not asked for; `short`
                // promises rows it never serves.
                let echoed = if account == "skewed" { from + 1 } else { from };
                let total = if account == "short" { 5 } else { 3 };
                json!([method, {"accountId": account, "queryState": "q1",
                    "canCalculateChanges": false, "position": echoed, "total": total,
                    "ids": ids}, call[2]])
            } else {
                let rows: Vec<_> = args["ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| {
                        json!({"id": id, "emailId": format!("e-{}", id.as_str().unwrap()),
                            "sendAt": "2100-01-01T00:00:00Z",
                            "undoStatus": if id == "sub-2" { "final" } else { "pending" }})
                    })
                    .collect();
                json!([method, {"accountId": account, "state": "s1", "list": rows,
                    "notFound": []}, call[2]])
            };
            Ok(bytes::Bytes::from(
                json!({"sessionState": "session-1", "methodResponses": [answer]}).to_string(),
            ))
        }
    }

    fn session() -> crate::core::session::Session {
        let account = json!({"name": "A", "isPersonal": true, "isReadOnly": false,
            "accountCapabilities": {"urn:ietf:params:jmap:submission": {"maxDelayedSend": 3600}}});
        serde_json::from_value(json!({
            "capabilities": {
                "urn:ietf:params:jmap:core": {
                    "maxSizeUpload": 100_000, "maxConcurrentUpload": 2, "maxSizeRequest": 100_000,
                    "maxConcurrentRequests": 4, "maxCallsInRequest": 8, "maxObjectsInGet": 256,
                    "maxObjectsInSet": 256, "collationAlgorithms": []
                },
                "urn:ietf:params:jmap:submission": {}
            },
            "accounts": {"primary": account.clone(), "shared": account},
            "primaryAccounts": {"urn:ietf:params:jmap:submission": "primary"},
            "username": "user@example.test",
            "apiUrl": "https://example.test/jmap/api",
            "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
            "uploadUrl": "https://example.test/upload/{accountId}",
            "eventSourceUrl": "https://example.test/eventsource",
            "state": "session-1"
        }))
        .unwrap()
    }

    fn owner(server: &Queue, id: &str) -> SubmissionAccount {
        let client = crate::client::Client::with_transport(
            server.clone(),
            session(),
            "https://example.test/.well-known/jmap",
        )
        .unwrap();
        SubmissionAccount::new(client, id)
    }

    /// The whole queue is walked past a clamped page, rows that left the
    /// queue are dropped, every handle and message id names its owner, and
    /// an unreadable owner is a skipped scope beside the readable one.
    #[tokio::test]
    async fn the_listing_walks_every_owner_and_skips_an_unreadable_one() {
        let server = Queue::default();
        let page = scheduled_sends_list(
            vec![owner(&server, "primary"), owner(&server, "shared")],
            Arc::default(),
        )
        .await
        .expect("one owner was readable");
        let handles: Vec<_> = page
            .items
            .iter()
            .map(|send| send.handle.0.clone())
            .collect();
        assert_eq!(
            handles,
            [
                crate::sync::foreign::encode_object("primary", "sub-1"),
                crate::sync::foreign::encode_object("primary", "sub-3"),
            ]
        );
        assert_eq!(
            page.items[0].message,
            Some(ObjectId(crate::sync::foreign::encode_object(
                "primary", "e-sub-1"
            )))
        );
        assert!(page.items[0].send_at.is_some());
        assert!(page.next_cursor.is_none());
        assert_eq!(page.skipped_scopes.len(), 1);
        assert_eq!(
            page.skipped_scopes[0].scope,
            ErrorScope::Owner {
                id: bifrost_types::PrincipalId("shared".into())
            }
        );

        let error = scheduled_sends_list(vec![owner(&server, "shared")], Arc::default())
            .await
            .expect_err("nothing could be read");
        assert_eq!(error.operation(), Some(OP));
    }

    /// A walk the server cannot have served faithfully fails the owner
    /// rather than ending with sends missing: a first page from another
    /// position, or an empty page short of the reported total.
    #[tokio::test]
    async fn a_listing_walk_the_server_broke_fails_rather_than_hides_sends() {
        let server = Queue::default();
        for broken in ["skewed", "short"] {
            let error = scheduled_sends_list(vec![owner(&server, broken)], Arc::default())
                .await
                .expect_err("the walk cannot be trusted");
            assert_eq!(
                error.kind(),
                &bifrost_types::AccountErrorKind::Protocol(
                    bifrost_types::ProtocolErrorKind::ContractViolation
                ),
                "{broken}: {error:?}"
            );
        }
    }
}
