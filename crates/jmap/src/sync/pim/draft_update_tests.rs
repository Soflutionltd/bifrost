use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const RAW: &str = "From: Me <me@example.test>\r\n\
To: old@example.test\r\n\
Subject: old subject\r\n\
Date: Thu, 1 Jan 2026 00:00:00 +0000\r\n\
Message-ID: <old@example.test>\r\n\
X-Custom: keep me\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/related; type=\"text/html\"; boundary=\"r\"\r\n\
\r\n\
--r\r\nContent-Type: text/html\r\n\r\n<p>body</p>\r\n--r--\r\n";

/// A JMAP server holding one draft, `d1`, scripted per test.
#[derive(Clone)]
struct DraftServer {
    calls: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    uploads: Arc<Mutex<Vec<Vec<u8>>>>,
    downloads: Arc<AtomicUsize>,
    stored: serde_json::Value,
    stored_after_cleanup: Option<serde_json::Value>,
    raw: String,
    pending: bool,
    /// Writes to answer `stateMismatch` before one is accepted.
    mismatches: Arc<AtomicUsize>,
    /// `"ok"`, `"unidentified"`, `"lost"`, `"omitted"` (no answer for the
    /// create in either lane), `"refused"`, `"throttled"` (an
    /// HTTP 429) or `"gateway"` (an HTTP 502 with a generic problem body).
    write: &'static str,
    /// The blobId the import reports for the replacement.
    import_blob: &'static str,
    /// `"ok"`, `"mismatch"`, `"lost"`, `"partial"`, `"forbidden"` or
    /// `"throttled"` (an HTTP 429).
    destroy: &'static str,
    /// What the post-mismatch survival read finds.
    survives: bool,
    /// The survival read names the original in both `list` and `notFound`.
    contradict: bool,
    /// The id the server gives the replacement.
    created_id: &'static str,
    /// Staging Emails a restamped send linked to the draft.
    stagings: Vec<&'static str>,
    /// Whether a submission names those staging Emails.
    staging_sent: bool,
    staging_destroyed: Arc<AtomicBool>,
}

impl DraftServer {
    fn new(stored: serde_json::Value) -> Self {
        Self {
            calls: Arc::default(),
            uploads: Arc::default(),
            downloads: Arc::default(),
            stored,
            stored_after_cleanup: None,
            raw: RAW.into(),
            pending: false,
            mismatches: Arc::default(),
            write: "ok",
            import_blob: "up1",
            destroy: "ok",
            survives: true,
            contradict: false,
            created_id: "d2",
            stagings: Vec::new(),
            staging_sent: false,
            staging_destroyed: Arc::default(),
        }
    }

    fn methods(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.clone())
            .collect()
    }

    fn args(&self, method: &str) -> Vec<serde_json::Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == method)
            .map(|(_, args)| args.clone())
            .collect()
    }

    fn uploaded(&self) -> String {
        String::from_utf8(self.uploads.lock().unwrap()[0].clone()).unwrap()
    }

    fn read_state(&self) -> &'static str {
        if self.staging_destroyed.load(Ordering::SeqCst) {
            "s-after-cleanup"
        } else {
            "s1"
        }
    }

    fn write_answer(
        &self,
        method: &str,
        args: &serde_json::Value,
        call: &serde_json::Value,
    ) -> Result<serde_json::Value, crate::test_wire::Refused> {
        if self.mismatches.load(Ordering::SeqCst) > 0 {
            self.mismatches.fetch_sub(1, Ordering::SeqCst);
            return Ok(json!(["error", {"type": "stateMismatch"}, call[2]]));
        }
        if args["ifInState"] != self.read_state() {
            return Ok(json!(["error", {"type": "stateMismatch"}, call[2]]));
        }
        let key = if method == "Email/import" {
            "emails"
        } else {
            "create"
        };
        let create_id = args[key]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();
        let mut answer =
            json!({"accountId": "primary", "oldState": self.read_state(), "newState": "s2"});
        match self.write {
            "lost" => return Err(crate::test_wire::Refused::lost("dropped mid-write")),
            "throttled" => return Err(crate::test_wire::Refused::answered(429, "")),
            "gateway" => return Err(crate::test_wire::Refused::answered(502, "{}")),
            "refused" => {
                answer["notCreated"] = json!({create_id: {"type": "invalidProperties"}});
            }
            "unidentified" => answer["created"] = json!({create_id: {}}),
            // Neither lane names the create: the write may have landed.
            "omitted" => {}
            "unnamed-repaired" => {
                answer["created"] = json!({create_id: {"blobId": self.import_blob}});
            }
            _ => {
                answer["created"] =
                    json!({create_id: {"id": self.created_id, "blobId": self.import_blob}});
            }
        }
        Ok(json!([method, answer, call[2]]))
    }
}

#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for DraftServer {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let mut responses = Vec::new();
        for call in request["methodCalls"].as_array().unwrap() {
            let method = call[0].as_str().unwrap().to_string();
            let args = call[1].clone();
            self.calls
                .lock()
                .unwrap()
                .push((method.clone(), args.clone()));
            let response = match method.as_str() {
                "Identity/get" => json!([method, {
                    "accountId": "primary", "state": "i1", "notFound": [],
                    "list": [{"id": "identity-selected", "name": "Sender",
                        "email": "selected@example.test"}]
                }, call[2]]),
                "EmailSubmission/query" => {
                    let named = &args["filter"]["conditions"][0]["emailIds"][0];
                    let staged = self.stagings.iter().any(|id| named == &json!(id));
                    let found = if staged {
                        self.staging_sent
                    } else {
                        self.pending
                    };
                    json!([method, {
                        "accountId": "primary", "queryState": "q1", "canCalculateChanges": false,
                        "position": 0, "ids": if found { json!(["sub1"]) } else { json!([]) }
                    }, call[2]])
                }
                "Email/query"
                    if args["filter"]["hasKeyword"]
                        .as_str()
                        .is_some_and(|keyword| keyword.starts_with(REPLACEMENT_KEYWORD_PREFIX)) =>
                {
                    // Model a committed replacement whose Message-ID the
                    // provider repaired before it lost or omitted the answer.
                    let create = self
                        .args("Email/import")
                        .into_iter()
                        .next()
                        .map(|args| args["emails"].clone())
                        .or_else(|| {
                            self.args("Email/set")
                                .into_iter()
                                .next()
                                .map(|args| args["create"].clone())
                        })
                        .unwrap();
                    let entry = create.as_object().unwrap().values().next().unwrap();
                    let repaired = json!({"messageId": ["repaired@example.test"],
                        "keywords": entry["keywords"]});
                    let keyword = args["filter"]["hasKeyword"].as_str().unwrap();
                    let ids = if repaired["keywords"][keyword] == true {
                        vec![self.created_id]
                    } else {
                        Vec::new()
                    };
                    json!([method, {
                        "accountId": "primary", "queryState": "eq2", "canCalculateChanges": false,
                        "position": 0, "ids": ids, "total": ids.len()
                    }, call[2]])
                }
                "Email/query" => {
                    let ids = if self.staging_destroyed.load(Ordering::SeqCst) {
                        &[][..]
                    } else {
                        self.stagings.as_slice()
                    };
                    json!([method, {
                        "accountId": "primary", "queryState": "eq1", "canCalculateChanges": false,
                        "position": 0, "ids": ids, "total": ids.len()
                    }, call[2]])
                }
                "Email/get" if args["properties"] == json!(["id"]) => {
                    let found = self.survives;
                    let missing = !found || self.contradict;
                    json!([method, {
                        "accountId": "primary", "state": "s3",
                        "list": if found { json!([{"id": "d1"}]) } else { json!([]) },
                        "notFound": if missing { json!(["d1"]) } else { json!([]) }
                    }, call[2]])
                }
                "Email/get" => {
                    let stored = if self.staging_destroyed.load(Ordering::SeqCst) {
                        self.stored_after_cleanup.as_ref().unwrap_or(&self.stored)
                    } else {
                        &self.stored
                    };
                    json!([method, {
                        "accountId": "primary", "state": self.read_state(),
                        "list": [stored], "notFound": []
                    }, call[2]])
                }
                "Email/import" => self.write_answer(&method, &args, call)?,
                "Email/set" if args["create"].is_object() => {
                    self.write_answer(&method, &args, call)?
                }
                "Email/set" if args["destroy"] == json!(["st1"]) && self.destroy == "ok" => {
                    assert_eq!(args["ifInState"], self.read_state());
                    self.staging_destroyed.store(true, Ordering::SeqCst);
                    json!([method, {"accountId": "primary", "oldState": "s1",
                        "newState": self.read_state(), "destroyed": ["st1"]}, call[2]])
                }
                "Email/set" => match self.destroy {
                    "mismatch" => json!(["error", {"type": "stateMismatch"}, call[2]]),
                    "partial" => json!(["error", {"type": "serverPartialFail"}, call[2]]),
                    "lost" => return Err(crate::test_wire::Refused::lost("dropped destroy")),
                    "throttled" => return Err(crate::test_wire::Refused::answered(429, "")),
                    "forbidden" => json!([method, {"accountId": "primary", "oldState": "s2",
                        "newState": "s2", "notDestroyed": {"d1": {"type": "forbidden"}}}, call[2]]),
                    _ => json!([method, {"accountId": "primary", "oldState": "s2",
                        "newState": "s3", "destroyed": args["destroy"]}, call[2]]),
                },
                other => panic!("unexpected method {other}"),
            };
            responses.push(response);
        }
        Ok(bytes::Bytes::from(
            json!({"sessionState": "session-1", "methodResponses": responses}).to_string(),
        ))
    }

    fn upload(
        &self,
        _url: &str,
        body: Vec<u8>,
        _content_type: Option<&str>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        self.uploads.lock().unwrap().push(body);
        Ok(bytes::Bytes::from(
            json!({"accountId": "primary", "blobId": "up1", "type": "message/rfc822", "size": 1})
                .to_string(),
        ))
    }

    fn download(&self, _url: &str) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        self.downloads.fetch_add(1, Ordering::SeqCst);
        Ok(bytes::Bytes::copy_from_slice(self.raw.as_bytes()))
    }
}

fn session() -> crate::core::session::Session {
    serde_json::from_value(json!({
        "capabilities": {
            "urn:ietf:params:jmap:core": {
                "maxSizeUpload": 100_000, "maxConcurrentUpload": 2, "maxSizeRequest": 100_000,
                "maxConcurrentRequests": 4, "maxCallsInRequest": 8, "maxObjectsInGet": 256,
                "maxObjectsInSet": 256, "collationAlgorithms": []
            },
            "urn:ietf:params:jmap:mail": {},
            "urn:ietf:params:jmap:submission": {}
        },
        "accounts": {"primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
            "accountCapabilities": {"urn:ietf:params:jmap:mail": {},
                "urn:ietf:params:jmap:submission": {"maxDelayedSend": 0}}}},
        "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary",
            "urn:ietf:params:jmap:submission": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .unwrap()
}

fn stored_header_only() -> serde_json::Value {
    json!({"id": "d1", "blobId": "b1", "mailboxIds": {"drafts": true},
        "keywords": {"$draft": true, "$flagged": true},
        "from": [{"email": "me@example.test"}]})
}

fn stored_with_body() -> serde_json::Value {
    let mut stored = stored_header_only();
    stored["headers"] = json!([
        {"name": "From", "value": " Me <me@example.test>"},
        {"name": "Subject", "value": " old subject"},
        {"name": "X-Custom", "value": " keep me"},
        {"name": "Date", "value": " Thu, 1 Jan 2026 00:00:00 +0000"},
        {"name": "Message-ID", "value": " <old@example.test>"},
        {"name": "Content-Type", "value": " text/html; charset=utf-8"}
    ]);
    // A single-part draft: the root leaf's header fields are the message's.
    stored["bodyStructure"] = json!({"partId": "1", "blobId": "hblob", "type": "text/html",
        "headers": stored["headers"].clone()});
    stored["htmlBody"] = json!([{"partId": "1", "type": "text/html"}]);
    stored["bodyValues"] = json!({"1": {"value": "<p>old</p>"}});
    stored
}

async fn update(server: &DraftServer, patch: DraftPatch) -> Result<DraftUpdated, AccountError> {
    update_edit(server, patch.into()).await
}

async fn update_edit(server: &DraftServer, edit: DraftEdit) -> Result<DraftUpdated, AccountError> {
    let mail = test_mail(server);
    let submission = mail.view::<crate::core::capability::Submission>().unwrap();
    draft_update(mail, Some(submission), handle("d1"), edit).await
}

fn test_mail(server: &DraftServer) -> MailAccount {
    let client = crate::client::Client::with_transport(
        server.clone(),
        session(),
        "https://example.test/.well-known/jmap",
    )
    .unwrap();
    crate::sync::registry::Slot::new(client, "primary")
}

/// A draft handle as the account mints it: qualified with its account.
fn handle(native: &str) -> DraftHandle {
    DraftHandle(crate::sync::foreign::encode_object("primary", native))
}

fn subject_only() -> DraftPatch {
    let mut patch = DraftPatch::default();
    patch.subject = Some(Some("edited".into()));
    patch
}

fn recipients(patch: &mut DraftPatch) {
    patch.to = Some(vec![bifrost_types::Address {
        name: None,
        address: "new@example.test".into(),
    }]);
    patch.subject = Some(Some("new subject".into()));
}

#[tokio::test]
async fn a_header_edit_imports_the_spliced_message_and_retires_the_original() {
    let server = DraftServer::new(stored_header_only());
    let mut patch = DraftPatch::default();
    recipients(&mut patch);
    let updated = update(&server, patch).await.unwrap();

    assert_eq!(updated.draft.id(), Some(&handle("d2")));
    assert!(matches!(updated.original, OriginalDraft::Replaced));
    assert!(updated.stored_as_written);
    assert_eq!(
        server.methods(),
        [
            "Email/get",
            "EmailSubmission/query",
            "Email/query",
            "Email/import",
            "Email/set"
        ]
    );
    let import = &server.args("Email/import")[0];
    assert_eq!(import["ifInState"], "s1");
    let entry = import["emails"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    assert_eq!(entry["blobId"], "up1");
    assert_eq!(entry["mailboxIds"], json!({"drafts": true}));
    let marker = replacement_keyword(entry);
    assert_eq!(
        entry["keywords"],
        json!({"$draft": true, "$flagged": true, marker: true})
    );
    assert!(
        entry["receivedAt"].is_string(),
        "save time, not a Received header"
    );
    let destroy = &server.args("Email/set")[0];
    assert_eq!(destroy["ifInState"], "s2");
    assert_eq!(destroy["destroy"], json!(["d1"]));

    let uploaded = server.uploaded();
    let (head, body) = uploaded.split_once("\r\n\r\n").unwrap();
    assert_eq!(
        body,
        RAW.split_once("\r\n\r\n").unwrap().1,
        "body octets kept"
    );
    assert!(head.contains("From: Me <me@example.test>\r\n"));
    assert!(head.contains("X-Custom: keep me\r\n"));
    assert!(head.contains("Content-Type: multipart/related; type=\"text/html\"; boundary=\"r\""));
    assert!(head.contains("To: new@example.test"));
    assert!(head.contains("Subject: new subject"));
    assert!(!head.contains("old@example.test"));
    assert!(!head.contains("old subject"));
    assert!(!head.contains("Thu, 1 Jan 2026"));
    assert_eq!(head.matches("Message-ID: <bifrost.").count(), 1);
}

#[tokio::test]
async fn duplicate_from_fields_use_localhost_in_both_draft_replacement_writers() {
    let mut stored = stored_with_body();
    stored["headers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "fRoM", "value": " Other <other@second.test>"}));
    stored["from"] = json!([{"email": "other@second.test"}]);
    let mut server = DraftServer::new(stored);
    server.raw = format!(
        "From: Me <me@example.test>\r\nfRoM: Other <other@second.test>\r\n{}",
        RAW.split_once("\r\n").unwrap().1
    );

    let spliced = update(&server, subject_only()).await.unwrap();
    assert!(matches!(spliced.original, OriginalDraft::Replaced));
    let uploaded = server.uploaded();
    assert!(uploaded.contains("From: Me <me@example.test>\r\nfRoM: Other <other@second.test>\r\n"));
    let spliced_id = uploaded
        .lines()
        .find(|line| line.starts_with("Message-ID:"))
        .unwrap();

    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    let rebuilt = update(&server, patch).await.unwrap();
    assert!(matches!(rebuilt.original, OriginalDraft::Replaced));
    let sets = server.args("Email/set");
    let create = sets[1]["create"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    assert_eq!(
        create["header:From:all"],
        json!([" Me <me@example.test>", " Other <other@second.test>"]),
    );
    assert!(spliced_id.ends_with("@localhost>"), "{spliced_id}");
    let rebuilt_id = create["messageId"][0].as_str().unwrap();
    assert!(rebuilt_id.ends_with("@localhost"), "{rebuilt_id}");
}

#[tokio::test]
async fn an_identity_only_edit_saves_the_identity_as_from() {
    let server = DraftServer::new(stored_header_only());
    let mut patch = DraftPatch::default();
    patch.identity = Some(bifrost_types::IdentityId(
        crate::sync::foreign::encode_object("primary", "identity-selected"),
    ));
    let _updated = update(&server, patch).await.unwrap();

    assert_eq!(server.methods()[0], "Identity/get");
    let uploaded = server.uploaded();
    let head = uploaded.split_once("\r\n\r\n").unwrap().0;
    assert!(
        head.contains("From: Sender <selected@example.test>"),
        "{head}"
    );
    assert!(!head.contains("me@example.test"), "{head}");
    assert!(
        head.contains("@example.test>"),
        "Message-ID under the new From's domain"
    );
}

#[tokio::test]
async fn a_message_that_is_not_an_editable_draft_is_refused_before_any_write() {
    let mut stored = stored_header_only();
    stored["keywords"] = json!({"$seen": true});
    let server = DraftServer::new(stored);
    let error = update(&server, subject_only()).await.unwrap_err();
    assert_eq!(
        error.unsupported_reason(),
        Some(UnsupportedReason::RequestShape)
    );
    assert_eq!(server.methods(), ["Email/get"]);

    let mut server = DraftServer::new(stored_header_only());
    server.pending = true;
    let error = update(&server, subject_only()).await.unwrap_err();
    assert_eq!(
        error.unsupported_reason(),
        Some(UnsupportedReason::RequestShape)
    );
    assert_eq!(server.methods(), ["Email/get", "EmailSubmission/query"]);
    let query = &server.args("EmailSubmission/query")[0];
    assert_eq!(
        query["filter"],
        json!({"operator": "AND", "conditions": [
            {"emailIds": ["d1"]},
            {"operator": "OR", "conditions": [
                {"undoStatus": "pending"}, {"undoStatus": "final"}
            ]}
        ]})
    );
}

async fn discard(server: &DraftServer) -> Result<(), AccountError> {
    let client = crate::client::Client::with_transport(
        server.clone(),
        session(),
        "https://example.test/.well-known/jmap",
    )
    .unwrap();
    let mail: MailAccount = crate::sync::registry::Slot::new(client, "primary");
    let submission = mail.view::<crate::core::capability::Submission>().unwrap();
    super::super::drafts::draft_discard(mail, Some(submission), handle("d1")).await
}

/// `draft_discard` destroys a draft and nothing else: a message that lost
/// `$draft` (sent, filed) or that a pending or final submission names is
/// refused before any write, and a real draft is destroyed under the state
/// of the read that proved it one.
#[tokio::test]
async fn discard_destroys_only_a_draft_and_guards_the_destroy() {
    let mut stored = stored_header_only();
    stored["keywords"] = json!({"$seen": true});
    let server = DraftServer::new(stored);
    let error = discard(&server).await.unwrap_err();
    assert_eq!(
        error.unsupported_reason(),
        Some(UnsupportedReason::RequestShape)
    );
    assert_eq!(server.methods(), ["Email/get"]);

    let mut server = DraftServer::new(stored_header_only());
    server.pending = true;
    let error = discard(&server).await.unwrap_err();
    assert_eq!(
        error.unsupported_reason(),
        Some(UnsupportedReason::RequestShape)
    );
    assert_eq!(server.methods(), ["Email/get", "EmailSubmission/query"]);

    let server = DraftServer::new(stored_header_only());
    discard(&server).await.unwrap();
    assert_eq!(
        server.methods(),
        [
            "Email/get",
            "EmailSubmission/query",
            "Email/query",
            "Email/set"
        ]
    );
    let destroy = &server.args("Email/set")[0];
    assert_eq!(destroy["ifInState"], "s1");
    assert_eq!(destroy["destroy"], json!(["d1"]));
}

/// A draft whose restamped send went out is the leftover that send failed to
/// retire: a discard removes it, an edit refuses it.
#[tokio::test]
async fn a_draft_whose_staging_email_was_sent_is_discarded_but_not_edited() {
    let mut server = DraftServer::new(stored_header_only());
    server.stagings = vec!["st1"];
    server.staging_sent = true;
    discard(&server).await.unwrap();
    let destroys = server.args("Email/set");
    assert_eq!(destroys.len(), 1);
    assert_eq!(destroys[0]["destroy"], json!(["d1"]));

    let mut server = DraftServer::new(stored_header_only());
    server.stagings = vec!["st1"];
    server.staging_sent = true;
    let error = update(&server, subject_only()).await.unwrap_err();
    assert_eq!(
        error.unsupported_reason(),
        Some(UnsupportedReason::RequestShape)
    );
    assert!(server.args("Email/import").is_empty());
    assert!(server.args("Email/set").is_empty());
}

/// An unsubmitted staging Email is removed before the draft is touched,
/// guarded by the state the draft was read at, so an import the sweep did
/// not see fails the door's own guarded write.
#[tokio::test]
async fn a_discard_removes_an_unsubmitted_staging_email_first_under_its_read_state() {
    let mut server = DraftServer::new(stored_header_only());
    server.stagings = vec!["st1"];
    discard(&server).await.unwrap();
    let destroys = server.args("Email/set");
    assert_eq!(destroys.len(), 2);
    assert_eq!(destroys[0]["destroy"], json!(["st1"]));
    assert_eq!(destroys[0]["ifInState"], "s1");
    assert_eq!(destroys[1]["destroy"], json!(["d1"]));
}

/// A state that moved between the read and the destroy re-runs the whole
/// check; one that keeps moving is reported, never destroyed unguarded.
#[tokio::test]
async fn a_discard_under_a_moved_state_rechecks_then_gives_up() {
    let mut server = DraftServer::new(stored_header_only());
    server.destroy = "mismatch";
    let error = discard(&server).await.unwrap_err();
    assert!(
        matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::ConcurrencyConflict
        ),
        "{error:?}"
    );
    assert_eq!(
        server
            .methods()
            .iter()
            .filter(|m| *m == "Email/get")
            .count(),
        super::super::drafts::DISCARD_ATTEMPTS
    );
    // Every attempt re-runs the submission check, not only the read.
    assert_eq!(
        server
            .methods()
            .iter()
            .filter(|m| *m == "EmailSubmission/query")
            .count(),
        super::super::drafts::DISCARD_ATTEMPTS
    );
    assert!(
        server
            .args("Email/set")
            .iter()
            .all(|set| set["ifInState"] == "s1")
    );
}

#[tokio::test]
async fn an_empty_patch_proves_the_draft_editable_and_writes_nothing() {
    let server = DraftServer::new(stored_header_only());
    let updated = update(&server, DraftPatch::default()).await.unwrap();
    assert_eq!(updated.draft.id(), Some(&handle("d1")));
    assert!(matches!(updated.original, OriginalDraft::EditedInPlace));
    assert_eq!(
        server.methods(),
        ["Email/get", "EmailSubmission/query", "Email/query"]
    );

    let mut stored = stored_header_only();
    stored["keywords"] = json!({"$seen": true});
    let server = DraftServer::new(stored);
    update(&server, DraftPatch::default()).await.unwrap_err();
}

#[tokio::test]
async fn a_replacement_answered_with_the_originals_id_is_not_adopted() {
    let mut server = DraftServer::new(stored_header_only());
    server.created_id = "d1";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(updated.draft.id().is_none(), "{updated:?}");
    assert!(matches!(
        updated.original,
        OriginalDraft::Retained { error: Some(_) }
    ));
    assert!(server.args("Email/set").is_empty(), "no destroy");
}

#[tokio::test]
async fn a_survival_read_naming_the_original_in_both_lanes_is_not_a_removal() {
    let mut server = DraftServer::new(stored_header_only());
    server.destroy = "mismatch";
    server.contradict = true;
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(
        matches!(updated.original, OriginalDraft::Retained { error: Some(_) }),
        "{updated:?}"
    );
}

#[tokio::test]
async fn a_moved_state_rereads_and_rechecks_before_writing_again() {
    let mut server = DraftServer::new(stored_header_only());
    server.stagings = vec!["st1"];
    let mut latest = stored_header_only();
    latest["mailboxIds"] = json!({"other-drafts": true});
    latest["keywords"] = json!({"$draft": true});
    server.stored_after_cleanup = Some(latest);
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(updated.stored_as_written);
    assert!(matches!(updated.original, OriginalDraft::Replaced));
    assert_eq!(server.args("Email/get").len(), 2);
    let source_checks = server
        .args("EmailSubmission/query")
        .into_iter()
        .filter(|args| args["filter"]["conditions"][0]["emailIds"] == json!(["d1"]))
        .count();
    assert_eq!(source_checks, 2);
    let imports = server.args("Email/import");
    assert_eq!(imports.len(), 2);
    assert_eq!(imports[0]["ifInState"], "s1");
    assert_eq!(imports[1]["ifInState"], "s-after-cleanup");
    let entries: Vec<_> = imports
        .iter()
        .map(|import| {
            import["emails"]
                .as_object()
                .unwrap()
                .values()
                .next()
                .unwrap()
        })
        .collect();
    assert_eq!(entries[0]["blobId"], "up1");
    assert_eq!(entries[1]["blobId"], entries[0]["blobId"]);
    assert_eq!(entries[1]["receivedAt"], entries[0]["receivedAt"]);
    assert_eq!(entries[1]["mailboxIds"], json!({"other-drafts": true}));
    let marker = replacement_keyword(entries[0]);
    assert_eq!(
        entries[1]["keywords"],
        json!({"$draft": true, marker: true})
    );
    assert_eq!(server.downloads.load(Ordering::SeqCst), 1);
    assert_eq!(server.uploads.lock().unwrap().len(), 1);

    let server = DraftServer::new(stored_header_only());
    server.mismatches.store(ATTEMPTS, Ordering::SeqCst);
    update(&server, subject_only()).await.unwrap_err();
    assert!(!server.methods().iter().any(|method| method == "Email/set"));
}

#[tokio::test]
async fn a_cleanup_mismatch_reports_the_original_without_a_second_destroy() {
    let mut server = DraftServer::new(stored_header_only());
    server.destroy = "mismatch";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(matches!(
        updated.original,
        OriginalDraft::Retained { error: None }
    ));
    assert_eq!(server.args("Email/set").len(), 1);

    server = DraftServer::new(stored_header_only());
    server.destroy = "mismatch";
    server.survives = false;
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(matches!(updated.original, OriginalDraft::Replaced));
}

#[tokio::test]
async fn cleanup_failures_keep_the_saved_edit() {
    let mut server = DraftServer::new(stored_header_only());
    server.destroy = "lost";
    let updated = update(&server, subject_only()).await.unwrap();
    assert_eq!(updated.draft.id(), Some(&handle("d2")));
    assert!(matches!(
        updated.original,
        OriginalDraft::Unconfirmed { .. }
    ));

    // A partial answer to the destroy may have removed the original. The
    // operation table calls a draft update idempotent (Graph and Gmail edit
    // in place); the destroy leg must not inherit that and read as unapplied.
    server = DraftServer::new(stored_header_only());
    server.destroy = "partial";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(
        matches!(updated.original, OriginalDraft::Unconfirmed { .. }),
        "{updated:?}"
    );

    server = DraftServer::new(stored_header_only());
    server.destroy = "forbidden";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(matches!(
        updated.original,
        OriginalDraft::Retained { error: Some(_) }
    ));
}

#[tokio::test]
async fn an_unverified_or_unnamed_replacement_keeps_the_original() {
    let mut server = DraftServer::new(stored_header_only());
    server.import_blob = "repaired";
    let updated = update(&server, subject_only()).await.unwrap();
    assert_eq!(updated.draft.id(), Some(&handle("d2")));
    assert!(matches!(
        updated.original,
        OriginalDraft::Retained { error: None }
    ));
    assert!(!updated.stored_as_written, "a repair is reported");
    assert!(server.args("Email/set").is_empty());

    // The verdict stands even when the repaired replacement is unnamed.
    server = DraftServer::new(stored_header_only());
    server.import_blob = "repaired";
    server.write = "unnamed-repaired";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(updated.draft.id().is_none());
    assert!(!updated.stored_as_written, "{updated:?}");

    server = DraftServer::new(stored_with_body());
    server.write = "unidentified";
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("text".into()));
    let updated = update(&server, patch).await.unwrap();
    assert!(updated.draft.id().is_none());
    assert!(matches!(
        updated.original,
        OriginalDraft::Retained { error: None }
    ));
    assert_eq!(server.args("Email/set").len(), 1, "no destroy");
}

#[tokio::test]
async fn a_body_edit_creates_from_the_stored_tree_and_carries_unpatched_fields() {
    let server = DraftServer::new(stored_with_body());
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    patch.subject = Some(None);
    let updated = update(&server, patch).await.unwrap();
    assert!(matches!(updated.original, OriginalDraft::Replaced));

    let sets = server.args("Email/set");
    assert_eq!(sets.len(), 2);
    assert_eq!(sets[0]["ifInState"], "s1");
    let create = sets[0]["create"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    assert_eq!(create["mailboxIds"], json!({"drafts": true}));
    let marker = replacement_keyword(create);
    assert_eq!(
        create["keywords"],
        json!({"$draft": true, "$flagged": true, marker: true})
    );
    assert!(create["receivedAt"].is_string());
    assert_eq!(create["header:From"], " Me <me@example.test>");
    assert_eq!(create["header:X-Custom"], " keep me");
    // A cleared Subject is neither carried nor written.
    assert!(create.get("header:Subject").is_none());
    assert!(create.get("subject").is_none());
    for regenerated in ["header:Date", "header:Message-ID", "header:Content-Type"] {
        assert!(create.get(regenerated).is_none(), "{regenerated}");
    }
    assert!(
        create["messageId"][0]
            .as_str()
            .unwrap()
            .starts_with("bifrost.")
    );
    for list in ["textBody", "htmlBody", "attachments"] {
        assert!(create.get(list).is_none(), "{list} beside bodyStructure");
    }
    assert_eq!(create["bodyStructure"]["type"], "multipart/alternative");
    let carried = &create["bodyStructure"]["subParts"][1];
    assert_eq!(carried["blobId"], "hblob");
    // The stored root leaf's own fields are the message's: only its
    // Content-* fields travel with the part, never a second From.
    assert_eq!(carried["header:Content-Type"], " text/html; charset=utf-8");
    assert!(carried.get("header:From").is_none(), "{carried}");
    assert!(carried.get("header:X-Custom").is_none(), "{carried}");
    assert_eq!(create["bodyValues"]["text"]["value"], "plain");
    assert_eq!(sets[1]["destroy"], json!(["d1"]));
    assert_eq!(sets[1]["ifInState"], "s2");
}

fn replacement_keyword(entry: &serde_json::Value) -> &str {
    entry["keywords"]
        .as_object()
        .unwrap()
        .keys()
        .find(|keyword| keyword.starts_with(REPLACEMENT_KEYWORD_PREFIX))
        .expect("replacement carries a keyword")
}

/// The uncertain-create record names the original as its source and
/// exposes the same keyword the server stored on the replacement.
fn uncertain_create_keyword(error: &AccountError) -> &str {
    use bifrost_types::{ReconcileAction, RecoveryClass, ReplaySafety};
    let record = error
        .partial_commit()
        .expect("uncertain create is recorded");
    assert_eq!(record.plan().replay, ReplaySafety::AfterObservation);
    assert!(matches!(error.recovery(), RecoveryClass::Reconcile(advice)
        if advice.guidance.actions.contains(&ReconcileAction::DedupeByClientId)));
    let targets = &record.primary().targets;
    assert!(!targets.complete);
    assert_eq!(targets.refs.len(), 1);
    assert_eq!(targets.refs[0].role, TargetRole::Source);
    assert_eq!(
        targets.refs[0].scope,
        ErrorScope::Message {
            id: ObjectId(handle("d1").0)
        }
    );
    let Some(TargetCorrelation::JmapKeyword(keyword)) = &targets.correlation else {
        panic!("missing JMAP lookup keyword: {targets:?}");
    };
    keyword
}

#[tokio::test]
async fn uncertain_replacement_lookup_survives_a_rewritten_message_id() {
    use bifrost_types::{LabelId, SearchFilter, SearchRequest};
    for (method, key) in [("Email/import", "emails"), ("Email/set", "create")] {
        for write in ["lost", "omitted"] {
            let mut stored = stored_with_body();
            let old = "$bifrost-draft-save-00000000000000000000000000000001";
            stored["keywords"][old] = json!(true);
            let mut server = DraftServer::new(stored);
            server.write = write;
            let mut patch = subject_only();
            if method == "Email/set" {
                patch.body_text = Some(Some("plain".into()));
            }
            let error = update(&server, patch).await.unwrap_err();
            let marker = uncertain_create_keyword(&error);
            let args = server.args(method);
            let entry = args[0][key].as_object().unwrap().values().next().unwrap();
            assert_eq!(
                entry["keywords"],
                json!({"$draft": true, "$flagged": true, marker: true})
            );
            assert_ne!(marker, old);

            let registry = Arc::new(crate::sync::registry::Registry::new(test_mail(&server)));
            let request = SearchRequest::filter(SearchFilter::Labeled(LabelId(marker.into())));
            let page = super::super::search::search_messages(registry, request)
                .await
                .unwrap();
            assert_eq!(page.items, [ObjectId(handle("d2").0)]);
        }
    }
}

#[tokio::test]
async fn a_replacement_reports_the_message_id_it_was_written_with() {
    for write in ["ok", "unidentified"] {
        let mut server = DraftServer::new(stored_with_body());
        server.write = write;
        let mut patch = DraftPatch::default();
        patch.body_text = Some(Some("plain".into()));
        let updated = update(&server, patch).await.unwrap();
        let args = server.args("Email/set");
        let written = args[0]["create"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()["messageId"][0]
            .as_str()
            .unwrap();
        assert_eq!(
            updated.written_message_id.as_deref(),
            Some(written),
            "{write}"
        );
    }
}

#[tokio::test]
async fn a_write_that_may_have_landed_blocks_replay_and_keeps_the_original() {
    let mut server = DraftServer::new(stored_with_body());
    server.write = "lost";
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    let error = update(&server, patch).await.unwrap_err();
    let record = error
        .partial_commit()
        .expect("uncertain create is recorded");
    assert_eq!(record.primary().effect, Some(StepEffect::Created));
    assert_eq!(record.primary().application, Application::Uncertain);
    assert_eq!(record.primary().replay, StepReplay::Blocking);
    assert!(error.recovery().requires_reconciliation(), "{error:?}");
    assert_eq!(server.args("Email/set").len(), 1, "no destroy");

    server = DraftServer::new(stored_with_body());
    server.write = "refused";
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    let error = update(&server, patch).await.unwrap_err();
    assert!(error.partial_commit().is_none(), "{error:?}");
}

/// A whole-request HTTP answer to a write leg: a throttle proves nothing
/// ran, so the save is plainly retryable and a throttled destroy keeps the
/// original; a gateway error may follow a commit whatever its body says.
#[tokio::test]
async fn http_answers_to_the_write_legs_follow_the_wire_evidence() {
    let mut server = DraftServer::new(stored_with_body());
    server.write = "throttled";
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    let error = update(&server, patch).await.unwrap_err();
    assert!(error.partial_commit().is_none(), "{error:?}");
    assert!(!error.recovery().requires_reconciliation(), "{error:?}");

    server = DraftServer::new(stored_with_body());
    server.write = "gateway";
    let mut patch = DraftPatch::default();
    patch.body_text = Some(Some("plain".into()));
    let error = update(&server, patch).await.unwrap_err();
    let record = error
        .partial_commit()
        .expect("a gateway error is uncertain");
    assert_eq!(record.primary().effect, Some(StepEffect::Created));
    assert_eq!(record.primary().application, Application::Uncertain);

    server = DraftServer::new(stored_header_only());
    server.destroy = "throttled";
    let updated = update(&server, subject_only()).await.unwrap();
    assert!(
        matches!(updated.original, OriginalDraft::Retained { error: Some(_) }),
        "{updated:?}"
    );
}

/// The leg classifier over each HTTP-level shape. The body decides nothing
/// unless it is a recognized RFC 8620 request-level refusal consistent with
/// a 4xx answer.
#[test]
fn write_leg_classifier_reads_the_wire_answer() {
    fn answered(code: u16, body: &'static str) -> crate::Error {
        crate::core::transport::TransportError::from_net(bifrost_net::Error::Status {
            code: reqwest::StatusCode::from_u16(code).unwrap(),
            body: bytes::Bytes::from_static(body.as_bytes()),
            headers: reqwest::header::HeaderMap::new(),
            retry_after: None,
        })
        .into()
    }
    let not_request = r#"{"type":"urn:ietf:params:jmap:error:notRequest"}"#;
    let cases: [(&str, crate::Error, Application); 10] = [
        ("429", answered(429, ""), Application::NotApplied),
        ("501", answered(501, ""), Application::NotApplied),
        ("503", answered(503, ""), Application::Uncertain),
        (
            "503 generic problem",
            answered(503, "{}"),
            Application::Uncertain,
        ),
        ("400 plain", answered(400, "bad"), Application::Uncertain),
        (
            "400 generic problem",
            answered(400, "{}"),
            Application::Uncertain,
        ),
        (
            "400 notRequest",
            answered(400, not_request),
            Application::NotApplied,
        ),
        (
            "400 notRequest claiming 503",
            answered(
                400,
                r#"{"type":"urn:ietf:params:jmap:error:notRequest","status":503}"#,
            ),
            Application::Uncertain,
        ),
        (
            "400 limit without its name",
            answered(400, r#"{"type":"urn:ietf:params:jmap:error:limit"}"#),
            Application::Uncertain,
        ),
        (
            "wrong-method answer to a write",
            crate::Error::UnexpectedMethodResponse {
                call_id: "c0".into(),
                expected: "Email/set",
                actual: "Email/get".into(),
                write: true,
            },
            Application::Uncertain,
        ),
    ];
    for (name, error, expected) in cases {
        let (_, application) = write_leg_error(error, AccountOperation::DraftUpdate);
        assert_eq!(application, expected, "{name}");
    }
}

/// mixed[html, logo (Content-ID, no disposition), banner (Content-Location
/// only), banner copy (same bytes, another location)].
fn stored_with_resources() -> serde_json::Value {
    let mut stored = stored_with_body();
    let leaf = |id: &str, blob: &str, extra: serde_json::Value| {
        let mut headers = vec![json!({"name": "Content-Type", "value": " image/png"})];
        headers.extend(extra.as_array().unwrap().iter().cloned());
        json!({"partId": id, "blobId": blob, "type": "image/png", "headers": headers})
    };
    let mut logo = leaf(
        "3",
        "logo",
        json!([{"name": "Content-ID", "value": " <logo@x>"}]),
    );
    logo["cid"] = json!("logo@x");
    stored["bodyStructure"] = json!({"type": "multipart/mixed", "headers": [
        {"name": "Content-Type", "value": " multipart/mixed; boundary=\"b\""}
    ], "subParts": [
        {"partId": "2", "blobId": "hblob", "type": "text/html", "headers": [
            {"name": "Content-Type", "value": " text/html; charset=utf-8"}
        ]},
        logo,
        leaf("4", "png", json!([{"name": "Content-Location", "value": " https://x/a.png"}])),
        leaf("5", "png", json!([{"name": "Content-Location", "value": " https://x/b.png"}])),
    ]});
    stored
}

/// The reference a hydration of `stored` would hand out for `part_id`.
fn reference(stored: &serde_json::Value, part_id: &str) -> bifrost_types::AttachmentPart {
    let part = stored["bodyStructure"]["subParts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["partId"] == part_id)
        .unwrap();
    let headers = part["headers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|header| {
            (
                header["name"].as_str().unwrap().to_string(),
                header["value"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    bifrost_types::AttachmentPart::new(
        bifrost_types::ObjectId(handle("d1").0),
        part_id.to_string(),
        part["blobId"].as_str().unwrap().to_string(),
        headers,
    )
}

fn created_parts(server: &DraftServer) -> Vec<serde_json::Value> {
    let sets = server.args("Email/set");
    let create = sets[0]["create"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    create["bodyStructure"]["subParts"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

#[tokio::test]
async fn a_named_inline_resource_is_removed_by_its_reference() {
    let stored = stored_with_resources();
    let server = DraftServer::new(stored.clone());
    let edit = DraftEdit::from(DraftPatch::default()).removing([reference(&stored, "3")]);
    let updated = update_edit(&server, edit).await.unwrap();
    assert!(matches!(updated.original, OriginalDraft::Replaced));
    let blobs = created_parts(&server)
        .iter()
        .map(|part| part["blobId"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(blobs, ["hblob", "png", "png"], "only the logo goes");

    // Of two byte-identical location-only copies, exactly the named one
    // goes, and a full list (which would keep both) applies to the rest.
    let server = DraftServer::new(stored.clone());
    let mut patch = DraftPatch::default();
    patch.attachments_inline = Some(Vec::new());
    let edit = DraftEdit::from(patch).removing([reference(&stored, "4")]);
    let _updated = update_edit(&server, edit).await.unwrap();
    let parts = created_parts(&server);
    assert_eq!(parts.len(), 3, "{parts:?}");
    assert_eq!(parts[2]["header:Content-Location"], " https://x/b.png");
    assert_eq!(parts[1]["blobId"], "logo");
}

#[tokio::test]
async fn a_removal_that_cannot_be_resolved_refuses_before_any_effect() {
    let stored = stored_with_resources();
    let mut other = reference(&stored, "3");
    other = bifrost_types::AttachmentPart::new(
        bifrost_types::ObjectId(handle("d0").0),
        other.part().to_string(),
        other.blob().to_string(),
        other.headers().to_vec(),
    );
    let mut swapped = reference(&stored, "5");
    swapped = bifrost_types::AttachmentPart::new(
        swapped.message().clone(),
        "4".to_string(),
        swapped.blob().to_string(),
        swapped.headers().to_vec(),
    );
    let body = bifrost_types::AttachmentPart::new(
        bifrost_types::ObjectId(handle("d1").0),
        "2".to_string(),
        "hblob".to_string(),
        Vec::new(),
    );
    let gone = bifrost_types::AttachmentPart::new(
        bifrost_types::ObjectId(handle("d1").0),
        "9".to_string(),
        "x".to_string(),
        Vec::new(),
    );
    let cases = [
        ("another message", vec![other]),
        (
            "a byte-identical copy under another location",
            vec![swapped],
        ),
        ("a body leaf", vec![body]),
        ("no part", vec![gone]),
        (
            "one part twice",
            vec![reference(&stored, "3"), reference(&stored, "3")],
        ),
    ];
    for (name, parts) in cases {
        let mut server = DraftServer::new(stored.clone());
        // A staging Email to clean up: the refusal must come first.
        server.stagings = vec!["st1"];
        let mut patch = DraftPatch::default();
        patch.attachments_inline = Some(vec![bifrost_types::AttachmentInline {
            filename: "a.txt".into(),
            mime: "text/plain".into(),
            data: bytes::Bytes::from_static(b"a"),
            inline: false,
            content_id: None,
        }]);
        let error = update_edit(&server, DraftEdit::from(patch).removing(parts))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error.kind(),
                bifrost_types::AccountErrorKind::Unsupported(_)
            ),
            "{name}: {error:?}"
        );
        assert!(
            server.uploads.lock().unwrap().is_empty(),
            "{name}: uploaded"
        );
        assert!(server.args("Email/set").is_empty(), "{name}: wrote");
    }
}

fn patch_with_attachment() -> DraftPatch {
    let mut patch = DraftPatch::default();
    patch.attachments_inline = Some(vec![bifrost_types::AttachmentInline {
        filename: "a.txt".into(),
        mime: "text/plain".into(),
        data: bytes::Bytes::from_static(b"a"),
        inline: false,
        content_id: None,
    }]);
    patch
}

#[tokio::test]
async fn draft_attachment_preflight_refuses_before_cleanup_or_upload() {
    for (handle, expected) in [
        (
            "malformed".to_string(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed),
        ),
        (
            super::super::body::encode_attachment_handle("departed", "blob", None),
            bifrost_types::AccountErrorKind::NotFound(bifrost_types::ResourceKind::Account),
        ),
    ] {
        let mut server = DraftServer::new(stored_with_body());
        server.stagings = vec!["st1"];
        let mut patch = patch_with_attachment();
        patch.attachments_uploaded = Some(vec![bifrost_types::AttachmentHandle(handle)]);
        let error = update(&server, patch).await.unwrap_err();
        assert_eq!(error.kind(), &expected);
        assert!(server.args("Email/set").is_empty());
        assert!(server.uploads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn header_edit_needs_source_blob_before_staging_cleanup() {
    for blob in [None, Some("")] {
        let mut stored = stored_header_only();
        if let Some(blob) = blob {
            stored["blobId"] = json!(blob);
        } else {
            stored.as_object_mut().unwrap().remove("blobId");
        }
        let mut server = DraftServer::new(stored);
        server.stagings = vec!["st1"];
        let error = update(&server, subject_only()).await.unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Unsupported(
                bifrost_types::AccountOperation::DraftUpdate
            )
        );
        assert!(server.args("Email/set").is_empty());
        assert_eq!(server.downloads.load(Ordering::SeqCst), 0);
        assert!(server.uploads.lock().unwrap().is_empty());
        assert!(server.args("Email/import").is_empty());
    }
}

#[tokio::test]
async fn draft_attachment_upload_is_reused_after_staging_cleanup_moves_state() {
    let mut server = DraftServer::new(stored_with_body());
    server.stagings = vec!["st1"];
    let updated = update(&server, patch_with_attachment()).await.unwrap();
    assert!(matches!(updated.original, OriginalDraft::Replaced));

    let writes = server.args("Email/set");
    assert_eq!(writes[0]["destroy"], json!(["st1"]));
    assert_eq!(writes[1]["ifInState"], "s1");
    assert_eq!(writes[2]["ifInState"], "s-after-cleanup");
    assert_eq!(writes[1]["create"], writes[2]["create"]);
    assert_eq!(server.args("Email/get").len(), 2);
    assert_eq!(*server.uploads.lock().unwrap(), vec![b"a".to_vec()]);
}
