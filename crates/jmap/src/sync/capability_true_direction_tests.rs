//! The capability mirror's true direction: a `true` flag must reach the wire.
//!
//! `capability_contract_tests.rs` proves the false direction on a hand-built
//! account. That fixture cannot see the coupling this module exists for: the
//! flags and the registry families both come from ONE discovery, and a door
//! gates on the family while the snapshot reports the flag. So every account
//! here is opened through `JmapAccountFactory::with_net` over a scripted
//! server, and every flag of `PimMethodSupport` is classified by an
//! exhaustive destructure: a new flag does not compile until it is either
//! driven or named as false with its reason.
//!
//! A driven method runs against a strict, ordered plan. Each planned call
//! names its door (a JMAP method, or the upload or download URL) and the
//! account it must address; the prerequisites the door needs answer with
//! real rows, and the milestone - the call that does the work the flag
//! advertises - answers `forbidden` (HTTP 403 at a blob door). A call
//! outside the plan, a call addressed to the wrong account, or a plan left
//! unconsumed fails the driver, and so does any result but
//! `Authorization(PermissionDenied)`. `forbidden` is the stop because it
//! terminates deterministically: it neither retries (`serverFail`) nor
//! rediscovers (`unknownMethod`) nor maps to `Unsupported`
//! (`unsupportedFilter`).
//!
//! Admission is what is proven, plus the fields that carry a flag's meaning
//! where the flag is about a field (`origination_date` is `sentAt`,
//! `scheduled_send` is the `holduntil` envelope parameter). The later
//! legs of each door are the per-method wire tests' business.
//!
//! The scripted net refuses every upgrade dial and records it, so the push
//! lane is polled to its outcome without a socket: reaching the dial with
//! the session's WebSocket origin is its milestone.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use bifrost_net::test_support::ScriptedDispatch;
#[cfg(any(feature = "contacts", feature = "calendars"))]
use bifrost_types::AccountConveniences as _;
use bifrost_types::{
    AccountError, AccountErrorKind, AccountFactory as _, Address, ContainerId, ContainerKind,
    DraftHandle, DraftPatch, HydrationProjection, Importance, MutationTarget, ObjectId,
    PimMethodSupport, SearchRequest, SendRequest, SyncEvent, ThreadId,
};
use futures::StreamExt as _;
use serde_json::{Value, json};

const PRIMARY: &str = "primary";
const SHARED: &str = "shared";
const QUOTA: &str = "quota-acct";
const SIEVE: &str = "sieve-acct";
const CONTACTS: &str = "contacts-acct";
const CALENDARS: &str = "cal-acct";
const SENDER: &str = "sender-acct";

/// An id of the primary account as every door mints it.
fn pq(native: &str) -> String {
    crate::sync::foreign::encode_object(PRIMARY, native)
}

/// Thirty days: wide enough that a send scheduled a day out is inside the
/// window whatever the wall clock says.
const MAX_DELAYED_SEND: u64 = 30 * 24 * 3600;

/// How the scripted server answers one planned call.
#[derive(Clone, Debug)]
enum Reply {
    /// A method response with these arguments (`accountId` is filled in).
    Ok(Value),
    /// Read back the intent written on the Inbox Email before withdrawal.
    CancelIntentReadback,
    /// The milestone: a method-level `forbidden`, or an HTTP 403 at a blob
    /// door.
    Forbidden,
}

/// One planned call: its door, the account it must address, the answer.
#[derive(Clone, Debug)]
struct Step {
    door: &'static str,
    account: &'static str,
    reply: Reply,
}

fn ok(door: &'static str, account: &'static str, args: Value) -> Step {
    Step {
        door,
        account,
        reply: Reply::Ok(args),
    }
}

fn forbidden(door: &'static str, account: &'static str) -> Step {
    Step {
        door,
        account,
        reply: Reply::Forbidden,
    }
}

/// One call the server saw: its door and its arguments (the request body
/// for an upload, the URL path for a download).
#[derive(Clone, Debug)]
struct Seen {
    door: String,
    account: String,
    args: Value,
    /// Which HTTP request carried the call, so a batch can be told apart
    /// from the same calls sent one per request.
    request: usize,
}

#[derive(Default)]
struct WireState {
    /// `None` while the account opens: the open probes are answered by
    /// `open_answer`, which is not under test here.
    plan: Option<VecDeque<Step>>,
    seen: Vec<Seen>,
    problems: Vec<String>,
    requests: usize,
}

#[derive(Clone)]
struct Wire(Arc<Mutex<WireState>>);

impl Wire {
    fn arm(&self, steps: Vec<Step>) {
        let mut state = self.0.lock().unwrap();
        state.plan = Some(steps.into());
        state.seen.clear();
        state.problems.clear();
    }

    /// The calls this driver made, and every way it strayed from its plan.
    fn take(&self) -> (Vec<Seen>, Vec<String>) {
        let mut state = self.0.lock().unwrap();
        let mut problems = std::mem::take(&mut state.problems);
        if let Some(rest) = state.plan.as_ref()
            && !rest.is_empty()
        {
            problems.push(format!("plan left unconsumed: {rest:?}"));
        }
        state.plan = Some(VecDeque::new());
        (std::mem::take(&mut state.seen), problems)
    }

    /// Number one HTTP request.
    fn begin_request(&self) -> usize {
        let mut state = self.0.lock().unwrap();
        state.requests += 1;
        state.requests
    }

    /// A session fetch: part of opening, and a stray rediscovery once a
    /// driver is armed.
    fn session_fetch(&self) {
        let mut state = self.0.lock().unwrap();
        if state.plan.is_some() {
            state.problems.push("unplanned session refetch".to_string());
        }
    }

    /// Consume the next planned step for a call at `door` on `account`.
    /// A mismatch is recorded and answered `forbidden`, so the driver
    /// reports it instead of the server panicking inside the transport.
    fn next(&self, door: &str, account: &str, args: Value, request: usize) -> Reply {
        let mut state = self.0.lock().unwrap();
        state.seen.push(Seen {
            door: door.to_owned(),
            account: account.to_owned(),
            args: args.clone(),
            request,
        });
        let Some(plan) = state.plan.as_mut() else {
            return open_answer(door);
        };
        match plan.pop_front() {
            Some(step) if step.door == door && step.account == account => match step.reply {
                Reply::CancelIntentReadback => {
                    let mut row = email_row("m1");
                    row["keywords"] = json!(cancel_intent_keywords(&state.seen));
                    Reply::Ok(json!({"list": [row], "notFound": [], "state": "e1"}))
                }
                reply => reply,
            },
            Some(step) => {
                let problem = format!(
                    "expected {} on {}, got {door} on {account}: {args}",
                    step.door, step.account
                );
                state.problems.push(problem);
                Reply::Forbidden
            }
            None => {
                state
                    .problems
                    .push(format!("unplanned {door} on {account}: {args}"));
                Reply::Forbidden
            }
        }
    }
}

/// The open sequence's probes: empty state reads on every mail account.
/// Anything else it asks (a principal lookup) is refused; open tolerates it.
fn open_answer(door: &str) -> Reply {
    match door {
        "Email/get" | "Mailbox/get" => Reply::Ok(json!({"list": [], "notFound": []})),
        _ => Reply::Forbidden,
    }
}

fn method_response(name: &str, account: &str, call_id: &Value, reply: Reply) -> Value {
    match reply {
        Reply::Ok(mut args) => {
            let object = args.as_object_mut().expect("reply arguments are an object");
            object.entry("accountId").or_insert_with(|| json!(account));
            object
                .entry("state")
                .or_insert_with(|| json!(format!("{name}-state")));
            json!([name, args, call_id])
        }
        Reply::Forbidden => json!(["error", {"type": "forbidden"}, call_id]),
        Reply::CancelIntentReadback => unreachable!("resolved by the scripted wire"),
    }
}

/// Which optional families the session advertises. Every switch is on in
/// the full fixture; an independence test turns one off.
#[derive(Clone, Copy)]
struct Families {
    primary_submission: bool,
    max_delayed_send: u64,
    shared_submission: bool,
}

impl Families {
    const ALL: Self = Self {
        primary_submission: true,
        max_delayed_send: MAX_DELAYED_SEND,
        shared_submission: true,
    };
}

fn session_doc(families: Families) -> Value {
    let submission =
        json!({"maxDelayedSend": families.max_delayed_send, "submissionExtensions": {}});
    // Contacts and calendars are advertised in every sweep, so a build with
    // the family compiled out is proven to keep it off despite the session.
    let capabilities = json!({
        "urn:ietf:params:jmap:core": {
            "maxSizeUpload": 100_000, "maxConcurrentUpload": 2,
            "maxSizeRequest": 100_000, "maxConcurrentRequests": 4,
            "maxCallsInRequest": 16, "maxObjectsInGet": 256,
            "maxObjectsInSet": 256, "collationAlgorithms": []
        },
        "urn:ietf:params:jmap:mail": {},
        "urn:ietf:params:jmap:submission": {},
        "urn:ietf:params:jmap:vacationresponse": {},
        "urn:ietf:params:jmap:quota": {},
        "urn:ietf:params:jmap:sieve": {},
        "urn:ietf:params:jmap:contacts": {},
        "urn:ietf:params:jmap:calendars": {},
        "urn:ietf:params:jmap:websocket": {"url": "wss://push.jmap.test/ws", "supportsPush": true}
    });
    let mut primary_caps = json!({
        "urn:ietf:params:jmap:mail": {},
        "urn:ietf:params:jmap:vacationresponse": {}
    });
    let mut primary_accounts = json!({
        "urn:ietf:params:jmap:mail": PRIMARY,
        "urn:ietf:params:jmap:vacationresponse": PRIMARY,
        "urn:ietf:params:jmap:quota": QUOTA,
        "urn:ietf:params:jmap:sieve": SIEVE,
        "urn:ietf:params:jmap:contacts": CONTACTS,
        "urn:ietf:params:jmap:calendars": CALENDARS
    });
    if families.primary_submission {
        primary_caps["urn:ietf:params:jmap:submission"] = submission.clone();
        primary_accounts["urn:ietf:params:jmap:submission"] = json!(PRIMARY);
    }
    let mut shared_caps = json!({"urn:ietf:params:jmap:mail": {}});
    if families.shared_submission {
        shared_caps["urn:ietf:params:jmap:submission"] = submission;
    }
    let accounts = json!({
        PRIMARY: {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                  "accountCapabilities": primary_caps},
        SHARED: {"name": "Shared", "isPersonal": false, "isReadOnly": false,
                 "accountCapabilities": shared_caps},
        QUOTA: {"name": "Quota", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:quota": {}}},
        SIEVE: {"name": "Sieve", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:sieve": {}}},
        CONTACTS: {"name": "Contacts", "isPersonal": true, "isReadOnly": false,
                   "accountCapabilities": {"urn:ietf:params:jmap:contacts": {}}},
        CALENDARS: {"name": "Calendars", "isPersonal": true, "isReadOnly": false,
                    "accountCapabilities": {"urn:ietf:params:jmap:calendars": {}}},
        // Serves Submission without Mail, and is no family primary: it can
        // only be reached through a handle it minted.
        SENDER: {"name": "Sender", "isPersonal": true, "isReadOnly": false,
                 "accountCapabilities": {"urn:ietf:params:jmap:submission":
                    {"maxDelayedSend": 3600, "submissionExtensions": {}}}}
    });
    json!({
        "capabilities": capabilities,
        "accounts": accounts,
        "primaryAccounts": primary_accounts,
        "username": "user@example.test",
        "apiUrl": "https://jmap.test/jmap/api",
        "downloadUrl": "https://jmap.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://jmap.test/upload/{accountId}",
        "eventSourceUrl": "https://jmap.test/eventsource",
        "state": "session-1"
    })
}

struct Opened {
    account: Arc<dyn bifrost_types::Account>,
    wire: Wire,
    script: Arc<ScriptedDispatch>,
}

async fn open(families: Families) -> Opened {
    let wire = Wire(Arc::new(Mutex::new(WireState::default())));
    let session = session_doc(families);
    let server_wire = wire.clone();
    let script = crate::test_wire::server(move |request| {
        let path = request.url.path();
        let number = server_wire.begin_request();
        if request.method == reqwest::Method::GET && path == "/.well-known/jmap" {
            server_wire.session_fetch();
            return crate::test_wire::ok_json(&session);
        }
        // Blob doors are matched by verb as well as path: a GET to the
        // upload URL or a POST to a download URL is not that door.
        if request.method == reqwest::Method::POST
            && let Some(rest) = path.strip_prefix("/upload/")
            && !crate::test_wire::is_api(request)
        {
            let account = rest.trim_end_matches('/');
            let body = String::from_utf8_lossy(&crate::test_wire::body_bytes(request)).into_owned();
            return match server_wire.next("upload", account, json!(body), number) {
                Reply::Ok(args) => crate::test_wire::ok_json(&args),
                Reply::Forbidden => crate::test_wire::status(403),
                Reply::CancelIntentReadback => unreachable!("resolved by the scripted wire"),
            };
        }
        if request.method == reqwest::Method::GET
            && let Some(rest) = path.strip_prefix("/download/")
        {
            let account = rest.split('/').next().unwrap_or_default().to_owned();
            return match server_wire.next("download", &account, json!(path), number) {
                Reply::Ok(args) => crate::test_wire::ok(args.to_string()),
                Reply::Forbidden => crate::test_wire::status(403),
                Reply::CancelIntentReadback => unreachable!("resolved by the scripted wire"),
            };
        }
        if !crate::test_wire::is_api(request) || path != "/jmap/api" {
            return crate::test_wire::unexpected(request);
        }
        let body = crate::test_wire::body_json(request);
        let responses = body["methodCalls"]
            .as_array()
            .expect("method calls")
            .iter()
            .map(|call| {
                let name = call[0].as_str().expect("method name");
                let account = call[1]["accountId"].as_str().unwrap_or_default();
                let reply = server_wire.next(name, account, call[1].clone(), number);
                method_response(name, account, &call[2], reply)
            })
            .collect::<Vec<_>>();
        crate::test_wire::ok_json(&json!({
            "sessionState": "session-1",
            "methodResponses": responses
        }))
    });
    // No proxy, whatever the environment says, so the recorded dial is the
    // WebSocket origin itself.
    let mut config = bifrost_net::NetConfig::new();
    config.proxy = Some(bifrost_net::proxy::ProxyConfig::new());
    let factory = super::factory::JmapAccountFactory::builder(
        "https://jmap.test",
        super::factory::JmapCredentials::Basic {
            // An address, so the account knows the signed-in user's own
            // calendar address without a principal lookup.
            username: "user@example.test".to_owned(),
            password: "secret".into(),
        },
    )
    .with_net(bifrost_net::test_support::scripted_net(&script, config))
    .default_retry(bifrost_net::RetryPolicy::disabled())
    .build();
    let opened = factory
        .open(bifrost_types::AccountId("true-direction".to_owned()))
        .await
        .expect("the account opens over the scripted net");
    assert!(
        opened.skipped_scopes.is_empty(),
        "every fixture account seeds: {:?}",
        opened.skipped_scopes
    );
    wire.arm(Vec::new());
    let _ = wire.take();
    Opened {
        account: opened.account,
        wire,
        script,
    }
}

/// Every driver's failures, collected so one run reports them all.
#[derive(Default)]
struct Report(Vec<String>);

impl Report {
    /// Judge one driven call: its plan was followed exactly and its result
    /// is the milestone's refusal, not a local `Unsupported`.
    fn judge<T: std::fmt::Debug>(
        &mut self,
        flag: &str,
        wire: &Wire,
        result: Result<T, AccountError>,
    ) -> Vec<Seen> {
        let (seen, problems) = wire.take();
        for problem in problems {
            self.0.push(format!("{flag}: {problem}"));
        }
        match result {
            Err(error)
                if error.kind()
                    == &AccountErrorKind::Authorization(
                        bifrost_types::AccessErrorKind::PermissionDenied,
                    ) => {}
            Err(error) => self.0.push(format!(
                "{flag}: expected the milestone's forbidden, got {:?}: {error:?}",
                error.kind()
            )),
            Ok(value) => self.0.push(format!(
                "{flag}: expected the milestone's forbidden, got Ok({value:?})"
            )),
        }
        seen
    }

    fn check(&mut self, flag: &str, holds: bool, what: impl std::fmt::Display) {
        if !holds {
            self.0.push(format!("{flag}: {what}"));
        }
    }

    fn finish(self) {
        assert!(
            self.0.is_empty(),
            "true-direction failures:\n{}",
            self.0.join("\n")
        );
    }
}

/// The last call at `door`, for field assertions on what a milestone sent.
fn last<'a>(seen: &'a [Seen], door: &str) -> Option<&'a Seen> {
    seen.iter().rfind(|call| call.door == door)
}

fn target() -> MutationTarget {
    MutationTarget::Message(ObjectId(pq("m1")))
}

fn email_row(id: &str) -> Value {
    json!({"id": id, "threadId": "t1", "blobId": format!("blob-{id}"),
           "mailboxIds": {"inbox": true}, "keywords": {}, "size": 10})
}

fn mailbox_rows() -> Value {
    json!([
        {"id": "inbox", "name": "Inbox", "role": "inbox", "parentId": null},
        {"id": "drafts", "name": "Drafts", "role": "drafts", "parentId": null},
        {"id": "sent", "name": "Sent", "role": "sent", "parentId": null},
        {"id": "trash", "name": "Trash", "role": "trash", "parentId": null}
    ])
}

fn mailboxes(account: &'static str) -> Step {
    ok(
        "Mailbox/get",
        account,
        json!({"list": mailbox_rows(), "notFound": []}),
    )
}

fn identity_rows(email: &str) -> Value {
    json!([{"id": "ident-1", "name": "User", "email": email, "mayDelete": true}])
}

fn recipient() -> Vec<Address> {
    vec![Address::bare("rcpt@example.test")]
}

/// Midnight UTC two days out: always in the future and inside the delayed
/// send window, and whole-second so its wire form is known exactly.
fn far_future() -> (std::time::SystemTime, String) {
    let today = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 86_400;
    let days = today + 2;
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(days * 86_400);
    let (year, month, day) = civil_from_days(days);
    (at, format!("{year:04}-{month:02}-{day:02}T00:00:00Z"))
}

/// Days since 1970-01-01 to a proleptic Gregorian date (Hinnant's
/// `civil_from_days`).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

/// The send batch: `Email/set` creating one Email and `EmailSubmission/set`
/// submitting it, in ONE request, the submission naming that creation by its
/// creation id (`"emailId": "#<id>"`, RFC 8620 s5.3), never a nested
/// `#emailId` result reference. Returns the submission create.
fn check_send_batch(report: &mut Report, flag: &str, seen: &[Seen]) -> Value {
    let email = last(seen, "Email/set");
    let submission = last(seen, "EmailSubmission/set");
    let create = submission
        .and_then(|call| call.args["create"].as_object())
        .and_then(|create| create.values().next())
        .cloned()
        .unwrap_or(Value::Null);
    let linked = match (email, submission) {
        (Some(email), Some(submission)) => {
            let created = email.args["create"]
                .as_object()
                .and_then(|create| create.keys().next().cloned());
            email.request == submission.request
                && email.account == submission.account
                && create.get("#emailId").is_none()
                && created.is_some_and(|created| create["emailId"] == json!(format!("#{created}")))
        }
        _ => false,
    };
    report.check(
        flag,
        linked,
        format!("the submission must submit the Email this request creates: {seen:?}"),
    );
    create
}

/// A Mail owner records the cancel intent under the Email state before
/// withdrawing the submission under its own state.
fn cancel_plan(account: &'static str, withdrawal: Step) -> Vec<Step> {
    vec![
        ok(
            "EmailSubmission/get",
            account,
            json!({"list": [{"id": "sub-1", "emailId": "m1", "undoStatus": "pending"}],
                   "notFound": []}),
        ),
        ok(
            "Email/get",
            account,
            json!({"list": [email_row("m1")], "notFound": [], "state": "e0"}),
        ),
        ok(
            "Email/set",
            account,
            json!({"oldState": "e0", "newState": "e1", "updated": {"m1": null}}),
        ),
        withdrawal,
    ]
}

fn cancel_intent_keywords(seen: &[Seen]) -> std::collections::BTreeMap<&str, &Value> {
    seen.iter()
        .find(|call| call.door == "Email/set")
        .and_then(|call| call.args["update"]["m1"].as_object())
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| Some((key.strip_prefix("keywords/")?, value)))
        .collect()
}

fn check_filed_cancel(report: &mut Report, flag: &str, seen: &[Seen]) {
    check_cancels(report, flag, seen);
    let intent = cancel_intent_keywords(seen);
    report.check(
        flag,
        seen.get(2).zip(seen.get(3)).is_some_and(|(claim, cancel)| {
            claim.args["ifInState"] == "e0"
                && claim.args["update"]["m1"]
                    .as_object()
                    .is_some_and(|patch| patch.len() == 2)
                && claim.request < cancel.request
                && cancel.args["ifInState"] == "EmailSubmission/get-state"
                && cancel.args.get("onSuccessUpdateEmail").is_none()
        }) && intent.len() == 2
            && intent.get("$bifrost-rescheduling") == Some(&&json!(true))
            && intent.iter().any(|(key, value)| {
                key.starts_with("$bifrost-cancelling-") && **value == json!(true)
            }),
        format!("must persist the exact-state cancel intent before guarded withdrawal: {seen:?}"),
    );
}

fn check_cancels(report: &mut Report, flag: &str, seen: &[Seen]) {
    report.check(
        flag,
        last(seen, "EmailSubmission/set")
            .is_some_and(|call| call.args["update"]["sub-1"]["undoStatus"] == json!("canceled")),
        format!("EmailSubmission/set must cancel sub-1: {seen:?}"),
    );
}

#[tokio::test]
async fn every_true_pim_flag_reaches_its_milestone() {
    let Opened {
        account,
        wire,
        script,
    } = open(Families::ALL).await;
    let caps = account.capabilities().clone();
    let mut report = Report::default();

    // Exhaustive: a new flag fails to compile here until it is classified.
    let PimMethodSupport {
        category_definitions,
        message_reactions,
        add_to_container,
        remove_from_container,
        set_keyword,
        set_label_membership,
        set_category,
        set_extended_property,
        set_importance,
        set_is_read,
        send_message,
        attachment_upload,
        host_attachment,
        draft_create,
        draft_update,
        draft_discard,
        draft_send,
        scheduled_send,
        scheduled_draft_send,
        send_as,
        origination_date,
        caller_message_id,
        search,
        search_messages,
        containers_list,
        container_create,
        container_rename,
        container_move,
        container_delete,
        identities_list,
        identity_update,
        vacation_get,
        vacation_set,
        quota_get,
        thread_hydrate,
        message_hydrate,
        open_raw_rfc822,
        filters_list,
        filter_create,
        filter_update,
        filter_delete,
        filter_validate,
        address_books_list,
        contacts_list,
        contact_get,
        contact_create,
        contact_update,
        contact_delete,
        contact_search,
        contact_autocomplete,
        directory_search,
        directory_enumerate,
        directory_groups_list,
        directory_group_expand,
        calendars_list,
        events_in_range,
        event_get,
        event_create,
        event_update,
        event_delete,
        event_rsvp,
        event_search,
        event_autocomplete,
    } = caps.pim_methods;

    // False on every JMAP account, each with its reason. The false direction
    // (`capability_contract_tests.rs`) proves they refuse.
    for (flag, on) in [
        // Outlook master categories and Exchange reactions: Graph only.
        ("category_definitions", category_definitions),
        ("message_reactions", message_reactions),
        // JMAP labels are keywords and mailbox membership; no label,
        // category or extended-property primitive.
        ("set_label_membership", set_label_membership),
        ("set_category", set_category),
        ("set_extended_property", set_extended_property),
        // Drive and OneDrive hosting: Gmail and Graph only.
        ("host_attachment", host_attachment),
        // No JMAP directory surface is modelled.
        ("directory_search", directory_search),
        ("directory_enumerate", directory_enumerate),
        ("directory_groups_list", directory_groups_list),
        ("directory_group_expand", directory_group_expand),
    ] {
        report.check(
            flag,
            !on,
            "is false on every JMAP account, so it is not driven here",
        );
    }

    // Every other flag must be true on the fixture that advertises every
    // family, so a derivation regression fails here instead of silently
    // shrinking the set of driven methods. Contacts and calendars only where
    // their feature is compiled.
    let mut always = vec![
        ("add_to_container", add_to_container),
        ("remove_from_container", remove_from_container),
        ("set_keyword", set_keyword),
        ("set_importance", set_importance),
        ("set_is_read", set_is_read),
        ("send_message", send_message),
        ("attachment_upload", attachment_upload),
        ("draft_create", draft_create),
        ("draft_update", draft_update),
        ("draft_discard", draft_discard),
        ("draft_send", draft_send),
        ("scheduled_send", scheduled_send),
        ("scheduled_draft_send", scheduled_draft_send),
        ("send_as", send_as),
        ("origination_date", origination_date),
        ("caller_message_id", caller_message_id),
        ("search", search),
        ("search_messages", search_messages),
        ("containers_list", containers_list),
        ("container_create", container_create),
        ("container_rename", container_rename),
        ("container_move", container_move),
        ("container_delete", container_delete),
        ("identities_list", identities_list),
        ("identity_update", identity_update),
        ("vacation_get", vacation_get),
        ("vacation_set", vacation_set),
        ("quota_get", quota_get),
        ("thread_hydrate", thread_hydrate),
        ("message_hydrate", message_hydrate),
        ("open_raw_rfc822", open_raw_rfc822),
        ("filters_list", filters_list),
        ("filter_create", filter_create),
        ("filter_update", filter_update),
        ("filter_delete", filter_delete),
        ("filter_validate", filter_validate),
    ];
    let contacts = [
        ("address_books_list", address_books_list),
        ("contacts_list", contacts_list),
        ("contact_get", contact_get),
        ("contact_create", contact_create),
        ("contact_update", contact_update),
        ("contact_delete", contact_delete),
        ("contact_search", contact_search),
        ("contact_autocomplete", contact_autocomplete),
    ];
    let calendars = [
        ("calendars_list", calendars_list),
        ("events_in_range", events_in_range),
        ("event_get", event_get),
        ("event_create", event_create),
        ("event_update", event_update),
        ("event_delete", event_delete),
        ("event_rsvp", event_rsvp),
        ("event_search", event_search),
        ("event_autocomplete", event_autocomplete),
    ];
    for (flag, on) in contacts {
        if cfg!(feature = "contacts") {
            always.push((flag, on));
        } else {
            report.check(flag, !on, "contacts are compiled out, so the flag is false");
        }
    }
    for (flag, on) in calendars {
        if cfg!(feature = "calendars") {
            always.push((flag, on));
        } else {
            report.check(
                flag,
                !on,
                "calendars are compiled out, so the flag is false",
            );
        }
    }
    for (flag, on) in always {
        report.check(flag, on, "is advertised by the fixture session but false");
    }

    mail_mutation(&*account, &wire, &mut report).await;
    composition(&*account, &wire, &mut report).await;
    mail_reads(&*account, &wire, &mut report).await;
    settings(&*account, &wire, &mut report).await;
    filters(&*account, &wire, &mut report).await;
    #[cfg(feature = "contacts")]
    contact_doors(&*account, &wire, &mut report).await;
    #[cfg(feature = "calendars")]
    calendar_doors(&*account, &wire, &mut report).await;
    push_lane(&*account, &script, &mut report).await;

    report.finish();
}

async fn mail_mutation(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    let membership_plan = || {
        vec![
            ok(
                "Email/get",
                PRIMARY,
                json!({"list": [email_row("m1")], "notFound": []}),
            ),
            ok(
                "EmailSubmission/query",
                PRIMARY,
                json!({"queryState": "queue", "canCalculateChanges": false, "position": 0,
                    "ids": [], "total": 0}),
            ),
            ok(
                "EmailSubmission/get",
                PRIMARY,
                json!({"list": [], "notFound": []}),
            ),
            forbidden("Email/set", PRIMARY),
        ]
    };
    wire.arm(membership_plan());
    let seen = report.judge(
        "add_to_container",
        wire,
        account
            .add_to_container(target(), ContainerId(pq("inbox")))
            .await,
    );
    report.check(
        "add_to_container",
        last(&seen, "Email/set")
            .is_some_and(|call| call.args["update"]["m1"]["mailboxIds/inbox"] == json!(true)),
        format!("Email/set must add the membership: {seen:?}"),
    );

    wire.arm(membership_plan());
    let seen = report.judge(
        "remove_from_container",
        wire,
        account
            .remove_from_container(target(), ContainerId(pq("inbox")))
            .await,
    );
    report.check(
        "remove_from_container",
        last(&seen, "Email/set").is_some_and(|call| {
            call.args["update"]["m1"].get("mailboxIds/inbox") == Some(&Value::Null)
        }),
        format!("Email/set must drop the membership: {seen:?}"),
    );

    wire.arm(vec![forbidden("Email/set", PRIMARY)]);
    let seen = report.judge(
        "set_keyword",
        wire,
        account.set_keyword(target(), "$flagged".into(), true).await,
    );
    report.check(
        "set_keyword",
        last(&seen, "Email/set")
            .is_some_and(|call| call.args["update"]["m1"]["keywords/$flagged"] == json!(true)),
        format!("Email/set must set the keyword: {seen:?}"),
    );

    wire.arm(vec![forbidden("Email/set", PRIMARY)]);
    let seen = report.judge(
        "set_importance",
        wire,
        account.set_importance(target(), Importance::High).await,
    );
    report.check(
        "set_importance",
        last(&seen, "Email/set")
            .is_some_and(|call| call.args["update"]["m1"]["keywords/$important"] == json!(true)),
        format!("Email/set must set $important: {seen:?}"),
    );

    wire.arm(vec![forbidden("Email/set", PRIMARY)]);
    let seen = report.judge(
        "set_is_read",
        wire,
        account.set_is_read(target(), true).await,
    );
    report.check(
        "set_is_read",
        last(&seen, "Email/set")
            .is_some_and(|call| call.args["update"]["m1"]["keywords/$seen"] == json!(true)),
        format!("Email/set must set $seen: {seen:?}"),
    );

    // Containers.
    wire.arm(vec![forbidden("Mailbox/get", PRIMARY)]);
    report.judge("containers_list", wire, account.containers_list().await);

    wire.arm(vec![forbidden("Mailbox/set", PRIMARY)]);
    let seen = report.judge(
        "container_create",
        wire,
        account
            .container_create(ContainerKind::Folder, "New".to_string(), None, None)
            .await,
    );
    report.check(
        "container_create",
        last(&seen, "Mailbox/set").is_some_and(|call| call.args["create"].is_object()),
        format!("Mailbox/set must create: {seen:?}"),
    );

    wire.arm(vec![forbidden("Mailbox/set", PRIMARY)]);
    let seen = report.judge(
        "container_rename",
        wire,
        account
            .container_rename(ContainerId(pq("inbox")), "Renamed".to_string(), None)
            .await,
    );
    report.check(
        "container_rename",
        last(&seen, "Mailbox/set")
            .is_some_and(|call| call.args["update"]["inbox"]["name"] == json!("Renamed")),
        format!("Mailbox/set must rename: {seen:?}"),
    );

    wire.arm(vec![forbidden("Mailbox/set", PRIMARY)]);
    let seen = report.judge(
        "container_move",
        wire,
        account
            .container_move(ContainerId(pq("drafts")), Some(ContainerId(pq("inbox"))))
            .await,
    );
    report.check(
        "container_move",
        last(&seen, "Mailbox/set")
            .is_some_and(|call| call.args["update"]["drafts"]["parentId"] == json!("inbox")),
        format!("Mailbox/set must reparent: {seen:?}"),
    );

    wire.arm(vec![forbidden("Mailbox/set", PRIMARY)]);
    let seen = report.judge(
        "container_delete",
        wire,
        account.container_delete(ContainerId(pq("drafts"))).await,
    );
    report.check(
        "container_delete",
        last(&seen, "Mailbox/set").is_some_and(|call| call.args["destroy"] == json!(["drafts"])),
        format!("Mailbox/set must destroy: {seen:?}"),
    );
}

async fn composition(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    // Ordinary send, carrying an origination date: one batch of Email/set
    // and EmailSubmission/set, both forbidden.
    let mut request = SendRequest::default();
    request.to = recipient();
    request.subject = Some("s".to_string());
    request.body_text = Some("b".to_string());
    request.origination_date =
        Some(std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000));
    request.message_id = Some("<chosen.1@example.test>".to_string());
    // Two identities, the alias listed first: the account's own address
    // (the configured username) selects the user's identity as the default.
    wire.arm(vec![
        ok(
            "Identity/get",
            PRIMARY,
            json!({"list": [
                {"id": "ident-0", "name": "Alias", "email": "alias@example.test"},
                {"id": "ident-1", "name": "User", "email": "user@example.test"}
            ], "notFound": []}),
        ),
        mailboxes(PRIMARY),
        forbidden("Email/set", PRIMARY),
        forbidden("EmailSubmission/set", PRIMARY),
    ]);
    let seen = report.judge("send_message", wire, account.send_message(request).await);
    report.check(
        "origination_date",
        last(&seen, "Email/set").is_some_and(|call| {
            call.args["create"]
                .as_object()
                .and_then(|create| create.values().next())
                .is_some_and(|email| email["sentAt"] == json!("2023-11-14T22:13:20Z"))
        }),
        format!("the Email create must carry sentAt: {seen:?}"),
    );
    report.check(
        "caller_message_id",
        last(&seen, "Email/set").is_some_and(|call| {
            call.args["create"]
                .as_object()
                .and_then(|create| create.values().next())
                .is_some_and(|email| email["messageId"] == json!(["chosen.1@example.test"]))
        }),
        format!("the Email create must carry the caller's messageId: {seen:?}"),
    );
    let submission = check_send_batch(report, "send_message", &seen);
    report.check(
        "send_message",
        submission["identityId"] == json!("ident-1"),
        format!("the default identity must be the user's own: {submission}"),
    );

    // Scheduled send: the same batch, held until the requested instant.
    let (at, at_wire) = far_future();
    let mut request = SendRequest::default();
    request.to = recipient();
    request.subject = Some("s".to_string());
    request.body_text = Some("b".to_string());
    request.from = Some(Address::bare("user@example.test"));
    request.scheduled = Some(at);
    wire.arm(vec![
        ok(
            "Identity/get",
            PRIMARY,
            json!({"list": identity_rows("user@example.test"), "notFound": []}),
        ),
        mailboxes(PRIMARY),
        forbidden("Email/set", PRIMARY),
        forbidden("EmailSubmission/set", PRIMARY),
    ]);
    let seen = report.judge("scheduled_send", wire, account.send_message(request).await);
    let submission = check_send_batch(report, "scheduled_send", &seen);
    report.check(
        "scheduled_send",
        submission["envelope"]["mailFrom"]["parameters"]["holduntil"] == json!(at_wire),
        format!("the submission must hold until {at_wire}: {submission}"),
    );

    wire.arm(cancel_plan(
        PRIMARY,
        forbidden("EmailSubmission/set", PRIMARY),
    ));
    let seen = report.judge(
        "scheduled_send (cancel)",
        wire,
        account
            .cancel_scheduled_send(bifrost_types::ScheduledSendHandle(
                crate::sync::foreign::encode_object(PRIMARY, "sub-1"),
            ))
            .await,
    );
    check_filed_cancel(report, "scheduled_send (cancel)", &seen);

    // Reschedule reads the submission it replaces, confirms its Email,
    // claims the (not held) Email, then cancels it. The refused cancel
    // re-reads the row (still pending) and the Email to release its claim;
    // this scripted Email shows no claim, so nothing more is written.
    let pending_row = json!({"list": [{"id": "sub-1", "identityId": "ident-1", "emailId": "m1",
        "threadId": "t1", "undoStatus": "pending",
        "sendAt": "2030-01-01T00:00:00Z",
        "envelope": {"mailFrom": {"email": "user@example.test", "parameters": null},
                     "rcptTo": [{"email": "rcpt@example.test", "parameters": null}]}}],
           "notFound": []});
    wire.arm(vec![
        ok("EmailSubmission/get", PRIMARY, pending_row.clone()),
        ok(
            "Email/get",
            PRIMARY,
            json!({"list": [email_row("m1")], "notFound": []}),
        ),
        ok(
            "Email/set",
            PRIMARY,
            json!({"oldState": "e0", "newState": "e1", "updated": {"m1": null}}),
        ),
        forbidden("EmailSubmission/set", PRIMARY),
        ok("EmailSubmission/get", PRIMARY, pending_row),
        ok(
            "Email/get",
            PRIMARY,
            json!({"list": [email_row("m1")], "notFound": []}),
        ),
    ]);
    let seen = report.judge(
        "scheduled_send (reschedule)",
        wire,
        account
            .reschedule_send(
                bifrost_types::ScheduledSendHandle(crate::sync::foreign::encode_object(
                    PRIMARY, "sub-1",
                )),
                far_future().0,
            )
            .await,
    );
    check_cancels(report, "scheduled_send (reschedule)", &seen);

    // Send-as through the seeded shared submission account.
    let mut request = SendRequest::default();
    request.to = recipient();
    request.subject = Some("s".to_string());
    request.body_text = Some("b".to_string());
    request.send_as = Some(bifrost_types::SendAs::As(bifrost_types::PrincipalId(
        SHARED.to_string(),
    )));
    wire.arm(vec![
        ok(
            "Identity/get",
            SHARED,
            json!({"list": identity_rows("shared@example.test"), "notFound": []}),
        ),
        mailboxes(SHARED),
        forbidden("Email/set", SHARED),
        forbidden("EmailSubmission/set", SHARED),
    ]);
    let seen = report.judge("send_as", wire, account.send_message(request).await);
    check_send_batch(report, "send_as", &seen);

    // Attachment upload: the upload door itself.
    wire.arm(vec![forbidden("upload", PRIMARY)]);
    report.judge(
        "attachment_upload",
        wire,
        account
            .attachment_upload(
                Box::pin(futures::stream::iter([Ok::<_, AccountError>(
                    bytes::Bytes::from_static(b"hello"),
                )])),
                "text/plain".to_string(),
            )
            .await,
    );

    // Drafts.
    let mut patch = DraftPatch::default();
    patch.subject = Some(Some("d".to_string()));
    wire.arm(vec![mailboxes(PRIMARY), forbidden("Email/set", PRIMARY)]);
    report.judge("draft_create", wire, account.draft_create(patch).await);

    let mut patch = DraftPatch::default();
    patch.subject = Some(Some("d2".to_string()));
    // A draft edit is a replacement Email: it reads the stored draft first.
    wire.arm(vec![forbidden("Email/get", PRIMARY)]);
    report.judge(
        "draft_update",
        wire,
        account
            .draft_update(
                DraftHandle(crate::sync::foreign::encode_object(PRIMARY, "d1")),
                patch.into(),
            )
            .await,
    );

    // A discard proves the handle is still an unsent draft first: the read
    // and the pending-submission query, then the guarded destroy.
    wire.arm(vec![
        ok(
            "Email/get",
            PRIMARY,
            json!({"state": "s1", "list": [{"id": "d1", "keywords": {"$draft": true}}],
                "notFound": []}),
        ),
        ok(
            "EmailSubmission/query",
            PRIMARY,
            json!({"queryState": "q1", "canCalculateChanges": false, "position": 0,
                "ids": []}),
        ),
        // No staging Email of a restamped send is linked to the draft.
        ok(
            "Email/query",
            PRIMARY,
            json!({"queryState": "eq1", "canCalculateChanges": false, "position": 0,
                "ids": [], "total": 0}),
        ),
        forbidden("Email/set", PRIMARY),
    ]);
    report.judge(
        "draft_discard",
        wire,
        account
            .draft_discard(DraftHandle(crate::sync::foreign::encode_object(
                PRIMARY, "d1",
            )))
            .await,
    );

    let draft = ok(
        "Email/get",
        PRIMARY,
        json!({"list": [{
            "id": "d1",
            "keywords": {"$draft": true},
            "from": [{"email": "user@example.test"}],
            "header:From:all": [" user@example.test"],
            "to": [{"email": "to@example.test"}],
            "cc": [{"email": "cc@example.test"}],
            "bcc": [{"email": "bcc@example.test"}]
        }]}),
    );
    // A send reads the submission state it will guard its create with,
    // then proves the handle names no pending or final submission, as a
    // discard does.
    let submission_state = ok(
        "EmailSubmission/get",
        PRIMARY,
        json!({"state": "sub-state", "list": [], "notFound": []}),
    );
    let unsubmitted = ok(
        "EmailSubmission/query",
        PRIMARY,
        json!({"queryState": "q1", "canCalculateChanges": false, "position": 0,
            "ids": []}),
    );
    // ... and that no staging Email of a restamped send already went out.
    let no_stagings = ok(
        "Email/query",
        PRIMARY,
        json!({"queryState": "eq1", "canCalculateChanges": false, "position": 0,
            "ids": [], "total": 0}),
    );
    wire.arm(vec![
        submission_state.clone(),
        no_stagings.clone(),
        draft.clone(),
        unsubmitted.clone(),
        ok(
            "Identity/get",
            PRIMARY,
            json!({"list": identity_rows("user@example.test")}),
        ),
        mailboxes(PRIMARY),
        forbidden("EmailSubmission/set", PRIMARY),
    ]);
    report.judge(
        "draft_send",
        wire,
        account
            .draft_send(
                DraftHandle(crate::sync::foreign::encode_object(PRIMARY, "d1")),
                None,
                None,
                None,
            )
            .await,
    );

    wire.arm(vec![
        submission_state,
        no_stagings,
        draft,
        unsubmitted,
        ok(
            "Identity/get",
            PRIMARY,
            json!({"list": identity_rows("user@example.test")}),
        ),
        mailboxes(PRIMARY),
        forbidden("EmailSubmission/set", PRIMARY),
    ]);
    let (at, at_wire) = far_future();
    let seen = report.judge(
        "scheduled_draft_send",
        wire,
        account
            .draft_send(
                DraftHandle(crate::sync::foreign::encode_object(PRIMARY, "d1")),
                None,
                Some(at),
                None,
            )
            .await,
    );
    report.check(
        "scheduled_draft_send",
        last(&seen, "EmailSubmission/set").is_some_and(|call| {
            let create = &call.args["create"]["submit0"];
            create["emailId"] == json!("d1")
                && create["envelope"]["mailFrom"]["email"] == json!("user@example.test")
                && create["envelope"]["mailFrom"]["parameters"]["holduntil"] == json!(at_wire)
                && create["envelope"]["rcptTo"]
                    .as_array()
                    .is_some_and(|to| to.len() == 3)
        }),
        format!("scheduled draft must submit the existing id with a held envelope: {seen:?}"),
    );
}

async fn mail_reads(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    wire.arm(vec![forbidden("Email/query", PRIMARY)]);
    report.judge(
        "search",
        wire,
        account.search(SearchRequest::provider("q")).await,
    );

    wire.arm(vec![forbidden("Email/query", PRIMARY)]);
    report.judge(
        "search_messages",
        wire,
        account.search_messages(SearchRequest::provider("q")).await,
    );

    wire.arm(vec![forbidden("Thread/get", PRIMARY)]);
    report.judge(
        "thread_hydrate",
        wire,
        account.thread_hydrate(ThreadId(pq("t1"))).await,
    );

    wire.arm(vec![forbidden("Email/get", PRIMARY)]);
    report.judge(
        "message_hydrate",
        wire,
        account
            .message_hydrate(ObjectId(pq("m1")), HydrationProjection::Headers)
            .await,
    );

    // Raw RFC822: the message's blob is found, then its download is refused.
    wire.arm(vec![
        ok(
            "Email/get",
            PRIMARY,
            json!({"list": [email_row("m1")], "notFound": []}),
        ),
        forbidden("download", PRIMARY),
    ]);
    let mut stream = account.open_raw_rfc822(ObjectId(pq("m1")));
    let mut outcome: Result<(), AccountError> = Err(AccountError::unsupported(
        bifrost_types::AccountOperation::OpenRawRfc822,
        bifrost_types::Protocol::Jmap,
    ));
    while let Some(event) = stream.next().await {
        if let SyncEvent::Terminated(error) = event {
            outcome = Err(error);
            break;
        }
    }
    let seen = report.judge("open_raw_rfc822", wire, outcome);
    report.check(
        "open_raw_rfc822",
        last(&seen, "download").is_some_and(|call| {
            call.args
                .as_str()
                .is_some_and(|path| path.starts_with("/download/primary/blob-m1/"))
        }),
        format!("the download must address the message blob: {seen:?}"),
    );
    report.check(
        "open_raw_rfc822",
        stream.next().await.is_none(),
        "the stream ends after its terminal event",
    );
}

async fn settings(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    wire.arm(vec![forbidden("Identity/get", PRIMARY)]);
    report.judge("identities_list", wire, account.identities_list().await);

    let mut patch = bifrost_types::IdentityPatch::default();
    patch.name = Some("Renamed".to_string());
    wire.arm(vec![forbidden("Identity/set", PRIMARY)]);
    let seen = report.judge(
        "identity_update",
        wire,
        account
            .identity_update(
                bifrost_types::IdentityId(crate::sync::foreign::encode_object(PRIMARY, "ident-1")),
                patch,
            )
            .await,
    );
    report.check(
        "identity_update",
        last(&seen, "Identity/set")
            .is_some_and(|call| call.args["update"]["ident-1"]["name"] == json!("Renamed")),
        format!("Identity/set must rename: {seen:?}"),
    );

    wire.arm(vec![forbidden("VacationResponse/get", PRIMARY)]);
    report.judge("vacation_get", wire, account.vacation_get().await);

    wire.arm(vec![forbidden("VacationResponse/set", PRIMARY)]);
    report.judge(
        "vacation_set",
        wire,
        account
            .vacation_set(bifrost_types::VacationConfig {
                is_enabled: false,
                subject: None,
                body_text: None,
                body_html: None,
                starts_at: None,
                ends_at: None,
            })
            .await,
    );

    wire.arm(vec![forbidden("Quota/get", QUOTA)]);
    report.judge("quota_get", wire, account.quota_get().await);
}

fn script_create() -> bifrost_types::ServerFilterCreate {
    bifrost_types::ServerFilterCreate::Script(bifrost_types::FilterScriptCreate {
        name: Some("s".to_string()),
        language: bifrost_types::ScriptLanguage::Sieve,
        body: "keep;".to_string(),
        is_active: true,
    })
}

fn uploaded_script() -> Step {
    ok(
        "upload",
        SIEVE,
        json!({"accountId": SIEVE, "blobId": "blob-1", "type": "application/sieve", "size": 5}),
    )
}

async fn filters(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    wire.arm(vec![forbidden("SieveScript/query", SIEVE)]);
    report.judge("filters_list", wire, account.filters_list().await);

    wire.arm(vec![uploaded_script(), forbidden("SieveScript/set", SIEVE)]);
    let seen = report.judge(
        "filter_create",
        wire,
        account.filter_create(script_create()).await,
    );
    report.check(
        "filter_create",
        last(&seen, "SieveScript/set").is_some_and(|call| call.args["create"].is_object()),
        format!("SieveScript/set must create: {seen:?}"),
    );

    wire.arm(vec![forbidden("SieveScript/set", SIEVE)]);
    let seen = report.judge(
        "filter_update",
        wire,
        account
            .filter_update(
                bifrost_types::ServerFilterId(crate::sync::foreign::encode_object(SIEVE, "f1")),
                bifrost_types::ServerFilterPatch::Script(bifrost_types::FilterScriptPatch {
                    name: Some(Some("renamed".to_string())),
                    body: None,
                    is_active: None,
                }),
            )
            .await,
    );
    report.check(
        "filter_update",
        last(&seen, "SieveScript/set")
            .is_some_and(|call| call.args["update"]["f1"]["name"] == json!("renamed")),
        format!("SieveScript/set must rename: {seen:?}"),
    );

    wire.arm(vec![forbidden("SieveScript/set", SIEVE)]);
    let seen = report.judge(
        "filter_delete",
        wire,
        account
            .filter_delete(bifrost_types::ServerFilterId(
                crate::sync::foreign::encode_object(SIEVE, "f1"),
            ))
            .await,
    );
    report.check(
        "filter_delete",
        last(&seen, "SieveScript/set").is_some_and(|call| call.args["destroy"] == json!(["f1"])),
        format!("SieveScript/set must destroy: {seen:?}"),
    );

    wire.arm(vec![
        uploaded_script(),
        forbidden("SieveScript/validate", SIEVE),
    ]);
    report.judge(
        "filter_validate",
        wire,
        account.filter_validate(script_create()).await,
    );
}

#[cfg(feature = "contacts")]
async fn contact_doors(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    use bifrost_types::{ContactCreate, ContactId, ContactPatch};

    wire.arm(vec![forbidden("AddressBook/get", CONTACTS)]);
    report.judge(
        "address_books_list",
        wire,
        account.address_books_list().await,
    );

    wire.arm(vec![forbidden("ContactCard/query", CONTACTS)]);
    report.judge(
        "contacts_list",
        wire,
        account.contacts_list(None, None).await,
    );

    wire.arm(vec![forbidden("ContactCard/get", CONTACTS)]);
    report.judge(
        "contact_get",
        wire,
        account
            .contact_get(ContactId(crate::sync::foreign::encode_object(
                CONTACTS, "c1",
            )))
            .await,
    );

    let create = ContactCreate {
        display_name: Some("Ada".to_string()),
        ..ContactCreate::default()
    };
    wire.arm(vec![forbidden("ContactCard/set", CONTACTS)]);
    report.judge("contact_create", wire, account.contact_create(create).await);

    let patch = ContactPatch {
        display_name: Some(Some("Ada L".to_string())),
        ..ContactPatch::default()
    };
    wire.arm(vec![forbidden("ContactCard/set", CONTACTS)]);
    report.judge(
        "contact_update",
        wire,
        account
            .contact_update(
                ContactId(crate::sync::foreign::encode_object(CONTACTS, "c1")),
                patch,
            )
            .await,
    );

    wire.arm(vec![forbidden("ContactCard/set", CONTACTS)]);
    report.judge(
        "contact_delete",
        wire,
        account
            .contact_delete(ContactId(crate::sync::foreign::encode_object(
                CONTACTS, "c1",
            )))
            .await,
    );

    wire.arm(vec![forbidden("ContactCard/query", CONTACTS)]);
    report.judge(
        "contact_search",
        wire,
        account
            .contact_search(bifrost_types::ContactSearchRequest::new("ada"))
            .await,
    );

    wire.arm(vec![forbidden("ContactCard/query", CONTACTS)]);
    report.judge(
        "contact_autocomplete",
        wire,
        account.contact_autocomplete("ada".to_string(), 5).await,
    );
}

#[cfg(feature = "calendars")]
async fn calendar_doors(account: &dyn bifrost_types::Account, wire: &Wire, report: &mut Report) {
    use bifrost_types::{EventCreate, EventId, EventPatch, EventRange, EventTime};

    let time = || EventTime::from_observed("2026-06-02T09:00:00Z".to_string(), None);

    wire.arm(vec![forbidden("Calendar/get", CALENDARS)]);
    report.judge("calendars_list", wire, account.calendars_list().await);

    wire.arm(vec![forbidden("CalendarEvent/query", CALENDARS)]);
    report.judge(
        "events_in_range",
        wire,
        account
            .events_in_range(EventRange {
                calendar_id: crate::sync::foreign::encode_object(CALENDARS, "cal-1").into(),
                start: time(),
                end: EventTime::from_observed("2026-06-02T10:00:00Z".to_string(), None),
                viewer_zone: bifrost_types::calendar::ViewerZone::utc(),
                page_cursor: None,
                limit: None,
            })
            .await,
    );

    wire.arm(vec![forbidden("CalendarEvent/get", CALENDARS)]);
    report.judge(
        "event_get",
        wire,
        account
            .event_get(EventId(crate::sync::foreign::encode_object(
                CALENDARS, "e1",
            )))
            .await,
    );

    wire.arm(vec![forbidden("CalendarEvent/set", CALENDARS)]);
    report.judge(
        "event_create",
        wire,
        account
            .event_create(EventCreate {
                calendar_id: crate::sync::foreign::encode_object(CALENDARS, "cal-1").into(),
                title: Some("t".to_string()),
                description: None,
                location: None,
                start: time(),
                end: time(),
                status: bifrost_types::EventStatus::Confirmed,
                availability: bifrost_types::EventAvailability::Busy,
                visibility: bifrost_types::EventVisibility::Default,
                organizer: None,
                attendees: Vec::new(),
                recurrence: bifrost_types::EventRecurrence::default(),
            })
            .await,
    );

    let patch = EventPatch {
        title: Some(Some("renamed".to_string())),
        ..EventPatch::default()
    };
    wire.arm(vec![
        ok(
            "CalendarEvent/get",
            CALENDARS,
            json!({"list": [{"id": "e1", "isOrigin": true}], "notFound": []}),
        ),
        forbidden("CalendarEvent/set", CALENDARS),
    ]);
    let seen = report.judge(
        "event_update",
        wire,
        account
            .event_update(
                EventId(crate::sync::foreign::encode_object(CALENDARS, "e1")),
                patch,
            )
            .await,
    );

    report.check(
        "event_update",
        last(&seen, "CalendarEvent/set")
            .is_some_and(|call| call.args["ifInState"] == json!("CalendarEvent/get-state")),
        format!("CalendarEvent/set must use the state of the origin read: {seen:?}"),
    );

    wire.arm(vec![forbidden("CalendarEvent/set", CALENDARS)]);
    report.judge(
        "event_delete",
        wire,
        account
            .event_delete(EventId(crate::sync::foreign::encode_object(
                CALENDARS, "e1",
            )))
            .await,
    );

    // RSVP reads the event to find the user's participant, then writes that
    // participant's status guarded by the state the read observed.
    wire.arm(vec![
        ok(
            "CalendarEvent/get",
            CALENDARS,
            json!({"list": [{
                "id": "e1", "@type": "Event", "uid": "u1", "calendarIds": {"cal-1": true},
                "title": "t", "start": "2026-06-02T09:00:00", "duration": "PT1H",
                "timeZone": "Etc/UTC", "isOrigin": false,
                "participants": {
                    "org": {"@type": "Participant", "email": "boss@example.test",
                            "roles": {"owner": true}, "participationStatus": "accepted"},
                    "me": {"@type": "Participant", "email": "user@example.test",
                           "calendarAddress": "mailto:user@example.test",
                           "roles": {"attendee": true}, "participationStatus": "needs-action"}
                }
            }], "notFound": []}),
        ),
        ok(
            "ParticipantIdentity/get",
            CALENDARS,
            json!({"list": [{"id": "pi1", "calendarAddress": "mailto:user@example.test"}]}),
        ),
        forbidden("CalendarEvent/set", CALENDARS),
    ]);
    let seen = report.judge(
        "event_rsvp",
        wire,
        account
            .event_rsvp(
                EventId(crate::sync::foreign::encode_object(CALENDARS, "e1")),
                bifrost_types::RsvpStatus::Accepted,
            )
            .await,
    );
    report.check(
        "event_rsvp",
        last(&seen, "CalendarEvent/set").is_some_and(|call| {
            call.args["update"]["e1"]["participants/me/participationStatus"] == json!("accepted")
                && call.args["ifInState"] == json!("CalendarEvent/get-state")
        }),
        format!("CalendarEvent/set must answer as the user, guarded by the read: {seen:?}"),
    );

    wire.arm(vec![forbidden("CalendarEvent/query", CALENDARS)]);
    report.judge(
        "event_search",
        wire,
        account
            .event_search(bifrost_types::EventSearchRequest::new("q"))
            .await,
    );

    wire.arm(vec![forbidden("CalendarEvent/query", CALENDARS)]);
    report.judge(
        "event_autocomplete",
        wire,
        account.event_autocomplete("q".to_string(), 5).await,
    );
}

/// The push lane, polled to its outcome: the scripted net refuses the
/// upgrade dial, which must be addressed to the session's WebSocket origin
/// and surface as a transport failure, never a local refusal.
async fn push_lane(
    account: &dyn bifrost_types::Account,
    script: &ScriptedDispatch,
    report: &mut Report,
) {
    let lanes = account.push_lanes();
    report.check(
        "push",
        lanes.len() == 1,
        format!("supportsPush opens exactly one lane: {lanes:?}"),
    );
    let Some(lane) = lanes.first() else {
        return;
    };
    let mut stream = account.push_stream(
        lane.lane,
        bifrost_types::SessionStop::never(),
        bifrost_types::PushGate::open(),
    );
    // The FIRST event: a lane that announced itself established before its
    // dial failed would be lying.
    let failure = match stream.next().await {
        Some(bifrost_types::PushSessionEvent::Failed(error)) => Some(error),
        other => {
            report.0.push(format!(
                "push: the first event must be the dial failure, got {other:?}"
            ));
            None
        }
    };
    report.check(
        "push",
        script.dials() == vec![("push.jmap.test".to_string(), 443)],
        format!(
            "the lane must dial the WebSocket origin: {:?}",
            script.dials()
        ),
    );
    if let Some(error) = failure {
        report.check(
            "push",
            error.kind()
                == &AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Network),
            format!("a refused dial is a network failure: {error:?}"),
        );
        report.check(
            "push",
            error.chain().iter().any(|cause| {
                matches!(cause, bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::Unsent)
            }),
            format!("a refused dial sent nothing: {error:?}"),
        );
    }
    report.check(
        "push",
        stream.next().await.is_none(),
        "the session ends after its failure",
    );
}

fn plain_send() -> SendRequest {
    let mut request = SendRequest::default();
    request.to = recipient();
    request.subject = Some("s".to_string());
    request.body_text = Some("b".to_string());
    request
}

/// A scheduled-send handle goes to the account that minted it, not to
/// whichever account is the Submission primary: a handle naming the seeded
/// share cancels in the share. A handle naming no account (minted before ids
/// were qualified) is refused `NotFound` before any request, as is a draft
/// handle naming none; an EmailSubmission or draft id is only unique in its
/// account.
#[tokio::test]
async fn handles_route_to_their_owner_and_unqualified_ones_are_refused() {
    let Opened { account, wire, .. } = open(Families::ALL).await;
    let mut report = Report::default();
    wire.arm(cancel_plan(
        SHARED,
        forbidden("EmailSubmission/set", SHARED),
    ));
    let seen = report.judge(
        "cancel (share-owned handle)",
        &wire,
        account
            .cancel_scheduled_send(bifrost_types::ScheduledSendHandle(
                crate::sync::foreign::encode_object(SHARED, "sub-1"),
            ))
            .await,
    );
    check_filed_cancel(&mut report, "cancel (share-owned handle)", &seen);
    // An owner serving Submission without Mail is still reachable for the
    // handles it minted: cancelling needs only the EmailSubmission (with no
    // Mail there is no held Email to read for).
    wire.arm(vec![forbidden("EmailSubmission/set", SENDER)]);
    let seen = report.judge(
        "cancel (Submission-only owner)",
        &wire,
        account
            .cancel_scheduled_send(bifrost_types::ScheduledSendHandle(
                crate::sync::foreign::encode_object(SENDER, "sub-1"),
            ))
            .await,
    );
    check_cancels(&mut report, "cancel (Submission-only owner)", &seen);
    report.finish();

    wire.arm(Vec::new());
    let error = account
        .cancel_scheduled_send(bifrost_types::ScheduledSendHandle("sub-1".to_string()))
        .await
        .expect_err("an unqualified handle names no account");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
    );
    // An account in the session that does not serve Submission has no
    // route for a scheduled handle either.
    let error = account
        .cancel_scheduled_send(bifrost_types::ScheduledSendHandle(
            crate::sync::foreign::encode_object(QUOTA, "sub-1"),
        ))
        .await
        .expect_err("a handle naming an account without Submission has no route");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Message)
    );
    let error = account
        .draft_discard(DraftHandle("d1".into()))
        .await
        .expect_err("an unqualified draft handle names no account");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::NotFound(bifrost_types::ResourceKind::Draft)
    );
    let (seen, problems) = wire.take();
    assert!(
        seen.is_empty() && problems.is_empty(),
        "{seen:?} {problems:?}"
    );
}

/// A zero `maxDelayedSend` keeps ordinary submission and turns scheduling
/// off alone: the flags split, and the doors follow them.
#[tokio::test]
async fn a_zero_delay_window_turns_off_scheduling_alone() {
    let Opened { account, wire, .. } = open(Families {
        max_delayed_send: 0,
        ..Families::ALL
    })
    .await;
    let pim = account.capabilities().pim_methods;
    assert!(pim.send_message && pim.draft_send && pim.identities_list && pim.send_as);
    assert!(!pim.scheduled_send && !pim.scheduled_draft_send);

    let mut report = Report::default();
    wire.arm(vec![
        ok(
            "Identity/get",
            PRIMARY,
            json!({"list": identity_rows("user@example.test"), "notFound": []}),
        ),
        mailboxes(PRIMARY),
        forbidden("Email/set", PRIMARY),
        forbidden("EmailSubmission/set", PRIMARY),
    ]);
    report.judge(
        "send_message",
        &wire,
        account.send_message(plain_send()).await,
    );
    report.finish();

    // A send queued before the window closed is still cancellable: cancel
    // needs only the owner's Submission, never a window.
    // After withdrawal, read back the intent. An Email in Inbox keeps its
    // placement while the intent is cleared under the fresh Email state.
    let mut plan = cancel_plan(
        PRIMARY,
        ok(
            "EmailSubmission/set",
            PRIMARY,
            json!({"oldState": "s0", "newState": "s1", "updated": {"sub-1": null}}),
        ),
    );
    plan.extend([
        mailboxes(PRIMARY),
        Step {
            door: "Email/get",
            account: PRIMARY,
            reply: Reply::CancelIntentReadback,
        },
        ok(
            "Email/set",
            PRIMARY,
            json!({"oldState": "e1", "newState": "e2", "updated": {"m1": null}}),
        ),
    ]);
    wire.arm(plan);
    let receipt = account
        .cancel_scheduled_send(bifrost_types::ScheduledSendHandle(
            crate::sync::foreign::encode_object(PRIMARY, "sub-1"),
        ))
        .await
        .expect("cancel does not depend on the scheduling window");
    assert_eq!(
        receipt,
        bifrost_types::CancelSendReceipt::Withdrawn(bifrost_types::DraftRestoration::NotAttempted)
    );
    let (seen, problems) = wire.take();
    assert!(
        seen.len() == 7 && problems.is_empty(),
        "{seen:?} {problems:?}"
    );
    let mut report = Report::default();
    check_filed_cancel(&mut report, "cancel (zero delay window)", &seen);
    report.finish();
    let cleanup = &seen[6];
    assert_eq!(cleanup.args["ifInState"], "e1");
    let expected_patch: serde_json::Map<String, Value> = cancel_intent_keywords(&seen)
        .keys()
        .map(|keyword| (format!("keywords/{keyword}"), Value::Null))
        .collect();
    assert_eq!(cleanup.args["update"]["m1"], Value::Object(expected_patch));
    // Reschedule is bounded by the owner's own window, which is closed.
    wire.arm(Vec::new());
    let error = account
        .reschedule_send(
            bifrost_types::ScheduledSendHandle(crate::sync::foreign::encode_object(
                PRIMARY, "sub-1",
            )),
            far_future().0,
        )
        .await
        .expect_err("the owner's window is closed");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::ScheduledSendUnavailable)
    );
    let (at, _) = far_future();
    let error = account
        .draft_send(
            DraftHandle(crate::sync::foreign::encode_object(PRIMARY, "d1")),
            None,
            Some(at),
            None,
        )
        .await
        .expect_err("draft scheduling is off");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Unsupported(bifrost_types::AccountOperation::DraftSend)
    );
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::ScheduledSendUnavailable)
    );
    // A queued origination instant is applied through a staging Email, never
    // a reason to refuse: the scheduled gate still decides, exactly as
    // without it.
    let error = account
        .draft_send(
            DraftHandle(crate::sync::foreign::encode_object(PRIMARY, "d1")),
            None,
            Some(at),
            Some(std::time::UNIX_EPOCH),
        )
        .await
        .expect_err("draft scheduling is off");
    assert_eq!(
        error.unsupported_reason(),
        Some(bifrost_types::UnsupportedReason::ScheduledSendUnavailable)
    );
    let (seen, problems) = wire.take();
    assert!(
        seen.is_empty() && problems.is_empty(),
        "{seen:?} {problems:?}"
    );
}

/// A shared account without Submission leaves send-as off while the
/// primary's ordinary send stays on.
#[tokio::test]
async fn a_shared_account_without_submission_turns_off_send_as_alone() {
    let Opened { account, wire, .. } = open(Families {
        shared_submission: false,
        ..Families::ALL
    })
    .await;
    let pim = account.capabilities().pim_methods;
    assert!(pim.send_message && pim.scheduled_send);
    assert!(!pim.send_as);

    let mut request = plain_send();
    request.send_as = Some(bifrost_types::SendAs::As(bifrost_types::PrincipalId(
        SHARED.to_string(),
    )));
    wire.arm(Vec::new());
    let error = account
        .send_message(request)
        .await
        .expect_err("send-as is off");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Unsupported(bifrost_types::AccountOperation::Send)
    );
    let (seen, problems) = wire.take();
    assert!(
        seen.is_empty() && problems.is_empty(),
        "{seen:?} {problems:?}"
    );
}

/// The reciprocal: no primary Submission, one shared account with it.
/// Ordinary sending is off and refuses locally, while a routed send still
/// reaches the shared account's milestone - `send_message` and `send_as`
/// describe two paths, and each holds on its own terms.
#[tokio::test]
async fn send_as_reaches_the_wire_without_primary_submission() {
    let Opened { account, wire, .. } = open(Families {
        primary_submission: false,
        ..Families::ALL
    })
    .await;
    let pim = account.capabilities().pim_methods;
    assert!(!pim.send_message && !pim.draft_send && !pim.identities_list && !pim.scheduled_send);
    assert!(pim.send_as);

    wire.arm(Vec::new());
    let error = account
        .send_message(plain_send())
        .await
        .expect_err("ordinary sending is off");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Unsupported(bifrost_types::AccountOperation::Send)
    );
    let (seen, problems) = wire.take();
    assert!(
        seen.is_empty() && problems.is_empty(),
        "{seen:?} {problems:?}"
    );

    let mut request = plain_send();
    request.send_as = Some(bifrost_types::SendAs::As(bifrost_types::PrincipalId(
        SHARED.to_string(),
    )));
    let mut report = Report::default();
    wire.arm(vec![
        ok(
            "Identity/get",
            SHARED,
            json!({"list": identity_rows("shared@example.test"), "notFound": []}),
        ),
        mailboxes(SHARED),
        forbidden("Email/set", SHARED),
        forbidden("EmailSubmission/set", SHARED),
    ]);
    let seen = report.judge("send_as", &wire, account.send_message(request).await);
    check_send_batch(&mut report, "send_as", &seen);
    report.finish();
}
