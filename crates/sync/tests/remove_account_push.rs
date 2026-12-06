//! `remove_account` deletes the account's server-side push subscriptions.
//!
//! A user deleting an account expects nothing of it to keep running against
//! the server, so removal tears push down in the same slot-owned push phase as
//! `detach_with_teardown`: delete, then close, then the factory forgets.

mod common;

use std::sync::{Arc, Mutex};

use bifrost_sync::{Error, SyncEngine};
use bifrost_types::{
    AccountError, AccountFactory, AccountFuture, AccountId, CursorScope, FolderId, PushCapability,
};

use common::{PushLog, StubAccount, StubFactory};

type Trace = Arc<Mutex<Vec<&'static str>>>;

fn inbox() -> Vec<CursorScope> {
    vec![CursorScope::Folder(FolderId("inbox".into()))]
}

/// A push-capable account whose delete and close append to `trace`; the
/// delete is refused when `refuse` is set.
fn traced(trace: &Trace, refuse: bool) -> StubAccount {
    let mut caps = common::caps();
    caps.push = PushCapability::Webhook;
    let mut account = StubAccount {
        caps,
        push_lane_specs: StubAccount::registration_lanes(),
        push_log: Arc::new(PushLog::default()),
        ..StubAccount::new(inbox())
    };
    let on_delete = Arc::clone(trace);
    account.unsubscribe_error_hook = Some(Arc::new(move |_handle| {
        on_delete.lock().expect("trace lock").push("unsubscribe");
        refuse.then(common::push_teardown_refused)
    }));
    let on_close = Arc::clone(trace);
    account.lanes.lifecycle.close = Some(Arc::new(move || {
        on_close.lock().expect("trace lock").push("close");
        Box::pin(async { Ok(()) })
    }));
    account
}

/// Serves one account and records the forget into the shared trace.
struct ForgetTrace {
    inner: StubFactory,
    trace: Trace,
}

impl AccountFactory for ForgetTrace {
    fn open(
        &self,
        account_id: AccountId,
    ) -> AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        self.inner.open(account_id)
    }

    fn forget_account(&self, _account_id: &AccountId) {
        self.trace.lock().expect("trace lock").push("forget");
    }
}

async fn attach_subscribed(id: &AccountId, refuse: bool) -> (SyncEngine, Trace) {
    let trace: Trace = Arc::new(Mutex::new(Vec::new()));
    let account: Arc<StubAccount> = Arc::new(traced(&trace, refuse));
    let factory: Arc<dyn AccountFactory> = Arc::new(ForgetTrace {
        inner: StubFactory::queue(vec![account]),
        trace: Arc::clone(&trace),
    });
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    engine.attach(id.clone(), factory).await.expect("attach");
    engine
        .subscribe_push(id, &inbox())
        .await
        .expect("consumer subscribes");
    (engine, trace)
}

/// Ablation: with `Departure::Remove` left out of the push predicate, the
/// trace is only `close, forget`.
#[tokio::test]
async fn removal_deletes_push_subscriptions_before_close_and_forget() {
    let id = AccountId("removed-with-push".into());
    let (engine, trace) = attach_subscribed(&id, false).await;

    engine.remove_account(&id).await.expect("removal");

    assert_eq!(
        *trace.lock().expect("trace lock"),
        vec!["unsubscribe", "close", "forget"],
        "the subscription is deleted on the live connection, then closed, then forgotten"
    );
    assert!(engine.attached_account_ids().is_empty());
}

/// A refused delete is reported, and the removal still happens and still
/// forgets: the user asked for the account to be gone.
#[tokio::test]
async fn a_refused_delete_is_reported_and_the_account_is_still_forgotten() {
    let id = AccountId("removed-push-refused".into());
    let (engine, trace) = attach_subscribed(&id, true).await;

    assert!(
        matches!(engine.remove_account(&id).await, Err(Error::Account(_))),
        "the caller learns the provider still holds a subscription"
    );
    assert_eq!(
        *trace.lock().expect("trace lock"),
        vec!["unsubscribe", "close", "forget"]
    );
    assert!(engine.attached_account_ids().is_empty());
}
